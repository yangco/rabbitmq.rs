//! Unified per-node Raft RPC transport.
//!
//! One TCP listener per node carries BOTH the metadata (`KhepriConfig`) Raft
//! RPCs and every per-quorum-queue (`QuorumTypeConfig`) group's RPCs. The wire
//! envelope tags them; per-quorum RPCs carry the queue name so the server
//! dispatches to the right local raft handle via a shared registry.
//!
//! Wire: `[len:4 BE][bincode(NodeRpc)]` / `[len:4 BE][bincode(NodeReply)]`.
//! bincode (not JSON) so openraft's integer-keyed `Membership::nodes` maps
//! round-trip — see `rabbit-cluster/src/network.rs` for the same rationale.
//!
//! 对位: distributed Erlang `net_tcp` multiplexing all Raft groups on one port.

use std::collections::BTreeMap;
use std::sync::Arc;

use openraft::error::{InstallSnapshotError, RaftError, RPCError, Unreachable};
use openraft::network::{RaftNetwork, RaftNetworkFactory, RPCOption};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Raft};
use rabbit_cluster::KhepriConfig;
use rabbit_quorum_queue::storage::QuorumTypeConfig;
use rabbit_stream::storage::StreamTypeConfig;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

type MetaRaft = Raft<KhepriConfig>;
type QuorumRaftHandle = Raft<QuorumTypeConfig>;

/// Process-wide registry: queue name → that group's local Raft handle.
/// Inbound per-quorum RPCs dispatch through this.
pub type QuorumRaftRegistry = Arc<RwLock<BTreeMap<String, QuorumRaftHandle>>>;

/// Create an empty registry. Shared by the broker and passed to
/// [`serve_node_rpc`]; quorum-queue actors insert their raft handle on start.
pub fn new_quorum_registry() -> QuorumRaftRegistry {
    Arc::new(RwLock::new(BTreeMap::new()))
}

/// Process-wide registry: stream name to that stream's `StreamRaft` (raft handle
/// and store). Inbound per-stream RPCs dispatch through `.raft()`; the protocol
/// handler reads via `.store()` and submits via `.submit()`.
pub type StreamRegistry = Arc<RwLock<BTreeMap<String, rabbit_stream::StreamRaft>>>;

/// Create an empty stream registry.
pub fn new_stream_registry() -> StreamRegistry {
    Arc::new(RwLock::new(BTreeMap::new()))
}

/// Process-wide single-active-consumer groups: (stream, consumer_name) →
/// ordered queue of global subscriber ids; the front is the active consumer.
/// Shared across stream connections.
pub type StreamGroups = Arc<std::sync::Mutex<std::collections::HashMap<(String, String), std::collections::VecDeque<u64>>>>;

/// Create an empty stream groups map.
pub fn new_stream_groups() -> StreamGroups {
    Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()))
}

// ---- Wire envelopes ----

#[derive(Serialize, Deserialize, Debug)]
enum NodeRpc {
    ClusterMeta(MetaRpc),
    Quorum { queue: String, rpc: QuorumRpc },
    /// Application-level command forward: a non-leader node asks the target
    /// (the queue's current leader) to submit this command to its local raft.
    /// Distinct from `Quorum` (which carries openraft replication RPCs).
    QuorumCmd { queue: String, cmd: rabbit_quorum_queue::QuorumCommand },
    /// Per-stream openraft replication RPC (mirror of `Quorum`).
    Stream { stream: String, rpc: StreamRpc },
}

#[derive(Serialize, Deserialize, Debug)]
enum MetaRpc {
    AppendEntries(AppendEntriesRequest<KhepriConfig>),
    Vote(VoteRequest<u64>),
    InstallSnapshot(InstallSnapshotRequest<KhepriConfig>),
}

#[derive(Serialize, Deserialize, Debug)]
enum QuorumRpc {
    AppendEntries(AppendEntriesRequest<QuorumTypeConfig>),
    Vote(VoteRequest<u64>),
    InstallSnapshot(InstallSnapshotRequest<QuorumTypeConfig>),
}

#[derive(Serialize, Deserialize, Debug)]
enum StreamRpc {
    AppendEntries(AppendEntriesRequest<StreamTypeConfig>),
    Vote(VoteRequest<u64>),
    InstallSnapshot(InstallSnapshotRequest<StreamTypeConfig>),
}

#[derive(Serialize, Deserialize, Debug)]
enum NodeReply {
    ClusterMeta(MetaReply),
    Quorum(QuorumReply),
    /// Result of a forwarded command: the leader's `ApplyOutcome`, or an error
    /// string (unknown queue / client_write failed / not actually leader).
    QuorumCmd(Result<rabbit_quorum_queue::ApplyOutcome, String>),
    /// Per-stream replication RPC reply (mirror of `Quorum`).
    Stream(StreamReply),
}

#[derive(Serialize, Deserialize, Debug)]
enum MetaReply {
    AppendEntries(AppendEntriesResponse<u64>),
    Vote(VoteResponse<u64>),
    InstallSnapshot(InstallSnapshotResponse<u64>),
    Error(String),
}

#[derive(Serialize, Deserialize, Debug)]
enum QuorumReply {
    AppendEntries(AppendEntriesResponse<u64>),
    Vote(VoteResponse<u64>),
    InstallSnapshot(InstallSnapshotResponse<u64>),
    Error(String),
}

#[derive(Serialize, Deserialize, Debug)]
enum StreamReply {
    AppendEntries(AppendEntriesResponse<u64>),
    Vote(VoteResponse<u64>),
    InstallSnapshot(InstallSnapshotResponse<u64>),
    Error(String),
}

// ---- Framing ----

async fn write_frame(stream: &mut TcpStream, payload: &[u8]) -> Result<(), String> {
    let len = payload.len() as u32;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .map_err(|e| format!("write len: {e}"))?;
    stream
        .write_all(payload)
        .await
        .map_err(|e| format!("write body: {e}"))?;
    stream.flush().await.map_err(|e| format!("flush: {e}"))?;
    Ok(())
}

async fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .map_err(|e| format!("read len: {e}"))?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| format!("read body: {e}"))?;
    Ok(buf)
}

/// Send one framed request, return the framed reply.
async fn rpc_roundtrip(addr: &str, msg: &NodeRpc) -> Result<NodeReply, String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect to {addr}: {e}"))?;
    let payload = bincode::serialize(msg).map_err(|e| format!("serialize: {e}"))?;
    write_frame(&mut stream, &payload).await?;
    let reply_buf = read_frame(&mut stream).await?;
    bincode::deserialize(&reply_buf).map_err(|e| format!("deserialize reply: {e}"))
}

/// Forward a quorum command to the leader node at `addr` (the leader's
/// `serve_node_rpc` submits it to its local raft and returns the outcome).
pub async fn submit_via_node(
    addr: &str,
    queue: &str,
    cmd: rabbit_quorum_queue::QuorumCommand,
) -> Result<rabbit_quorum_queue::ApplyOutcome, String> {
    let reply = rpc_roundtrip(addr, &NodeRpc::QuorumCmd { queue: queue.to_string(), cmd }).await?;
    match reply {
        NodeReply::QuorumCmd(res) => res,
        other => Err(format!("unexpected reply to QuorumCmd: {other:?}")),
    }
}

/// Submit a command to the queue's raft group, transparently forwarding to the
/// current leader if the local node is not it. The host actor calls this in
/// place of `QuorumRaft::submit` so a client connected to any node can write.
///
/// Leadership is read from `raft.metrics()`; on a leader we submit locally,
/// otherwise we resolve the leader's addr from the group's own membership and
/// forward via [`submit_via_node`]. (Mild TOCTOU on the leadership read; a
/// write racing a leader change surfaces as an error the caller can retry.)
pub async fn submit_with_forward(
    raft: &rabbit_quorum_queue::QuorumRaft,
    queue: &str,
    cmd: rabbit_quorum_queue::QuorumCommand,
) -> Result<rabbit_quorum_queue::ApplyOutcome, String> {
    use openraft::ServerState;
    // Wait for the group to have a leader before submitting. This covers the
    // post-bootstrap election window on a freshly-declared queue (single-node
    // self-elects in ~1.5–3s; a write before that would otherwise hit "no
    // leader" and be dropped). Bounded so a partitioned queue doesn't hang.
    let (is_leader, leader_addr) = {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let m = raft.raft().metrics().borrow().clone();
            if m.state == ServerState::Leader {
                break (true, None);
            }
            if let Some(leader_id) = m.current_leader {
                if let Some(addr) = m
                    .membership_config
                    .membership()
                    .nodes()
                    .find(|(id, _)| **id == leader_id)
                    .map(|(_, n)| n.addr.clone())
                {
                    break (false, Some(addr));
                }
            }
            if std::time::Instant::now() > deadline {
                return Err("no leader elected within 5s".to_string());
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    if is_leader {
        match raft.raft().client_write(cmd).await {
            Ok(resp) => Ok(resp.data),
            Err(e) => Err(format!("leader client_write failed: {e:?}")),
        }
    } else {
        submit_via_node(&leader_addr.unwrap(), queue, cmd).await
    }
}

/// A `QuorumRaft` whose `submit` transparently forwards to the current leader
/// when the local node is not it. The host actor stores this in place of a raw
/// `QuorumRaft` so every `state.raft.submit(cmd)` call is leader-agnostic — a
/// client connected to any cluster node can write.
pub struct ForwardingRaft {
    raft: rabbit_quorum_queue::QuorumRaft,
    queue: String,
}

impl ForwardingRaft {
    pub fn new(raft: rabbit_quorum_queue::QuorumRaft, queue: String) -> Self {
        Self { raft, queue }
    }

    /// Borrow the inner `QuorumRaft` (for metrics / handle extraction).
    pub fn inner(&self) -> &rabbit_quorum_queue::QuorumRaft {
        &self.raft
    }

    /// True when the SM has not yet seen an `UpdateConfig` (first boot). The
    /// host seeds config only then, avoiding clobbering the persisted config
    /// (and its messages) on restart.
    pub async fn needs_config(&self) -> bool {
        !self.raft.store().configured().await
    }

    /// `(total len, per-priority counts)` read directly from the local SM — no
    /// raft round-trip. Offloads monitoring/stats reads off the raft path. On a
    /// follower this is the last-applied state (slightly stale); strongly-
    /// consistent reads still go through [`submit`](Self::submit). 对位:
    /// rabbit_fifo:len/1 + priority_lengths.
    pub async fn stats(&self) -> (usize, Vec<(u8, usize)>) {
        self.raft.store().stats().await
    }

    /// Submit through the raft group, forwarding to the leader if this node is
    /// not it. Signature matches `QuorumRaft::submit` so call sites are
    /// unchanged when the field type swaps to `ForwardingRaft`.
    pub async fn submit(
        &self,
        cmd: rabbit_quorum_queue::QuorumCommand,
    ) -> Result<rabbit_quorum_queue::ApplyOutcome, Box<dyn std::error::Error + Send + Sync>> {
        submit_with_forward(&self.raft, &self.queue, cmd).await.map_err(Into::into)
    }
}

fn net_err<E: std::fmt::Display>(e: E) -> RPCError<u64, BasicNode, RaftError<u64>> {
    RPCError::Unreachable(Unreachable::new(&openraft::anyerror::AnyError::error(e.to_string())))
}

fn net_err_snap<E: std::fmt::Display>(
    e: E,
) -> RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>> {
    RPCError::Unreachable(Unreachable::new(&openraft::anyerror::AnyError::error(e.to_string())))
}

// ---- Metadata (KhepriConfig) factory ----

/// `RaftNetworkFactory<KhepriConfig>` that wraps metadata RPCs in
/// `NodeRpc::ClusterMeta` and sends them to the target node's unified listener
/// (its `BasicNode.addr`, the cluster bind port).
#[derive(Clone, Default)]
pub struct MetaFactory;

#[derive(Clone)]
pub struct MetaClient {
    addr: String,
}

impl RaftNetworkFactory<KhepriConfig> for MetaFactory {
    type Network = MetaClient;
    async fn new_client(&mut self, _target: u64, node: &BasicNode) -> Self::Network {
        MetaClient {
            addr: node.addr.clone(),
        }
    }
}

impl RaftNetwork<KhepriConfig> for MetaClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<KhepriConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        match rpc_roundtrip(&self.addr, &NodeRpc::ClusterMeta(MetaRpc::AppendEntries(rpc))).await {
            Ok(NodeReply::ClusterMeta(MetaReply::AppendEntries(r))) => Ok(r),
            Ok(other) => Err(net_err(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err(e)),
        }
    }
    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<KhepriConfig>,
        _option: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>> {
        match rpc_roundtrip(&self.addr, &NodeRpc::ClusterMeta(MetaRpc::InstallSnapshot(rpc))).await {
            Ok(NodeReply::ClusterMeta(MetaReply::InstallSnapshot(r))) => Ok(r),
            Ok(other) => Err(net_err_snap(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err_snap(e)),
        }
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        match rpc_roundtrip(&self.addr, &NodeRpc::ClusterMeta(MetaRpc::Vote(rpc))).await {
            Ok(NodeReply::ClusterMeta(MetaReply::Vote(r))) => Ok(r),
            Ok(other) => Err(net_err(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err(e)),
        }
    }
}

// ---- Quorum-queue (QuorumTypeConfig) factory ----

/// `RaftNetworkFactory<QuorumTypeConfig>` for one quorum queue. Wraps RPCs in
/// `NodeRpc::Quorum { queue, rpc }` so the receiving node's server can dispatch
/// to this queue's local raft handle via the registry.
#[derive(Clone)]
pub struct QuorumFactory {
    pub queue: String,
}

#[derive(Clone)]
pub struct QuorumClient {
    queue: String,
    addr: String,
}

impl RaftNetworkFactory<QuorumTypeConfig> for QuorumFactory {
    type Network = QuorumClient;
    async fn new_client(&mut self, _target: u64, node: &BasicNode) -> Self::Network {
        QuorumClient {
            queue: self.queue.clone(),
            addr: node.addr.clone(),
        }
    }
}

impl RaftNetwork<QuorumTypeConfig> for QuorumClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<QuorumTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let msg = NodeRpc::Quorum {
            queue: self.queue.clone(),
            rpc: QuorumRpc::AppendEntries(rpc),
        };
        match rpc_roundtrip(&self.addr, &msg).await {
            Ok(NodeReply::Quorum(QuorumReply::AppendEntries(r))) => Ok(r),
            Ok(other) => Err(net_err(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err(e)),
        }
    }
    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<QuorumTypeConfig>,
        _option: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>> {
        let msg = NodeRpc::Quorum {
            queue: self.queue.clone(),
            rpc: QuorumRpc::InstallSnapshot(rpc),
        };
        match rpc_roundtrip(&self.addr, &msg).await {
            Ok(NodeReply::Quorum(QuorumReply::InstallSnapshot(r))) => Ok(r),
            Ok(other) => Err(net_err_snap(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err_snap(e)),
        }
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let msg = NodeRpc::Quorum {
            queue: self.queue.clone(),
            rpc: QuorumRpc::Vote(rpc),
        };
        match rpc_roundtrip(&self.addr, &msg).await {
            Ok(NodeReply::Quorum(QuorumReply::Vote(r))) => Ok(r),
            Ok(other) => Err(net_err(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err(e)),
        }
    }
}

// ---- Stream-queue (StreamTypeConfig) factory ----

/// `RaftNetworkFactory<StreamTypeConfig>` for one stream. Mirror of
/// `QuorumFactory` — wraps replication RPCs in `NodeRpc::Stream { stream, rpc }`.
#[derive(Clone)]
pub struct StreamFactory {
    pub stream: String,
}

#[derive(Clone)]
pub struct StreamClient {
    stream: String,
    addr: String,
}

impl RaftNetworkFactory<StreamTypeConfig> for StreamFactory {
    type Network = StreamClient;
    async fn new_client(&mut self, _target: u64, node: &BasicNode) -> Self::Network {
        StreamClient { stream: self.stream.clone(), addr: node.addr.clone() }
    }
}

impl RaftNetwork<StreamTypeConfig> for StreamClient {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<StreamTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let msg = NodeRpc::Stream { stream: self.stream.clone(), rpc: StreamRpc::AppendEntries(rpc) };
        match rpc_roundtrip(&self.addr, &msg).await {
            Ok(NodeReply::Stream(StreamReply::AppendEntries(r))) => Ok(r),
            Ok(other) => Err(net_err(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err(e)),
        }
    }
    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<StreamTypeConfig>,
        _option: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>> {
        let msg = NodeRpc::Stream { stream: self.stream.clone(), rpc: StreamRpc::InstallSnapshot(rpc) };
        match rpc_roundtrip(&self.addr, &msg).await {
            Ok(NodeReply::Stream(StreamReply::InstallSnapshot(r))) => Ok(r),
            Ok(other) => Err(net_err_snap(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err_snap(e)),
        }
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let msg = NodeRpc::Stream { stream: self.stream.clone(), rpc: StreamRpc::Vote(rpc) };
        match rpc_roundtrip(&self.addr, &msg).await {
            Ok(NodeReply::Stream(StreamReply::Vote(r))) => Ok(r),
            Ok(other) => Err(net_err(format!("unexpected reply: {other:?}"))),
            Err(e) => Err(net_err(e)),
        }
    }
}

// ---- Server ----

/// Start the unified per-node RPC server. `meta_raft` is this node's metadata
/// raft handle (None on a pure-quorum/stream test node); `quorum_registry` /
/// `stream_registry` map names to local raft handles. Runs until the listener errors.
pub async fn serve_node_rpc(
    bind: &str,
    meta_raft: Option<MetaRaft>,
    quorum_registry: QuorumRaftRegistry,
    stream_registry: StreamRegistry,
) {
    let listener = match TcpListener::bind(bind).await {
        Ok(l) => {
            info!(%bind, "node RPC listening");
            l
        }
        Err(e) => {
            error!(%bind, error = ?e, "failed to bind node RPC listener");
            return;
        }
    };
    loop {
        match listener.accept().await {
            Ok((mut stream, peer)) => {
                let meta = meta_raft.clone();
                let qreg = quorum_registry.clone();
                let sreg = stream_registry.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_rpc(&mut stream, &meta, &qreg, &sreg).await {
                        warn!(%peer, error = ?e, "node RPC handler error");
                    }
                });
            }
            Err(e) => {
                error!(error = ?e, "node RPC accept failed");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

/// Handle one inbound RPC: read the envelope, dispatch, write the reply.
async fn handle_rpc(
    stream: &mut TcpStream,
    meta: &Option<MetaRaft>,
    quorum_registry: &QuorumRaftRegistry,
    stream_registry: &StreamRegistry,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let buf = read_frame(stream).await?;
    let msg: NodeRpc = bincode::deserialize(&buf)?;

    let reply: NodeReply = match msg {
        NodeRpc::ClusterMeta(rpc) => match meta {
            Some(raft) => dispatch_meta(raft, rpc).await,
            None => NodeReply::ClusterMeta(MetaReply::Error(
                "no metadata raft on this node".into(),
            )),
        },
        NodeRpc::Quorum { queue, rpc } => {
            let raft = quorum_registry.read().await.get(&queue).cloned();
            match raft {
                Some(raft) => dispatch_quorum(&raft, rpc).await,
                None => NodeReply::Quorum(QuorumReply::Error(format!("unknown queue: {queue}"))),
            }
        }
        NodeRpc::QuorumCmd { queue, cmd } => {
            // Forwarded write: submit to this node's local raft for the queue.
            // Only correct if this node is the leader; the caller resolves the
            // leader before forwarding. A stale forward returns the
            // client_write error (e.g. ForwardToLeader) so the caller can retry.
            let raft = quorum_registry.read().await.get(&queue).cloned();
            match raft {
                Some(raft) => match raft.client_write(cmd).await {
                    Ok(resp) => NodeReply::QuorumCmd(Ok(resp.data)),
                    Err(e) => NodeReply::QuorumCmd(Err(format!("client_write failed: {e:?}"))),
                },
                None => NodeReply::QuorumCmd(Err(format!("unknown queue: {queue}"))),
            }
        }
        NodeRpc::Stream { stream, rpc } => {
            let raft = stream_registry.read().await.get(&stream).cloned();
            match raft {
                Some(raft) => dispatch_stream(&raft, rpc).await,
                None => NodeReply::Stream(StreamReply::Error(format!("unknown stream: {stream}"))),
            }
        }
    };

    let payload = bincode::serialize(&reply)?;
    write_frame(stream, &payload).await?;
    Ok(())
}

async fn dispatch_meta(raft: &MetaRaft, rpc: MetaRpc) -> NodeReply {
    match rpc {
        MetaRpc::AppendEntries(r) => match raft.append_entries(r).await {
            Ok(resp) => NodeReply::ClusterMeta(MetaReply::AppendEntries(resp)),
            Err(e) => NodeReply::ClusterMeta(MetaReply::Error(format!("{e:?}"))),
        },
        MetaRpc::Vote(r) => match raft.vote(r).await {
            Ok(resp) => NodeReply::ClusterMeta(MetaReply::Vote(resp)),
            Err(e) => NodeReply::ClusterMeta(MetaReply::Error(format!("{e:?}"))),
        },
        MetaRpc::InstallSnapshot(r) => match raft.install_snapshot(r).await {
            Ok(resp) => NodeReply::ClusterMeta(MetaReply::InstallSnapshot(resp)),
            Err(e) => NodeReply::ClusterMeta(MetaReply::Error(format!("{e:?}"))),
        },
    }
}

async fn dispatch_quorum(raft: &QuorumRaftHandle, rpc: QuorumRpc) -> NodeReply {
    match rpc {
        QuorumRpc::AppendEntries(r) => match raft.append_entries(r).await {
            Ok(resp) => NodeReply::Quorum(QuorumReply::AppendEntries(resp)),
            Err(e) => NodeReply::Quorum(QuorumReply::Error(format!("{e:?}"))),
        },
        QuorumRpc::Vote(r) => match raft.vote(r).await {
            Ok(resp) => NodeReply::Quorum(QuorumReply::Vote(resp)),
            Err(e) => NodeReply::Quorum(QuorumReply::Error(format!("{e:?}"))),
        },
        QuorumRpc::InstallSnapshot(r) => match raft.install_snapshot(r).await {
            Ok(resp) => NodeReply::Quorum(QuorumReply::InstallSnapshot(resp)),
            Err(e) => NodeReply::Quorum(QuorumReply::Error(format!("{e:?}"))),
        },
    }
}

async fn dispatch_stream(stream_raft: &rabbit_stream::StreamRaft, rpc: StreamRpc) -> NodeReply {
    let raft = stream_raft.raft();
    match rpc {
        StreamRpc::AppendEntries(r) => match raft.append_entries(r).await {
            Ok(resp) => NodeReply::Stream(StreamReply::AppendEntries(resp)),
            Err(e) => NodeReply::Stream(StreamReply::Error(format!("{e:?}"))),
        },
        StreamRpc::Vote(r) => match raft.vote(r).await {
            Ok(resp) => NodeReply::Stream(StreamReply::Vote(resp)),
            Err(e) => NodeReply::Stream(StreamReply::Error(format!("{e:?}"))),
        },
        StreamRpc::InstallSnapshot(r) => match raft.install_snapshot(r).await {
            Ok(resp) => NodeReply::Stream(StreamReply::InstallSnapshot(resp)),
            Err(e) => NodeReply::Stream(StreamReply::Error(format!("{e:?}"))),
        },
    }
}
