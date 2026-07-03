//! Quorum queue Raft node wrapper.
//!
//! Wraps `openraft::Raft<QuorumTypeConfig>`: bootstrap (single-node or
//! multi-member) + command submission. The network factory is supplied by the
//! caller — a stub (`QuorumNetwork`) for single-node tests, or a real TCP
//! transport (`rabbit_server::node_rpc::QuorumFactory`) for multi-node.
//!
//! 对位: deps/rabbit/src/rabbit_quorum_queue.erl start/2.

use std::collections::BTreeMap;
use std::sync::Arc;

use openraft::network::{RaftNetwork, RaftNetworkFactory, RPCOption};
use openraft::{
    error::{InstallSnapshotError, RaftError, RPCError, Unreachable},
    raft::{AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
           InstallSnapshotResponse, VoteRequest, VoteResponse},
    Config, Raft,
};

use crate::storage::{Node, NodeId, QuorumStore, QuorumTypeConfig};
use crate::types::{ApplyOutcome, QuorumCommand};

// ---- Stub network (single-node tests only; no peers → RPCs never fire) ----

#[derive(Clone, Default)]
pub struct QuorumNetwork;

#[derive(Clone, Default)]
pub struct QuorumNetClient;

impl RaftNetworkFactory<QuorumTypeConfig> for QuorumNetwork {
    type Network = QuorumNetClient;

    async fn new_client(&mut self, _target: NodeId, _node: &Node) -> Self::Network {
        QuorumNetClient
    }
}

impl RaftNetwork<QuorumTypeConfig> for QuorumNetClient {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<QuorumTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        Err(RPCError::Unreachable(Unreachable::new(&any_error())))
    }

    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<QuorumTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, Node, RaftError<NodeId, InstallSnapshotError>>,
    > {
        Err(RPCError::Unreachable(Unreachable::new(&any_error())))
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, Node, RaftError<NodeId>>> {
        Err(RPCError::Unreachable(Unreachable::new(&any_error())))
    }
}

fn any_error() -> openraft::anyerror::AnyError {
    openraft::anyerror::AnyError::error("stub network: unreachable")
}

// ---- QuorumRaft wrapper ----

/// Raft group wrapper around `openraft::Raft<QuorumTypeConfig>` for one quorum
/// queue. Holds the underlying raft handle plus a `QuorumStore` handle so the
/// host can read applied SM state (priority_lengths, etc.) without going
/// through a raft command.
pub struct QuorumRaft {
    raft: Raft<QuorumTypeConfig>,
    store: QuorumStore,
}

impl QuorumRaft {
    /// Build a Raft instance with a caller-supplied network factory and an
    /// optional persistence dir, without initializing membership. Shared by
    /// seed, joining, and restart paths.
    async fn build_with_network<N: RaftNetworkFactory<QuorumTypeConfig>>(
        node_id: NodeId,
        network: N,
        dir: Option<std::path::PathBuf>,
    ) -> Result<(Raft<QuorumTypeConfig>, QuorumStore), Box<dyn std::error::Error + Send + Sync>> {
        let config = Arc::new(
            Config {
                heartbeat_interval: 500,
                election_timeout_min: 1500,
                election_timeout_max: 3000,
                // Snapshot throttling: build a snapshot every 1000 committed
                // log entries since the last one. This caps log growth + speeds
                // up follower recovery (InstallSnapshot instead of replaying
                // thousands of entries). 对位: RabbitMQ snapshot throttling.
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(1000),
                ..Default::default()
            }
            .validate()?,
        );
        // `QuorumStore` is cheaply cloneable (inner state behind an
        // `Arc<RwLock<..>>`); the two clones share backing state, mirroring
        // `rabbit_cluster::MemStore`. When `dir` is Some the store is
        // disk-backed (survives restart).
        let store = match dir {
            Some(d) => QuorumStore::open(d)?,
            None => QuorumStore::new(),
        };
        let raft = Raft::new(node_id, config, network, store.clone(), store.clone())
            .await
            .map_err(|e| format!("Raft::new failed: {e:?}"))?;
        Ok((raft, store))
    }

    /// Bootstrap a single-node raft group (stub network, no peers). For
    /// single-node unit tests.
    pub async fn bootstrap_single(
        node_id: NodeId,
        addr: String,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bootstrap_single_with(node_id, addr, None).await
    }

    /// Like [`bootstrap_single`](Self::bootstrap_single) but disk-backed.
    /// Skips `initialize` when the store already holds a group (restart).
    pub async fn bootstrap_single_with(
        node_id: NodeId,
        addr: String,
        dir: Option<std::path::PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (raft, store) = Self::build_with_network(node_id, QuorumNetwork, dir).await?;
        // Initialize only on first boot; a reopened store already has the group.
        if store.is_empty().await {
            let mut members = BTreeMap::new();
            members.insert(node_id, Node { addr });
            raft.initialize(members)
                .await
                .map_err(|e| format!("Raft::initialize failed: {e:?}"))?;
        }
        Ok(QuorumRaft { raft, store })
    }

    /// Seed a multi-member raft group: build with `network` and `initialize`
    /// the full member set. The caller registers the returned handle in the
    /// node's quorum registry so inbound RPCs reach it. Use on the node that
    /// declares the queue; peers join via [`QuorumRaft::join_group`].
    pub async fn bootstrap_group<N: RaftNetworkFactory<QuorumTypeConfig>>(
        node_id: NodeId,
        members: BTreeMap<NodeId, Node>,
        network: N,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::bootstrap_group_with(node_id, members, network, None).await
    }

    /// Like [`bootstrap_group`](Self::bootstrap_group) but disk-backed. Skips
    /// `initialize` on restart (the store already holds the group + members).
    pub async fn bootstrap_group_with<N: RaftNetworkFactory<QuorumTypeConfig>>(
        node_id: NodeId,
        members: BTreeMap<NodeId, Node>,
        network: N,
        dir: Option<std::path::PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (raft, store) = Self::build_with_network(node_id, network, dir).await?;
        if store.is_empty().await {
            raft.initialize(members)
                .await
                .map_err(|e| format!("Raft::initialize failed: {e:?}"))?;
        }
        Ok(QuorumRaft { raft, store })
    }

    /// Join an existing multi-member raft group: build with `network` but do
    /// NOT `initialize` — the seed adds this node as a learner and promotes it.
    /// 对位: `rabbit_cluster::create_joining_node`.
    pub async fn join_group<N: RaftNetworkFactory<QuorumTypeConfig>>(
        node_id: NodeId,
        network: N,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::join_group_with(node_id, network, None).await
    }

    /// Like [`join_group`](Self::join_group) but disk-backed.
    pub async fn join_group_with<N: RaftNetworkFactory<QuorumTypeConfig>>(
        node_id: NodeId,
        network: N,
        dir: Option<std::path::PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (raft, store) = Self::build_with_network(node_id, network, dir).await?;
        Ok(QuorumRaft { raft, store })
    }

    /// Submit a command through the raft log and return the SM's `ApplyOutcome`.
    pub async fn submit(
        &self,
        cmd: QuorumCommand,
    ) -> Result<ApplyOutcome, Box<dyn std::error::Error + Send + Sync>> {
        // openraft 0.9 `client_write` takes `D` directly; it wraps the payload
        // as `EntryPayload::Normal` internally. `resp.data` is the `R`
        // (`ApplyOutcome`) the SM returned from `apply`.
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(|e| format!("client_write failed: {e:?}"))?;
        Ok(resp.data)
    }

    /// Borrow the underlying openraft handle (host actor needs it for metrics,
    /// membership changes, failover watch, shutdown).
    pub fn raft(&self) -> &Raft<QuorumTypeConfig> {
        &self.raft
    }

    /// Borrow the store (host reads applied SM state — e.g. priority_lengths —
    /// without a raft round-trip).
    pub fn store(&self) -> &QuorumStore {
        &self.store
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Msg, QueueConfig};
    use bytes::Bytes;

    fn msg(priority: u8) -> Msg {
        Msg {
            id: 0,
            priority,
            body: Bytes::from_static(b"hi"),
            properties: Bytes::new(),
            expiry_ts: None,
            delivery_count: 0,
        checked_out_at: 0,
            exchange: "".into(),
            routing_key: "".into(),
        }
    }

    // RED → GREEN: bootstrap a single-node group, drive UpdateConfig + Enqueue
    // + QueryStats through the raft log, and assert the SM saw the enqueue.
    #[tokio::test]
    async fn submit_enqueue_then_stats() {
        let raft = QuorumRaft::bootstrap_single(1, "127.0.0.1:0".into())
            .await
            .expect("bootstrap");

        // Single-node elects itself near-instantly; one short sleep guards the
        // rare scheduler-delay case before the first client_write lands.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let cfg = QueueConfig {
            max_priority: Some(9),
            ..Default::default()
        };
        let _ = raft
            .submit(QuorumCommand::UpdateConfig { config: cfg })
            .await
            .expect("UpdateConfig");

        let _ = raft
            .submit(QuorumCommand::Enqueue {
                enqueuer: 1,
                seq: 1,
                msg: msg(5),
            })
            .await
            .expect("Enqueue");

        let outcome = raft
            .submit(QuorumCommand::QueryStats)
            .await
            .expect("QueryStats");

        assert!(
            matches!(outcome, ApplyOutcome::Stats { len: 1, .. }),
            "expected Stats with len=1, got {outcome:?}"
        );
    }
}
