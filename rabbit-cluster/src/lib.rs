//! Cluster support: openraft 0.9.x Raft metadata replication.
//!
//! 对位: deps/rabbit 的 ra (Raft engine) + Khepri (metadata store).

#![allow(dead_code)]

pub mod network;

use std::collections::BTreeMap;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::sync::Arc;

use openraft::network::RaftNetworkFactory;
use openraft::storage::{LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta};
use openraft::{declare_raft_types, Entry, EntryPayload, LogId, OptionalSend, StorageError, StoredMembership, Vote};
use rabbit_core::metadata::{Exchange, Metadata, QueueMeta};
use rabbitmq_common::ExchangeType;
use serde::{Deserialize, Serialize};

// ---- Types ----

declare_raft_types!(
    pub KhepriConfig:
        D = KhepriOp,
        R = KhepriReply,
);

pub type NodeId = u64;
pub use openraft::BasicNode as Node;
pub type Raft = openraft::Raft<KhepriConfig>;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum KhepriOp {
    DeclareExchange { name: String, exchange_type: String, durable: bool },
    DeleteExchange { name: String },
    DeclareQueue { name: String, durable: bool, exclusive: bool, auto_delete: bool, primary_node: NodeId, queue_type: String },
    DeleteQueue { name: String },
    Bind { queue: String, exchange: String, routing_key: String },
    Unbind { queue: String, exchange: String, routing_key: String },
    DeclareStream { name: String, max_length_bytes: Option<u64>, max_age_ms: Option<u64> },
    DeleteStream { name: String },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct KhepriReply { pub ok: bool }

// ---- State machine data ----

#[derive(Default)]
pub struct KhepriStateMachine {
    pub meta: Metadata,
    pub queue_primaries: BTreeMap<String, NodeId>,
    /// Queue name → queue type ("classic" | "quorum"), replicated so every
    /// node can spawn the right actor on reconciliation.
    pub queue_types: BTreeMap<String, String>,
    /// Stream name → (max_length_bytes, max_age_ms) config, replicated so every
    /// node can spawn the stream raft group on reconciliation.
    pub streams: BTreeMap<String, (Option<u64>, Option<u64>)>,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
}

fn parse_exchange_type(s: &str) -> ExchangeType {
    match s {
        "fanout" => ExchangeType::Fanout,
        "topic" => ExchangeType::Topic,
        "headers" => ExchangeType::Headers,
        _ => ExchangeType::Direct,
    }
}

impl KhepriStateMachine {
    fn apply_khepri(&mut self, req: &KhepriOp) -> KhepriReply {
        match req {
            KhepriOp::DeclareExchange { name, exchange_type, durable } => {
                self.meta.declare_exchange(Exchange {
                    name: name.clone(), exchange_type: parse_exchange_type(exchange_type), durable: *durable,
                });
            }
            KhepriOp::DeleteExchange { name } => {
                self.meta.exchanges.remove(name);
                self.meta.bindings.remove(name);
            }
            KhepriOp::DeclareQueue { name, durable, exclusive, auto_delete, primary_node, queue_type } => {
                self.meta.declare_queue(QueueMeta {
                    name: name.clone(), durable: *durable, exclusive: *exclusive, auto_delete: *auto_delete,
                });
                self.queue_primaries.insert(name.clone(), *primary_node);
                self.queue_types.insert(name.clone(), queue_type.clone());
            }
            KhepriOp::DeleteQueue { name } => {
                self.meta.queues.remove(name);
                self.queue_primaries.remove(name);
                self.queue_types.remove(name);
                for binds in self.meta.bindings.values_mut() { binds.retain(|b| b.queue != *name); }
            }
            KhepriOp::Bind { queue, exchange, routing_key } => {
                self.meta.bind(queue, exchange, routing_key, amqp_codec::domain::FieldTable::new());
            }
            KhepriOp::Unbind { queue, exchange, routing_key } => {
                if let Some(binds) = self.meta.bindings.get_mut(exchange) {
                    binds.retain(|b| !(b.queue == *queue && b.routing_key == *routing_key));
                }
            }
            KhepriOp::DeclareStream { name, max_length_bytes, max_age_ms } => {
                self.streams.insert(name.clone(), (*max_length_bytes, *max_age_ms));
            }
            KhepriOp::DeleteStream { name } => {
                self.streams.remove(name);
            }
        }
        KhepriReply { ok: true }
    }
}

// ---- Snapshot builder ----

#[derive(Clone)]
pub struct KhepriSnapshotBuilder {
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
}

impl RaftSnapshotBuilder<KhepriConfig> for KhepriSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<KhepriConfig>, StorageError<NodeId>> {
        Ok(Snapshot {
            meta: SnapshotMeta { last_log_id: self.last_applied, last_membership: self.last_membership.clone(), snapshot_id: Default::default() },
            snapshot: Box::new(Cursor::new(Vec::new())),
        })
    }
}

// ---- In-memory store (optionally disk-backed) ----

#[derive(Clone)]
pub struct KhepriStore {
    inner: Arc<tokio::sync::RwLock<KhepriStoreInner>>,
    /// Persistence dir (`<data>/cluster/`). None = pure in-memory. When Some,
    /// the log + vote + committed + last_purged persist to `<dir>/store.json`;
    /// on reopen the SM rebuilds by replaying the log (the source of truth),
    /// so the materialized `Metadata` (which carries a non-serde FieldTable)
    /// never needs to be serialized.
    dir: Option<std::path::PathBuf>,
}

/// Persistable subset of [`KhepriStoreInner`] — everything except the SM, which
/// is rebuilt from the log on reopen.
#[derive(Serialize, Deserialize)]
struct KhepriPersisted {
    log: Vec<Entry<KhepriConfig>>,
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
}

#[derive(Default)]
struct KhepriStoreInner {
    log: Vec<Entry<KhepriConfig>>,
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
    sm: KhepriStateMachine,
}

impl KhepriStore {
    pub fn new() -> Self {
        Self { inner: Arc::new(tokio::sync::RwLock::new(KhepriStoreInner::default())), dir: None }
    }

    /// Open (or create) a disk-backed store. Existing log + bookkeeping load
    /// from `<dir>/store.json`; the SM replays the log to rebuild metadata.
    pub fn open(dir: std::path::PathBuf) -> std::io::Result<Self> {
        let path = dir.join("store.json");
        let inner = match std::fs::read(&path) {
            Ok(bytes) => {
                let p: KhepriPersisted = serde_json::from_slice(&bytes)
                    .map_err(|e| std::io::Error::other(format!("decode {}: {e}", path.display())))?;
                let mut sm = KhepriStateMachine::default();
                for entry in &p.log {
                    match &entry.payload {
                        EntryPayload::Blank => {}
                        EntryPayload::Normal(req) => { sm.apply_khepri(req); }
                        EntryPayload::Membership(m) => {
                            sm.last_membership = StoredMembership::new(Some(entry.log_id), m.clone());
                        }
                    }
                    sm.last_applied = Some(entry.log_id);
                }
                KhepriStoreInner { log: p.log, last_purged: p.last_purged, committed: p.committed, vote: p.vote, sm }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(&dir)?;
                KhepriStoreInner::default()
            }
            Err(e) => return Err(e),
        };
        Ok(Self { inner: Arc::new(tokio::sync::RwLock::new(inner)), dir: Some(dir) })
    }

    fn persist_locked(inner: &KhepriStoreInner, dir: &Option<std::path::PathBuf>) {
        let Some(dir) = dir else { return };
        let data = KhepriPersisted {
            log: inner.log.clone(),
            last_purged: inner.last_purged,
            committed: inner.committed,
            vote: inner.vote,
        };
        let bytes = match serde_json::to_vec(&data) {
            Ok(b) => b,
            Err(e) => { tracing::warn!(error = %e, "meta store: encode failed"); return; }
        };
        let tmp = dir.join("store.json.tmp");
        let final_path = dir.join("store.json");
        if let Err(e) = std::fs::write(&tmp, &bytes).and_then(|_| std::fs::rename(&tmp, &final_path)) {
            tracing::warn!(error = %e, "meta store: persist failed");
        }
    }

    pub async fn get_meta(&self) -> Metadata { self.inner.read().await.sm.meta.clone() }
    pub async fn get_queue_primaries(&self) -> BTreeMap<String, NodeId> { self.inner.read().await.sm.queue_primaries.clone() }
    /// Queue name → replicated queue type ("classic" | "quorum").
    pub async fn get_queue_types(&self) -> BTreeMap<String, String> { self.inner.read().await.sm.queue_types.clone() }
    /// Stream name → (max_length_bytes, max_age_ms) config.
    pub async fn get_streams(&self) -> BTreeMap<String, (Option<u64>, Option<u64>)> { self.inner.read().await.sm.streams.clone() }
}
impl Default for KhepriStore { fn default() -> Self { Self::new() } }

#[derive(Clone)]
pub struct KhepriLogReader { inner: Arc<tokio::sync::RwLock<KhepriStoreInner>> }


impl RaftLogReader<KhepriConfig> for KhepriLogReader {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self, range: RB,
    ) -> Result<Vec<Entry<KhepriConfig>>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        let start = match range.start_bound() {
            std::ops::Bound::Included(&n) => n as usize,
            std::ops::Bound::Excluded(&n) => (n + 1) as usize,
            std::ops::Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            std::ops::Bound::Included(&n) => (n + 1) as usize,
            std::ops::Bound::Excluded(&n) => n as usize,
            std::ops::Bound::Unbounded => inner.log.len(),
        };
        let end = end.min(inner.log.len());
        if start >= end { return Ok(Vec::new()); }
        Ok(inner.log[start..end].to_vec())
    }
}

// KhepriStore also implements RaftLogReader (required by RaftLogStorage supertrait).
impl RaftLogReader<KhepriConfig> for KhepriStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self, range: RB,
    ) -> Result<Vec<Entry<KhepriConfig>>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        let start = match range.start_bound() {
            std::ops::Bound::Included(&n) => n as usize,
            std::ops::Bound::Excluded(&n) => (n + 1) as usize,
            std::ops::Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            std::ops::Bound::Included(&n) => (n + 1) as usize,
            std::ops::Bound::Excluded(&n) => n as usize,
            std::ops::Bound::Unbounded => inner.log.len(),
        };
        let end = end.min(inner.log.len());
        if start >= end { return Ok(Vec::new()); }
        Ok(inner.log[start..end].to_vec())
    }
}


impl RaftLogStorage<KhepriConfig> for KhepriStore {
    type LogReader = KhepriLogReader;

    async fn get_log_state(&mut self) -> Result<LogState<KhepriConfig>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        Ok(LogState { last_purged_log_id: inner.last_purged, last_log_id: inner.log.last().map(|e| e.log_id) })
    }
    async fn get_log_reader(&mut self) -> Self::LogReader {
        KhepriLogReader { inner: self.inner.clone() }
    }
    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        inner.vote = Some(*vote);
        Self::persist_locked(&inner, &self.dir);
        Ok(())
    }
    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.read().await.vote)
    }
    async fn save_committed(&mut self, committed: Option<LogId<NodeId>>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        inner.committed = committed;
        Self::persist_locked(&inner, &self.dir);
        Ok(())
    }
    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.read().await.committed)
    }
    async fn append<I>(&mut self, entries: I, callback: LogFlushed<KhepriConfig>) -> Result<(), StorageError<NodeId>>
    where I: IntoIterator<Item = Entry<KhepriConfig>> + OptionalSend, I::IntoIter: OptionalSend,
    {
        let mut inner = self.inner.write().await;
        for entry in entries {
            let idx = entry.log_id.index as usize;
            if idx >= inner.log.len() { inner.log.resize(idx + 1, entry.clone()); }
            inner.log[idx] = entry;
        }
        Self::persist_locked(&inner, &self.dir);
        callback.log_io_completed(Ok(()));
        Ok(())
    }
    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        inner.log.truncate(log_id.index as usize);
        Self::persist_locked(&inner, &self.dir);
        Ok(())
    }
    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        inner.last_purged = Some(log_id);
        Self::persist_locked(&inner, &self.dir);
        Ok(())
    }
}


impl RaftStateMachine<KhepriConfig> for KhepriStore {
    type SnapshotBuilder = KhepriSnapshotBuilder;

    async fn applied_state(&mut self) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, Node>), StorageError<NodeId>> {
        let inner = self.inner.read().await;
        Ok((inner.sm.last_applied, inner.sm.last_membership.clone()))
    }
    async fn apply<I>(&mut self, entries: I) -> Result<Vec<KhepriReply>, StorageError<NodeId>>
    where I: IntoIterator<Item = Entry<KhepriConfig>> + OptionalSend, I::IntoIter: OptionalSend,
    {
        let mut inner = self.inner.write().await;
        let mut results = Vec::new();
        for entry in entries {
            let res = match &entry.payload {
                EntryPayload::Blank => KhepriReply { ok: true },
                EntryPayload::Normal(req) => inner.sm.apply_khepri(req),
                EntryPayload::Membership(m) => { inner.sm.last_membership = StoredMembership::new(Some(entry.log_id), m.clone()); KhepriReply { ok: true } }
            };
            inner.sm.last_applied = Some(entry.log_id);
            results.push(res);
        }
        Ok(results)
    }
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let inner = self.inner.read().await;
        KhepriSnapshotBuilder { last_applied: inner.sm.last_applied, last_membership: inner.sm.last_membership.clone() }
    }
    async fn begin_receiving_snapshot(&mut self) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }
    async fn install_snapshot(&mut self, _meta: &SnapshotMeta<NodeId, Node>, _snapshot: Box<Cursor<Vec<u8>>>) -> Result<(), StorageError<NodeId>> {
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<KhepriConfig>>, StorageError<NodeId>> {
        Ok(None)
    }
}

// ---- Network ----
//
// The real TCP `RaftNetwork` impl lives in `network.rs` (`ClusterTransport` +
// `serve_cluster_rpc`). It is the factory passed to `Raft::new`; peer addresses
// come from each membership entry's `BasicNode.addr`, so the factory needs no
// per-node configuration. 对位: distributed Erlang's `net_tcp`.

pub use network::{ClusterClient, ClusterTransport, serve_cluster_rpc};

// ---- Helpers ----

/// Build a Raft instance backed by `KhepriStore` + a caller-supplied network
/// factory, without initializing membership. Shared by seed and joining paths.
async fn build_node_with<N: RaftNetworkFactory<KhepriConfig>>(
    node_id: NodeId,
    network: N,
    meta_dir: Option<std::path::PathBuf>,
) -> Result<(Raft, KhepriStore), Box<dyn std::error::Error + Send + Sync>> {
    let config = Arc::new(openraft::Config {
        heartbeat_interval: 500, election_timeout_min: 1500, election_timeout_max: 3000, ..Default::default()
    }.validate().unwrap());
    let store = match meta_dir {
        Some(d) => KhepriStore::open(d)?,
        None => KhepriStore::new(),
    };
    let raft = Raft::new(node_id, config, network, store.clone(), store.clone()).await
        .map_err(|e| format!("Raft::new failed: {e:?}"))?;
    Ok((raft, store))
}

/// Bootstrap a seed node with a caller-supplied network factory: build + initialize
/// a single-member cluster. `meta_dir` persists the raft log across restart.
pub async fn create_single_node_with<N: RaftNetworkFactory<KhepriConfig>>(
    node_id: NodeId,
    addr: String,
    network: N,
    meta_dir: Option<std::path::PathBuf>,
) -> Result<(Raft, KhepriStore), Box<dyn std::error::Error + Send + Sync>> {
    let store_was_empty = meta_dir.as_ref().map(|d| !d.join("store.json").exists()).unwrap_or(true);
    let (raft, store) = build_node_with(node_id, network, meta_dir).await?;
    // Initialize only on first boot; a reopened store already has the group.
    if store_was_empty {
        let mut members = BTreeMap::new();
        members.insert(node_id, Node { addr });
        raft.initialize(members).await
            .map_err(|e| format!("Raft::initialize failed: {e:?}"))?;
    }
    Ok((raft, store))
}

/// Build a joining node with a caller-supplied network factory (no `initialize`).
pub async fn create_joining_node_with<N: RaftNetworkFactory<KhepriConfig>>(
    node_id: NodeId,
    network: N,
    meta_dir: Option<std::path::PathBuf>,
) -> Result<(Raft, KhepriStore), Box<dyn std::error::Error + Send + Sync>> {
    build_node_with(node_id, network, meta_dir).await
}

/// Bootstrap a seed node with the default `ClusterTransport`: build the Raft
/// instance and initialize it as a single-member cluster (self-elects leader).
/// Use for the first node of a cluster, or a standalone single node.
pub async fn create_single_node(node_id: NodeId, addr: String) -> Result<(Raft, KhepriStore), Box<dyn std::error::Error + Send + Sync>> {
    create_single_node_with(node_id, addr, ClusterTransport::new(), None).await
}

/// Build a joining node with the default `ClusterTransport` (no `initialize`).
///
/// The seed node adds this node via `add_learner` + `change_membership`; openraft
/// then drives it to voter as it catches up. `addr` is unused here (the seed
/// holds it in the membership entry); kept for signature symmetry with
/// `create_single_node`. 对位: openraft dynamic-membership join — joining nodes
/// skip `initialize` and wait to be added by the seed.
pub async fn create_joining_node(node_id: NodeId, _addr: String) -> Result<(Raft, KhepriStore), Box<dyn std::error::Error + Send + Sync>> {
    create_joining_node_with(node_id, ClusterTransport::new(), None).await
}

// ---- Cluster status + join ----

/// Cluster status snapshot for the management API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterStatus {
    pub node_id: NodeId,
    pub addr: String,
    pub role: String,        // "Leader" / "Follower" / "Candidate" / "Learner"
    pub leader_id: Option<NodeId>,
    pub voters: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub committed: u64,
    pub applied: u64,
}

/// Get the cluster status from a Raft handle.
pub async fn cluster_status(raft: &Raft, node_id: NodeId, addr: String) -> ClusterStatus {
    let metrics = raft.metrics().borrow().clone();
    ClusterStatus {
        node_id,
        addr,
        role: format!("{:?}", metrics.state),
        leader_id: metrics.current_leader,
        voters: metrics.membership_config.membership().voter_ids().collect(),
        learners: metrics.membership_config.membership().learner_ids().collect(),
        committed: metrics.last_log_index.unwrap_or(0),
        applied: metrics.last_applied.map(|l| l.index).unwrap_or(0),
    }
}

/// Add a learner node to the cluster (leader-side).
pub async fn add_learner(
    raft: &Raft,
    node_id: NodeId,
    node: Node,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    raft.add_learner(node_id, node, true).await
        .map_err(|e| format!("add_learner failed: {e:?}"))?;
    Ok(())
}

/// Change cluster membership (promote learners to voters).
pub async fn change_membership(
    raft: &Raft,
    voters: Vec<NodeId>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    raft.change_membership(voters, false).await
        .map_err(|e| format!("change_membership failed: {e:?}"))?;
    Ok(())
}

// ---- Partition handling (P11-T6) ----

/// Check if this node can reach a majority of the cluster. If not, the AMQP
/// listener should pause (pause_minority strategy). 对位 rabbit_partition.
///
/// Returns `true` if the node should continue serving; `false` if it should
/// pause because it can't reach a quorum.
pub fn should_serve(metrics: &openraft::metrics::RaftMetrics<NodeId, Node>) -> bool {
    use openraft::ServerState;
    // A leader or follower that is part of a working quorum should serve.
    // In openraft, if the node is in any stable state (Leader/Follower), it
    // has quorum. If it becomes a Candidate repeatedly or its quorum set is
    // unreachable, openraft will keep it alive but the metrics show no leader.
    match metrics.state {
        ServerState::Leader | ServerState::Follower | ServerState::Learner => true,
        ServerState::Candidate | ServerState::Shutdown => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_declare_exchange() {
        let mut sm = KhepriStateMachine::default();
        sm.apply_khepri(&KhepriOp::DeclareExchange { name: "ex".into(), exchange_type: "direct".into(), durable: true });
        assert!(sm.meta.exchanges.contains_key("ex"));
    }

    #[test]
    fn apply_bind_and_route() {
        let mut sm = KhepriStateMachine::default();
        sm.apply_khepri(&KhepriOp::DeclareExchange { name: "x".into(), exchange_type: "direct".into(), durable: false });
        sm.apply_khepri(&KhepriOp::DeclareQueue { name: "q".into(), durable: false, exclusive: false, auto_delete: false, primary_node: 1, queue_type: "classic".into() });
        sm.apply_khepri(&KhepriOp::Bind { queue: "q".into(), exchange: "x".into(), routing_key: "rk".into() });
        assert_eq!(sm.meta.route("x", "rk"), vec!["q".to_string()]);
    }

    #[tokio::test]
    async fn single_node_raft_write_read() {
        let (raft, store) = create_single_node(1, "127.0.0.1:5673".into()).await.unwrap();
        let resp = raft.client_write(KhepriOp::DeclareExchange {
            name: "test_ex".into(), exchange_type: "direct".into(), durable: true,
        }).await.unwrap();
        assert_eq!(resp.data, KhepriReply { ok: true });
        assert!(store.get_meta().await.exchanges.contains_key("test_ex"));
    }
}
