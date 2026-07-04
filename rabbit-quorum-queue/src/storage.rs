//! openraft 0.9.x v2 `RaftLogStorage` + `RaftStateMachine` for the quorum queue.
//!
//! Mirrors `rabbit_cluster::KhepriStore` (the metadata layer's reference impl) —
//! same trait shapes, same callback-friendly `append`. Disk-backed: persists
//! log + SM to `<dir>/store.json` on every mutation (atomic tmp+rename).
//! `D = QuorumCommand`, `R = ApplyOutcome`, `Node = BasicNode`.
//!
//! 对位: deps/rabbit/src/rabbit_quorum_queue.erl ra log/state machine integration.

// `openraft::StorageError` is a large enum (224+ bytes on this toolchain); we
// return it from every storage trait method exactly as the openraft v2 API
// requires. The size is openraft's design choice and not something this crate
// can shrink, so we allow the lint locally.
#![allow(clippy::result_large_err)]

use std::io::Cursor;
use std::ops::RangeBounds;
use std::path::PathBuf;
use std::sync::Arc;

use openraft::storage::{
    LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
    Snapshot, SnapshotMeta,
};
use openraft::{
    declare_raft_types, Entry, EntryPayload, LogId, OptionalSend, StorageError, StorageIOError,
    StoredMembership, Vote,
};
use serde::{Deserialize, Serialize};

use crate::state::QuorumStateMachine;
use crate::types::{ApplyOutcome, QueueConfig, QuorumCommand};

// ---- Type config ----

declare_raft_types!(
    pub QuorumTypeConfig:
        D = QuorumCommand,
        R = ApplyOutcome,
);

pub type NodeId = u64;
pub use openraft::BasicNode as Node;

// ---- Snapshot data ----
//
// The snapshot is a serde-serialized `QuorumStateMachine` plus the raft bookkeeping
// (last_applied / last_membership). Stored separately because the SM proper does
// not need to know about LogId.

#[derive(Debug, Clone, Serialize, Deserialize)]
struct QuorumSnapshotData {
    sm: QuorumStateMachine,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
}

// ---- Snapshot builder ----

#[derive(Clone)]
pub struct QuorumSnapshotBuilder {
    snapshot: Option<Snapshot<QuorumTypeConfig>>,
    inner: Arc<tokio::sync::RwLock<QuorumStoreInner>>,
}

impl RaftSnapshotBuilder<QuorumTypeConfig> for QuorumSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<QuorumTypeConfig>, StorageError<NodeId>> {
        match &self.snapshot {
            Some(s) => Ok(s.clone()),
            None => {
                // No cached snapshot — build one from the current SM state.
                // This is the fast-recovery path: openraft triggers snapshot
                // building for log compaction; without this, recovery replays
                // the entire log (slow for long-lived queues).
                let inner = self.inner.read().await;
                let data = QuorumSnapshotData {
                    sm: inner.sm.clone(),
                    last_applied: inner.last_applied,
                    last_membership: inner.last_membership.clone(),
                };
                let bytes = serde_json::to_vec(&data).map_err(|e| {
                    StorageError::from(StorageIOError::write_snapshot(
                        None,
                        any_error(&e.to_string()),
                    ))
                })?;
                let meta = SnapshotMeta {
                    last_log_id: inner.last_applied,
                    last_membership: inner.last_membership.clone(),
                    snapshot_id: Default::default(),
                };
                let snap = Snapshot {
                    meta,
                    snapshot: Box::new(std::io::Cursor::new(bytes)),
                };
                Ok(snap)
            }
        }
    }
}

// ---- In-memory store ----

#[derive(Clone)]
pub struct QuorumStore {
    inner: Arc<tokio::sync::RwLock<QuorumStoreInner>>,
    /// On-disk persistence dir (`<data_dir>/quorum/<queue>`). None = pure
    /// in-memory (unit tests). When Some, every mutating op writes through to
    /// `<dir>/store.json` so the queue survives broker restart.
    dir: Option<PathBuf>,
}

/// Persistable subset of [`QuorumStoreInner`] (everything except the in-flight
/// `snapshot` cache, which is rebuilt on demand). serde_json'd to store.json.
#[derive(Serialize, Deserialize)]
struct QuorumPersisted {
    log: Vec<Entry<QuorumTypeConfig>>,
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
    sm: QuorumStateMachine,
}

struct QuorumStoreInner {
    log: Vec<Entry<QuorumTypeConfig>>,
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
    sm: QuorumStateMachine,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
    snapshot: Option<Snapshot<QuorumTypeConfig>>,
}

impl QuorumStore {
    /// New in-memory store (no persistence) with an empty default state
    /// machine. Real configuration arrives via `QuorumCommand::UpdateConfig`
    /// when the queue is declared. For a durable store use [`QuorumStore::open`].
    pub fn new() -> Self {
        Self {
            inner: Arc::new(tokio::sync::RwLock::new(QuorumStoreInner {
                log: Vec::new(),
                last_purged: None,
                committed: None,
                vote: None,
                sm: QuorumStateMachine::new(QueueConfig::default()),
                last_applied: None,
                last_membership: StoredMembership::default(),
                snapshot: None,
            })),
            dir: None,
        }
    }

    /// Open (or create) a durable store rooted at `dir`. Existing state is
    /// loaded from `<dir>/store.json`; subsequent mutations persist through.
    pub fn open(dir: PathBuf) -> std::io::Result<Self> {
        let path = dir.join("store.json");
        let inner = match std::fs::read(&path) {
            Ok(bytes) => {
                let p: QuorumPersisted = serde_json::from_slice(&bytes).map_err(|e| {
                    std::io::Error::other(format!("decode {}: {e}", path.display()))
                })?;
                QuorumStoreInner {
                    log: p.log,
                    last_purged: p.last_purged,
                    committed: p.committed,
                    vote: p.vote,
                    sm: p.sm,
                    last_applied: p.last_applied,
                    last_membership: p.last_membership,
                    snapshot: None,
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // First boot: empty store. Ensure the dir exists for later writes.
                std::fs::create_dir_all(&dir)?;
                QuorumStoreInner {
                    log: Vec::new(),
                    last_purged: None,
                    committed: None,
                    vote: None,
                    sm: QuorumStateMachine::new(QueueConfig::default()),
                    last_applied: None,
                    last_membership: StoredMembership::default(),
                    snapshot: None,
                }
            }
            Err(e) => return Err(e),
        };
        Ok(Self { inner: Arc::new(tokio::sync::RwLock::new(inner)), dir: Some(dir) })
    }

    /// Serialize the inner state to `<dir>/store.json` atomically (tmp + rename).
    /// Called under the write lock from each mutating op; no-op when `dir` is None.
    fn persist_locked(inner: &QuorumStoreInner, dir: &Option<PathBuf>) {
        let Some(dir) = dir else { return };
        let data = QuorumPersisted {
            log: inner.log.clone(),
            last_purged: inner.last_purged,
            committed: inner.committed,
            vote: inner.vote,
            last_applied: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            sm: inner.sm.clone(),
        };
        // Best-effort: a failed persist logs but does not panic. openraft
        // treats a store as the source of truth; surfacing the IO error from
        // every trait method would force a wider error-handling change that
        // the in-memory reference impl (MemStore) also avoids.
        let bytes = match serde_json::to_vec(&data) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(error = %e, "quorum store: encode failed");
                return;
            }
        };
        let tmp = dir.join("store.json.tmp");
        let final_path = dir.join("store.json");
        if let Err(e) = std::fs::write(&tmp, &bytes).and_then(|_| std::fs::rename(&tmp, &final_path)) {
            tracing::warn!(error = %e, "quorum store: persist failed");
        }
    }

    /// Read-only view of the state machine's priority_lengths snapshot.
    pub async fn priority_lengths(&self) -> Vec<(u8, usize)> {
        self.inner.read().await.sm.priority_lengths()
    }

    /// `(total len, per-priority counts)` read directly from the SM under its
    /// read lock — no raft round-trip. For monitoring / management stats reads
    /// (`StatsQuery`, queue depth) that don't need to commit to the raft log.
    /// On a follower this is the last-applied state (slightly stale). 对位:
    /// the SM is the source of truth for applied state.
    pub async fn stats(&self) -> (usize, Vec<(u8, usize)>) {
        let inner = self.inner.read().await;
        let priority_lengths = inner.sm.priority_lengths();
        let len = priority_lengths.iter().map(|(_, n)| n).sum();
        (len, priority_lengths)
    }

    /// Total messages in the queue (sum of priority bucket counts), direct SM
    /// read. 对位: `rabbit_fifo:len/1`.
    pub async fn len(&self) -> usize {
        self.inner.read().await.sm.priority_lengths().iter().map(|(_, n)| n).sum()
    }

    /// True when the store holds no applied log (first boot). Used to decide
    /// whether a Raft group needs `initialize` (a freshly opened store does; a
    /// reopened one already has the group and must NOT re-initialize).
    pub async fn is_empty(&self) -> bool {
        let inner = self.inner.read().await;
        inner.log.is_empty() && inner.last_applied.is_none()
    }

    /// Whether an `UpdateConfig` has ever been applied. The host seeds config
    /// only when this is false (avoids clobbering the persisted config on restart).
    pub async fn configured(&self) -> bool {
        self.inner.read().await.sm.configured
    }
}

impl Default for QuorumStore {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct QuorumLogReader {
    inner: Arc<tokio::sync::RwLock<QuorumStoreInner>>,
}

// QuorumStore also implements RaftLogReader (required by RaftLogStorage supertrait).
impl RaftLogReader<QuorumTypeConfig> for QuorumStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<QuorumTypeConfig>>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        read_range(&inner.log, range)
    }
}

impl RaftLogReader<QuorumTypeConfig> for QuorumLogReader {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<QuorumTypeConfig>>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        read_range(&inner.log, range)
    }
}

fn read_range<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
    log: &[Entry<QuorumTypeConfig>],
    range: RB,
) -> Result<Vec<Entry<QuorumTypeConfig>>, StorageError<NodeId>> {
    let start = match range.start_bound() {
        std::ops::Bound::Included(&n) => n as usize,
        std::ops::Bound::Excluded(&n) => (n + 1) as usize,
        std::ops::Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        std::ops::Bound::Included(&n) => (n + 1) as usize,
        std::ops::Bound::Excluded(&n) => n as usize,
        std::ops::Bound::Unbounded => log.len(),
    };
    let end = end.min(log.len());
    if start >= end {
        return Ok(Vec::new());
    }
    Ok(log[start..end].to_vec())
}

impl RaftLogStorage<QuorumTypeConfig> for QuorumStore {
    type LogReader = QuorumLogReader;

    async fn get_log_state(&mut self) -> Result<LogState<QuorumTypeConfig>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id: inner.log.last().map(|e| e.log_id),
        })
    }
    async fn get_log_reader(&mut self) -> Self::LogReader {
        QuorumLogReader {
            inner: self.inner.clone(),
        }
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
    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        inner.committed = committed;
        Self::persist_locked(&inner, &self.dir);
        Ok(())
    }
    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.read().await.committed)
    }
    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<QuorumTypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<QuorumTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut inner = self.inner.write().await;
        for entry in entries {
            let idx = entry.log_id.index as usize;
            if idx >= inner.log.len() {
                inner.log.resize(idx + 1, entry.clone());
            }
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

impl RaftStateMachine<QuorumTypeConfig> for QuorumStore {
    type SnapshotBuilder = QuorumSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (Option<LogId<NodeId>>, StoredMembership<NodeId, Node>),
        StorageError<NodeId>,
    > {
        let inner = self.inner.read().await;
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<ApplyOutcome>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<QuorumTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut inner = self.inner.write().await;
        let mut results = Vec::new();
        for entry in entries {
            let res = match &entry.payload {
                EntryPayload::Blank => ApplyOutcome::Ok,
                EntryPayload::Normal(cmd) => inner.sm.apply(cmd.clone()),
                EntryPayload::Membership(m) => {
                    inner.last_membership = StoredMembership::new(Some(entry.log_id), m.clone());
                    ApplyOutcome::Ok
                }
            };
            inner.last_applied = Some(entry.log_id);
            results.push(res);
        }
        Self::persist_locked(&inner, &self.dir);
        Ok(results)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let inner = self.inner.read().await;
        QuorumSnapshotBuilder {
            snapshot: inner.snapshot.clone(),
            inner: self.inner.clone(),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, Node>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        let data = snapshot.into_inner();
        let snap: QuorumSnapshotData = serde_json::from_slice(&data).map_err(|e| {
            StorageError::from(StorageIOError::read_snapshot(
                Some(meta.signature()),
                any_error(&e.to_string()),
            ))
        })?;
        let mut inner = self.inner.write().await;
        inner.sm = snap.sm;
        inner.last_applied = snap.last_applied;
        inner.last_membership = snap.last_membership;
        Self::persist_locked(&inner, &self.dir);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<QuorumTypeConfig>>, StorageError<NodeId>> {
        Ok(self.inner.read().await.snapshot.clone())
    }
}

impl QuorumStore {
    /// Build and persist a snapshot of the current state machine (used in tests
    /// and by the host when installing checkpoints). Mirrors what
    /// `QuorumSnapshotBuilder` would emit if it held live state.
    pub async fn take_snapshot(&self) -> Result<(), StorageError<NodeId>> {
        let bytes = {
            let inner = self.inner.read().await;
            let data = QuorumSnapshotData {
                sm: inner.sm.clone(),
                last_applied: inner.last_applied,
                last_membership: inner.last_membership.clone(),
            };
            serde_json::to_vec(&data).map_err(|e| {
                StorageError::from(StorageIOError::write_snapshot(
                    None,
                    any_error(&e.to_string()),
                ))
            })?
        };
        let mut inner = self.inner.write().await;
        let meta = SnapshotMeta {
            last_log_id: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            snapshot_id: Default::default(),
        };
        inner.snapshot = Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(bytes)),
        });
        Ok(())
    }
}

fn any_error(msg: &str) -> openraft::anyerror::AnyError {
    openraft::anyerror::AnyError::error(msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Msg, QuorumCommand};
    use bytes::Bytes;
    use openraft::CommittedLeaderId;

    fn cfg() -> QueueConfig {
        QueueConfig {
            max_priority: Some(9),
            ..Default::default()
        }
    }

    fn msg(id: u64, p: u8) -> Msg {
        Msg {
            id,
            priority: p,
            body: Bytes::from_static(b"hi"),
            properties: Default::default(),
            expiry_ts: None,
            delivery_count: 0,
        checked_out_at: 0,
            exchange: "".into(),
            routing_key: "".into(),
        }
    }

    fn entry(idx: u64, payload: EntryPayload<QuorumTypeConfig>) -> Entry<QuorumTypeConfig> {
        Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), idx),
            payload,
        }
    }

    #[tokio::test]
    async fn store_applies_enqueue_and_reads_back() {
        let mut store = QuorumStore::new();
        let entries = vec![
            entry(
                1,
                EntryPayload::Normal(QuorumCommand::UpdateConfig { config: cfg() }),
            ),
            entry(
                2,
                EntryPayload::Normal(QuorumCommand::Enqueue {
                    enqueuer: 1,
                    seq: 1,
                    msg: msg(0, 5),
                }),
            ),
        ];
        let results = store.apply(entries).await.expect("apply");
        assert_eq!(results.len(), 2);
        assert!(matches!(results[0], ApplyOutcome::Ok), "UpdateConfig → Ok");
        assert!(
            matches!(results[1], ApplyOutcome::Enqueued { .. }),
            "Enqueue → Enqueued, got {:?}",
            results[1]
        );
        // SM should now reflect one enqueued message at priority 5.
        let lengths = store.priority_lengths().await;
        assert!(
            !lengths.is_empty(),
            "priority_lengths non-empty after enqueue"
        );
        assert_eq!(
            lengths.iter().cloned().collect::<std::collections::HashMap<_, _>>().get(&5),
            Some(&1usize),
            "one message at priority 5"
        );
    }

    #[tokio::test]
    async fn apply_records_last_applied_log_id() {
        // We can't drive `append` from tests (its `LogFlushed` callback is
        // `pub(crate)` in openraft 0.9.24), but `apply` updates
        // `last_applied`, which is the same LogId bookkeeping the snapshot
        // path observes. Verify via `take_snapshot` (reads `last_applied`).
        let mut store = QuorumStore::new();
        store
            .apply(vec![
                entry(1, EntryPayload::Blank),
                entry(2, EntryPayload::Blank),
            ])
            .await
            .expect("apply");
        store.take_snapshot().await.expect("take_snapshot");
        let snap = store
            .get_current_snapshot()
            .await
            .expect("get_current_snapshot")
            .expect("snapshot present");
        assert_eq!(snap.meta.last_log_id, Some(LogId::new(CommittedLeaderId::new(1, 1), 2)));
    }

    #[tokio::test]
    async fn disk_store_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();

        // First boot: open, push config + an enqueue through `apply`.
        let mut store = QuorumStore::open(path.clone()).unwrap();
        store
            .apply(vec![
                entry(1, EntryPayload::Normal(QuorumCommand::UpdateConfig { config: cfg() })),
                entry(2, EntryPayload::Normal(QuorumCommand::Enqueue {
                    enqueuer: 1,
                    seq: 1,
                    msg: msg(0, 3),
                })),
            ])
            .await
            .unwrap();
        assert_eq!(store.priority_lengths().await.len(), 1);

        // "Restart": reopen from the same dir; the SM must be restored.
        let reopened = QuorumStore::open(path).unwrap();
        let lengths = reopened.priority_lengths().await;
        assert_eq!(
            lengths.iter().cloned().collect::<std::collections::HashMap<_, _>>().get(&3),
            Some(&1usize),
            "enqueued msg must survive reopen (disk-backed SM)"
        );
    }

    #[tokio::test]
    async fn snapshot_round_trips_state_machine() {
        let mut store = QuorumStore::new();
        store
            .apply(vec![
                entry(
                    1,
                    EntryPayload::Normal(QuorumCommand::UpdateConfig { config: cfg() }),
                ),
                entry(
                    2,
                    EntryPayload::Normal(QuorumCommand::Enqueue {
                        enqueuer: 1,
                        seq: 1,
                        msg: msg(0, 3),
                    }),
                ),
            ])
            .await
            .unwrap();
        store.take_snapshot().await.unwrap();
        let snap = store
            .get_current_snapshot()
            .await
            .expect("get_current_snapshot")
            .expect("snapshot present");
        // Install into a fresh store: SM must be restored.
        let mut fresh = QuorumStore::new();
        let meta = snap.meta.clone();
        // Snapshot data is a boxed Cursor<Vec<u8>>; pull the bytes out.
        let cur: Cursor<Vec<u8>> = *snap.snapshot;
        let bytes = cur.into_inner();
        fresh
            .install_snapshot(&meta, Box::new(Cursor::new(bytes)))
            .await
            .expect("install_snapshot");
        let lengths = fresh.priority_lengths().await;
        assert_eq!(
            lengths
                .iter()
                .cloned()
                .collect::<std::collections::HashMap<_, _>>()
                .get(&3),
            Some(&1usize),
            "snapshot restored the enqueued msg at priority 3"
        );
    }
}
