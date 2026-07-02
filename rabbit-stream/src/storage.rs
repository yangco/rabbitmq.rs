//! openraft 0.9.x v2 `RaftLogStorage` + `RaftStateMachine` for the stream queue.
//!
//! Mirrors `rabbit_quorum_queue::storage::QuorumStore` — same trait shapes,
//! same disk-backed persistence pattern. The only swap is the SM
//! (`StreamStateMachine`) and the type config.
//!
//! 对位: osiris raft integration.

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

use crate::state::StreamStateMachine;
use crate::types::{ApplyOutcome, StreamCommand, StreamConfig};

// ---- Type config ----

declare_raft_types!(
    pub StreamTypeConfig:
        D = StreamCommand,
        R = ApplyOutcome,
);

pub type NodeId = u64;
pub use openraft::BasicNode as Node;

// ---- Snapshot data ----

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StreamSnapshotData {
    sm: StreamStateMachine,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
}

// ---- Snapshot builder ----

#[derive(Clone)]
pub struct StreamSnapshotBuilder {
    snapshot: Option<Snapshot<StreamTypeConfig>>,
}

impl RaftSnapshotBuilder<StreamTypeConfig> for StreamSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<StreamTypeConfig>, StorageError<NodeId>> {
        match &self.snapshot {
            Some(s) => Ok(s.clone()),
            None => Err(StorageError::from(StorageIOError::read_state_machine(
                any_error("no snapshot available"),
            ))),
        }
    }
}

// ---- Store ----

#[derive(Clone)]
pub struct StreamStore {
    inner: Arc<tokio::sync::RwLock<StreamStoreInner>>,
    /// Persistence dir (`<data_dir>/stream/<name>/`). None = in-memory (tests).
    dir: Option<PathBuf>,
}

/// Persistable subset of [`StreamStoreInner`] (everything except the in-flight
/// `snapshot` cache).
#[derive(Serialize, Deserialize)]
struct StreamPersisted {
    log: Vec<Entry<StreamTypeConfig>>,
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
    sm: StreamStateMachine,
}

struct StreamStoreInner {
    log: Vec<Entry<StreamTypeConfig>>,
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
    sm: StreamStateMachine,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, Node>,
    snapshot: Option<Snapshot<StreamTypeConfig>>,
}

impl StreamStore {
    /// New in-memory store (no persistence) with an empty default SM.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(tokio::sync::RwLock::new(StreamStoreInner {
                log: Vec::new(),
                last_purged: None,
                committed: None,
                vote: None,
                sm: StreamStateMachine::new(StreamConfig::default()),
                last_applied: None,
                last_membership: StoredMembership::default(),
                snapshot: None,
            })),
            dir: None,
        }
    }

    /// Open (or create) a durable store rooted at `dir`.
    pub fn open(dir: PathBuf) -> std::io::Result<Self> {
        let path = dir.join("store.json");
        let inner = match std::fs::read(&path) {
            Ok(bytes) => {
                let p: StreamPersisted = serde_json::from_slice(&bytes)
                    .map_err(|e| std::io::Error::other(format!("decode {}: {e}", path.display())))?;
                StreamStoreInner {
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
                std::fs::create_dir_all(&dir)?;
                StreamStoreInner {
                    log: Vec::new(),
                    last_purged: None,
                    committed: None,
                    vote: None,
                    sm: StreamStateMachine::new(StreamConfig::default()),
                    last_applied: None,
                    last_membership: StoredMembership::default(),
                    snapshot: None,
                }
            }
            Err(e) => return Err(e),
        };
        Ok(Self { inner: Arc::new(tokio::sync::RwLock::new(inner)), dir: Some(dir) })
    }

    /// Read-only view of the SM's live window (host delivery driver).
    pub async fn read_from(&self, offset: crate::types::Offset, max: usize) -> Vec<crate::types::StreamRecord> {
        self.inner.read().await.sm.read_from(offset, max).to_vec()
    }
    /// First live offset (retention window start).
    pub async fn first_offset(&self) -> crate::types::Offset {
        self.inner.read().await.sm.first_offset
    }
    /// Next offset to be assigned (first_offset + log.len()).
    pub async fn next_offset(&self) -> crate::types::Offset {
        self.inner.read().await.sm.next_offset()
    }

    /// True when the store holds no applied log (first boot).
    pub async fn is_empty(&self) -> bool {
        let inner = self.inner.read().await;
        inner.log.is_empty() && inner.last_applied.is_none()
    }
    /// Whether an `UpdateConfig` has ever been applied.
    pub async fn configured(&self) -> bool {
        self.inner.read().await.sm.configured
    }

    fn persist_locked(inner: &StreamStoreInner, dir: &Option<PathBuf>) {
        let Some(dir) = dir else { return };
        let data = StreamPersisted {
            log: inner.log.clone(),
            last_purged: inner.last_purged,
            committed: inner.committed,
            vote: inner.vote,
            last_applied: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            sm: inner.sm.clone(),
        };
        let bytes = match serde_json::to_vec(&data) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(error = %e, "stream store: encode failed");
                return;
            }
        };
        let tmp = dir.join("store.json.tmp");
        let final_path = dir.join("store.json");
        if let Err(e) = std::fs::write(&tmp, &bytes).and_then(|_| std::fs::rename(&tmp, &final_path)) {
            tracing::warn!(error = %e, "stream store: persist failed");
        }
    }
}

impl Default for StreamStore {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct StreamLogReader {
    inner: Arc<tokio::sync::RwLock<StreamStoreInner>>,
}

impl RaftLogReader<StreamTypeConfig> for StreamStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<StreamTypeConfig>>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        read_range(&inner.log, range)
    }
}

impl RaftLogReader<StreamTypeConfig> for StreamLogReader {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<StreamTypeConfig>>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        read_range(&inner.log, range)
    }
}

fn read_range<RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend>(
    log: &[Entry<StreamTypeConfig>],
    range: RB,
) -> Result<Vec<Entry<StreamTypeConfig>>, StorageError<NodeId>> {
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

impl RaftLogStorage<StreamTypeConfig> for StreamStore {
    type LogReader = StreamLogReader;

    async fn get_log_state(&mut self) -> Result<LogState<StreamTypeConfig>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id: inner.log.last().map(|e| e.log_id),
        })
    }
    async fn get_log_reader(&mut self) -> Self::LogReader {
        StreamLogReader { inner: self.inner.clone() }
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
        callback: LogFlushed<StreamTypeConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<StreamTypeConfig>> + OptionalSend,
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

impl RaftStateMachine<StreamTypeConfig> for StreamStore {
    type SnapshotBuilder = StreamSnapshotBuilder;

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
        I: IntoIterator<Item = Entry<StreamTypeConfig>> + OptionalSend,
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
        StreamSnapshotBuilder { snapshot: inner.snapshot.clone() }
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
        let snap: StreamSnapshotData = serde_json::from_slice(&data).map_err(|e| {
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
    ) -> Result<Option<Snapshot<StreamTypeConfig>>, StorageError<NodeId>> {
        Ok(self.inner.read().await.snapshot.clone())
    }
}

impl StreamStore {
    /// Build + cache a snapshot of the current SM (used by tests / host).
    pub async fn take_snapshot(&self) -> Result<(), StorageError<NodeId>> {
        let bytes = {
            let inner = self.inner.read().await;
            let data = StreamSnapshotData {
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
    use crate::types::{StreamCommand, StreamConfig};
    use bytes::Bytes;
    use openraft::CommittedLeaderId;

    fn entry(idx: u64, payload: EntryPayload<StreamTypeConfig>) -> Entry<StreamTypeConfig> {
        Entry { log_id: LogId::new(CommittedLeaderId::new(1, 1), idx), payload }
    }

    #[tokio::test]
    async fn disk_store_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let mut store = StreamStore::open(path.clone()).unwrap();
        store
            .apply(vec![
                entry(1, EntryPayload::Normal(StreamCommand::UpdateConfig { config: StreamConfig::default() })),
                entry(2, EntryPayload::Normal(StreamCommand::Append {
                    publisher: 1,
                    publishing_id: 1,
                    body: Bytes::from_static(b"x"),
                    properties: Bytes::new(), filter_values: Default::default(),
                })),
            ])
            .await
            .unwrap();
        assert_eq!(store.next_offset().await, 2);

        // "Restart": reopen from the same dir; the appended record survives.
        let reopened = StreamStore::open(path).unwrap();
        assert_eq!(reopened.next_offset().await, 2, "stream append must survive reopen");
        assert_eq!(reopened.first_offset().await, 1);
        assert_eq!(reopened.read_from(1, 10).await.len(), 1);
    }
}
