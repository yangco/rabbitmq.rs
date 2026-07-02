//! Stream queue Raft state machine (pure — no IO).
//! 对位: osiris writer apply path (append / dedup / retention / offset).

use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::types::*;

/// First offset of a fresh stream (RabbitMQ streams are 1-based).
pub const FIRST_OFFSET: Offset = 1;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StreamStateMachine {
    pub config: StreamConfig,
    pub log: Vec<StreamRecord>,
    /// `(publisher, publishing_id)` dedup set. Entries are pruned when their
    /// record is trimmed by retention, so a republish of a trimmed record
    /// appends fresh (对位 osiris's bounded dedup window).
    pub seen: HashSet<(u64, u64)>,
    /// `(consumer_name, stream)` → last stored server-side offset.
    pub offsets: HashMap<(String, String), Offset>,
    /// Retention window start (monotonic; the first live record's offset).
    pub first_offset: Offset,
    /// Running sum of `log[].body.len()`; drives `max-length-bytes` trimming.
    pub total_body_bytes: u64,
    /// Records trimmed by retention that the host must route to the DL stream.
    /// Drained via the `DrainTrimmed` command.
    pub trimmed: Vec<StreamRecord>,
    /// Whether an `UpdateConfig` has ever been applied (host seeds config only
    /// on first boot). Persisted with the SM.
    pub configured: bool,
}

impl StreamStateMachine {
    pub fn new(config: StreamConfig) -> Self {
        StreamStateMachine {
            config,
            log: Vec::new(),
            seen: HashSet::new(),
            offsets: HashMap::new(),
            first_offset: FIRST_OFFSET,
            total_body_bytes: 0,
            trimmed: Vec::new(),
            configured: false,
        }
    }

    /// The offset the next appended record will receive.
    pub fn next_offset(&self) -> Offset {
        self.first_offset + self.log.len() as u64
    }

    pub fn apply(&mut self, cmd: StreamCommand) -> ApplyOutcome {
        match cmd {
            StreamCommand::UpdateConfig { config } => {
                self.config = config;
                self.configured = true;
                ApplyOutcome::Ok
            }
            StreamCommand::Append { publisher, publishing_id, body, properties, filter_values } => {
                let key = (publisher, publishing_id);
                if let Some(off) = self.seen_offset(&key) {
                    return ApplyOutcome::Duplicate { offset: off };
                }
                self.seen.insert(key);
                let offset = self.next_offset();
                let rec = StreamRecord {
                    offset,
                    publisher,
                    publishing_id,
                    body: body.clone(),
                    properties,
                    filter_values,
                    timestamp_ms: now_ms(),
                };
                self.total_body_bytes += body.len() as u64;
                self.log.push(rec);
                self.enforce_max_length_bytes();
                ApplyOutcome::Appended { offset }
            }
            StreamCommand::StoreOffset { name, stream, offset } => {
                self.offsets.insert((name, stream), offset);
                ApplyOutcome::OffsetStored
            }
            StreamCommand::QueryOffset { name, stream } => ApplyOutcome::Offset {
                offset: self.offsets.get(&(name, stream)).copied().unwrap_or(0),
            },
            StreamCommand::Expire => {
                self.expire_at(now_ms());
                ApplyOutcome::Ok
            }
            StreamCommand::DrainTrimmed => {
                let drained = std::mem::take(&mut self.trimmed);
                ApplyOutcome::Trimmed(drained)
            }
        }
    }

    /// Offset of an already-seen `(publisher, publishing_id)`, if still live.
    fn seen_offset(&self, key: &(u64, u64)) -> Option<Offset> {
        if self.seen.contains(key) {
            self.log.iter().find(|r| (r.publisher, r.publishing_id) == *key).map(|r| r.offset)
        } else {
            None
        }
    }

    /// Read up to `max` live records starting at `offset`, for the host's
    /// delivery driver. Reads before `first_offset` (retention-trimmed) or past
    /// the tail return empty — the host surfaces `OffsetOutOfRange`.
    pub fn read_from(&self, offset: Offset, max: usize) -> &[StreamRecord] {
        if self.log.is_empty() || offset < self.first_offset {
            return &[];
        }
        let start = (offset - self.first_offset) as usize;
        if start >= self.log.len() {
            return &[];
        }
        let end = (start + max).min(self.log.len());
        &self.log[start..end]
    }

    /// Trim head while retained body bytes exceed `max-length-bytes`.
    fn enforce_max_length_bytes(&mut self) {
        let Some(cap) = self.config.max_length_bytes else { return };
        while self.total_body_bytes > cap && !self.log.is_empty() {
            self.drop_head();
        }
    }

    /// Trim head records older than `max-age`. Exposed (not a command) so tests
    /// can drive it with a deterministic clock; the `Expire` command calls this
    /// with `now_ms()`.
    pub fn expire_at(&mut self, now_ms: u64) {
        let Some(max_age) = self.config.max_age_ms else { return };
        while let Some(front) = self.log.first() {
            if front.timestamp_ms.saturating_add(max_age) <= now_ms {
                self.drop_head();
            } else {
                break;
            }
        }
    }

    /// Drop the head record (advance `first_offset`, update accounting + dedup).
    /// When a DL stream is configured, the record is buffered in `trimmed` for
    /// the host to dead-letter-route instead of being discarded.
    fn drop_head(&mut self) {
        let removed = self.log.remove(0);
        self.total_body_bytes = self.total_body_bytes.saturating_sub(removed.body.len() as u64);
        self.seen.remove(&(removed.publisher, removed.publishing_id));
        self.first_offset += 1;
        if self.config.dlx_stream.is_some() {
            self.trimmed.push(removed);
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn cfg() -> StreamConfig {
        StreamConfig::default()
    }

    fn append(sm: &mut StreamStateMachine, publisher: u64, pid: u64, body: &[u8]) -> ApplyOutcome {
        sm.apply(StreamCommand::Append {
            publisher,
            publishing_id: pid,
            body: Bytes::copy_from_slice(body),
            properties: Bytes::new(), filter_values: HashMap::new(),
        })
    }

    #[test]
    fn append_assigns_increasing_offsets() {
        let mut sm = StreamStateMachine::new(cfg());
        assert!(matches!(append(&mut sm, 1, 1, b"a"), ApplyOutcome::Appended { offset: 1 }));
        assert!(matches!(append(&mut sm, 1, 2, b"b"), ApplyOutcome::Appended { offset: 2 }));
        assert!(matches!(append(&mut sm, 2, 1, b"c"), ApplyOutcome::Appended { offset: 3 }));
    }

    #[test]
    fn append_dedups_by_publisher_publishing_id() {
        let mut sm = StreamStateMachine::new(cfg());
        append(&mut sm, 1, 1, b"a");
        // Re-publish the same (publisher, publishing_id) → duplicate, original offset.
        match append(&mut sm, 1, 1, b"a") {
            ApplyOutcome::Duplicate { offset } => assert_eq!(offset, 1),
            other => panic!("expected Duplicate, got {other:?}"),
        }
        // Different publisher with same publishing_id is NOT a duplicate.
        // (The duplicate above did not consume an offset, so this is offset 2.)
        assert!(matches!(append(&mut sm, 2, 1, b"b"), ApplyOutcome::Appended { offset: 2 }));
        assert_eq!(sm.log.len(), 2);
    }

    #[test]
    fn max_length_bytes_trims_head_and_advances_first_offset() {
        let config = StreamConfig { max_length_bytes: Some(5), max_age_ms: None, ..Default::default() };
        let mut sm = StreamStateMachine::new(config);
        // Each body 3 bytes; cap 5 → after 2nd append (6 bytes) the head drops.
        append(&mut sm, 1, 1, b"aaa"); // 3 bytes
        append(&mut sm, 1, 2, b"bbb"); // 6 bytes > 5 → drop "aaa"
        assert_eq!(sm.first_offset, 2, "first_offset advances past trimmed head");
        assert_eq!(sm.log.len(), 1);
        assert_eq!(sm.log[0].body.as_ref(), b"bbb");
        // read_from before first_offset is empty.
        assert!(sm.read_from(1, 10).is_empty());
        assert_eq!(sm.read_from(2, 10).len(), 1);
    }

    #[test]
    fn max_age_expires_head() {
        let config = StreamConfig { max_length_bytes: None, max_age_ms: Some(1000), ..Default::default() };
        let mut sm = StreamStateMachine::new(config);
        append(&mut sm, 1, 1, b"a");
        append(&mut sm, 1, 2, b"b");
        // Force the head record's timestamp into the past; keep the tail fresh.
        sm.log[0].timestamp_ms = 0;
        let now = 2000; // 0 + 1000 <= 2000 → expired; tail (now-ish) survives.
        sm.expire_at(now);
        assert_eq!(sm.first_offset, 2, "expired head record trimmed");
        assert_eq!(sm.log.len(), 1);
    }

    #[test]
    fn trimmed_record_can_be_reappended() {
        // When retention trims a record, its dedup entry is pruned, so the same
        // (publisher, publishing_id) re-appends at a new offset.
        let config = StreamConfig { max_length_bytes: Some(2), max_age_ms: None, ..Default::default() };
        let mut sm = StreamStateMachine::new(config);
        append(&mut sm, 1, 1, b"aa"); // 2 bytes, at cap
        append(&mut sm, 1, 2, b"bb"); // 4 bytes > 2 → trim pid=1
        // Re-publish pid=1 → new offset (not a duplicate).
        match append(&mut sm, 1, 1, b"cc") {
            ApplyOutcome::Appended { offset } => assert!(offset >= 2, "re-append got offset {offset}"),
            other => panic!("expected Appended, got {other:?}"),
        }
    }

    #[test]
    fn store_and_query_offset_round_trip() {
        let mut sm = StreamStateMachine::new(cfg());
        sm.apply(StreamCommand::StoreOffset { name: "c1".into(), stream: "s".into(), offset: 7 });
        match sm.apply(StreamCommand::QueryOffset { name: "c1".into(), stream: "s".into() }) {
            ApplyOutcome::Offset { offset } => assert_eq!(offset, 7),
            other => panic!("expected Offset, got {other:?}"),
        }
        // Unknown consumer/stream → 0.
        assert!(matches!(
            sm.apply(StreamCommand::QueryOffset { name: "x".into(), stream: "s".into() }),
            ApplyOutcome::Offset { offset: 0 }
        ));
    }

    #[test]
    fn read_from_supports_replay_and_tail_bounds() {
        let mut sm = StreamStateMachine::new(cfg());
        for i in 0..5u8 {
            append(&mut sm, 1, i as u64 + 1, &[i]);
        }
        // Replay from offset 3, max 2 → records at offsets 3,4.
        let batch = sm.read_from(3, 2);
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].offset, 3);
        assert_eq!(batch[1].offset, 4);
        // Past the tail → empty.
        assert!(sm.read_from(10, 5).is_empty());
    }

    #[test]
    fn dlx_stream_buffers_trimmed_records() {
        // Configure a stream with max-length-bytes + a DL stream. Trimmed
        // records should be buffered for dead-letter routing instead of dropped.
        let config = StreamConfig {
            max_length_bytes: Some(2),
            max_age_ms: None,
            dlx_stream: Some("dl".into()),
        };
        let mut sm = StreamStateMachine::new(config);
        // 2 bytes each; cap=2 → after 2nd append (4 bytes), the head drops.
        append(&mut sm, 1, 1, b"aa"); // 2 bytes at cap
        append(&mut sm, 1, 2, b"bb"); // 4 > 2 → trim "aa"
        // Drain the trimmed buffer.
        match sm.apply(StreamCommand::DrainTrimmed) {
            ApplyOutcome::Trimmed(recs) => {
                assert_eq!(recs.len(), 1, "trimmed record buffered for DLX");
                assert_eq!(recs[0].body.as_ref(), b"aa");
                assert_eq!(recs[0].publisher, 1);
                assert_eq!(recs[0].publishing_id, 1);
            }
            other => panic!("expected Trimmed, got {other:?}"),
        }
        // Second drain is empty.
        assert!(matches!(sm.apply(StreamCommand::DrainTrimmed), ApplyOutcome::Trimmed(v) if v.is_empty()));
    }
}
