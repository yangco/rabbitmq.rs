//! Classic queue persistence: segmented append-only message store + index.
//!
//! 对位: deps/rabbit 的 rabbit_backing_queue.erl (BackingQueue trait),
//! rabbit_classic_queue_store_v2.erl (segmented message store),
//! rabbit_classic_queue_index_v2.erl (per-segment index). P4 MVP: whole-segment
//! GC (a fully-acked segment is reclaimed); partial-segment/dead-key GC and
//! cross-queue dedup are later phases.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use amqp_codec::generated::BasicProperties;

/// Server-internal message id (per-queue monotonic).
pub type MsgId = u64;

/// Pluggable backing-queue storage interface. 对位: rabbit_backing_queue
/// (publish/ack subset).
pub trait BackingQueue: Send {
    fn append(
        &mut self,
        msg_id: MsgId,
        properties: &BasicProperties,
        body: &[u8],
    ) -> std::io::Result<()>;
    fn mark_delivered(&mut self, msg_id: MsgId) -> std::io::Result<()>;
    fn mark_acked(&mut self, msg_id: MsgId) -> std::io::Result<()>;
}

/// Messages per segment before rolling to the next segment file.
pub const SEGMENT_MAX_ENTRIES: u32 = 2048;

const IDX_ENTRY_LEN: u64 = 17; // msg_id:8 + offset:8 + state:1

/// A recovered message (state != acked) loaded on startup.
#[derive(Debug, Clone, PartialEq)]
pub struct RecoveredMessage {
    pub msg_id: MsgId,
    pub properties: BasicProperties,
    pub body: Vec<u8>,
}

/// Segmented append-only store for one durable queue's persistent messages.
///
/// Files under `dir`: `seg_NNNNN.msg` (records) + `seg_NNNNN.idx` (index).
pub struct SegmentStore {
    dir: PathBuf,
    current_seg: u32,
    seg_entries: u32,
    /// Running write offset within the current segment's .msg file.
    current_offset: u64,
    /// msg_id -> (segment, slot index within that segment's .idx).
    locations: HashMap<MsgId, (u32, u64)>,
    /// Per segment: total messages ever appended.
    total_counts: HashMap<u32, u32>,
    /// Per segment: messages acked (for whole-segment GC).
    ack_counts: HashMap<u32, u32>,
}

impl SegmentStore {
    /// Create a fresh store for `dir` (the queue's directory). Existing files
    /// are appended to; use [`SegmentStore::open`] to recover instead.
    pub fn create(dir: PathBuf) -> std::io::Result<Self> {
        std::fs::create_dir_all(&dir)?;
        Ok(SegmentStore {
            dir,
            current_seg: 0,
            seg_entries: 0,
            current_offset: 0,
            locations: HashMap::new(),
            total_counts: HashMap::new(),
            ack_counts: HashMap::new(),
        })
    }

    fn msg_path(&self, seg: u32) -> PathBuf {
        self.dir.join(format!("seg_{seg:05}.msg"))
    }
    fn idx_path(&self, seg: u32) -> PathBuf {
        self.dir.join(format!("seg_{seg:05}.idx"))
    }

    fn ensure_segment(&mut self) -> std::io::Result<()> {
        if self.seg_entries >= SEGMENT_MAX_ENTRIES {
            self.current_seg += 1;
            self.seg_entries = 0;
            self.current_offset = 0;
        }
        Ok(())
    }

    /// Append a message record + index entry, fsyncing per publish.
    pub fn append(
        &mut self,
        msg_id: MsgId,
        properties: &BasicProperties,
        body: &[u8],
    ) -> std::io::Result<()> {
        self.ensure_segment()?;
        let seg = self.current_seg;

        // Encode properties once.
        let mut props_buf = bytes::BytesMut::new();
        properties.encode(&mut props_buf);
        let props_bytes = &props_buf[..];

        let record_len =
            8 + 4 + props_bytes.len() as u32 + 4 + body.len() as u32; // msg_id + props_len + props + body_len + body

        let offset = self.current_offset;
        // Append the .msg record.
        let mut msg_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.msg_path(seg))?;
        msg_file.write_all(&record_len.to_be_bytes())?; // len:u32 (not strictly needed for append, kept for future partial-GC)
        msg_file.write_all(&msg_id.to_be_bytes())?;
        msg_file.write_all(&(props_bytes.len() as u32).to_be_bytes())?;
        msg_file.write_all(props_bytes)?;
        msg_file.write_all(&(body.len() as u32).to_be_bytes())?;
        msg_file.write_all(body)?;
        msg_file.flush()?;
        msg_file.sync_all()?;

        // Append the .idx entry (state = 0 available).
        let slot = self.seg_entries as u64;
        let mut idx_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.idx_path(seg))?;
        idx_file.write_all(&msg_id.to_be_bytes())?;
        idx_file.write_all(&offset.to_be_bytes())?;
        idx_file.write_all(&[0u8])?; // state available
        idx_file.flush()?;
        idx_file.sync_all()?;

        self.locations.insert(msg_id, (seg, slot));
        *self.total_counts.entry(seg).or_insert(0) += 1;
        self.seg_entries += 1;
        self.current_offset += 4 + record_len as u64;
        Ok(())
    }

    /// Number of distinct messages currently located (for tests).
    pub fn located_count(&self) -> usize {
        self.locations.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn props() -> BasicProperties {
        BasicProperties::default()
    }

    fn count_records(msg_path: &Path) -> usize {
        // Read the whole file and count records by parsing len-prefixed entries.
        let mut buf = Vec::new();
        File::open(msg_path).unwrap().read_to_end(&mut buf).unwrap();
        let mut i = 0;
        let mut n = 0;
        while i + 4 <= buf.len() {
            let len = u32::from_be_bytes(buf[i..i + 4].try_into().unwrap()) as usize;
            i += 4 + len;
            n += 1;
        }
        n
    }

    #[test]
    fn append_then_count_messages() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = SegmentStore::create(tmp.path().to_path_buf()).unwrap();
        for i in 0..3u64 {
            s.append(i, &props(), &format!("body{i}").into_bytes()).unwrap();
        }
        assert_eq!(count_records(&s.msg_path(0)), 3);
        let idx_len = std::fs::metadata(s.idx_path(0)).unwrap().len();
        assert_eq!(idx_len, 3 * IDX_ENTRY_LEN);
        assert_eq!(s.located_count(), 3);
    }

    #[test]
    fn append_rolls_new_segment_at_threshold() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = SegmentStore::create(tmp.path().to_path_buf()).unwrap();
        for i in 0..(SEGMENT_MAX_ENTRIES as u64 + 1) {
            s.append(i, &props(), b"x").unwrap();
        }
        assert_eq!(count_records(&s.msg_path(0)), SEGMENT_MAX_ENTRIES as usize);
        assert!(s.msg_path(1).exists());
        assert_eq!(count_records(&s.msg_path(1)), 1);
    }

    #[test]
    fn properties_round_trip_through_bytes() {
        let p = BasicProperties {
            delivery_mode: Some(2),
            content_type: Some("text/plain".into()),
            ..Default::default()
        };
        let mut buf = bytes::BytesMut::new();
        p.encode(&mut buf);
        let mut cursor = &buf[..];
        let decoded = BasicProperties::decode(&mut cursor).unwrap();
        assert_eq!(decoded, p);
    }
}
