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
use std::path::PathBuf;
#[cfg(test)]
use std::path::Path;

use memmap2::MmapMut;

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
    /// Batch-fsync all dirty files (P9 periodic sync).
    fn sync(&mut self) -> std::io::Result<()>;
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
    /// Segments with un-fsync'd writes (for batch sync).
    dirty_segments: std::collections::HashSet<u32>,
    /// mmap'd .msg file for the current segment.
    msg_mmap: Option<MmapMut>,
    /// Underlying .msg file handle (for set_len / remap).
    msg_file: Option<File>,
    /// Current capacity of the mmap'd region (bytes).
    msg_cap: u64,
}

/// Initial size pre-allocated for each .msg segment file (1 MiB).
const MSG_FILE_INITIAL_SIZE: u64 = 1 << 20;

impl SegmentStore {
    /// Create a fresh store for `dir` (the queue's directory). Existing files
    /// are appended to; use [`SegmentStore::open`] to recover instead.
    pub fn create(dir: PathBuf) -> std::io::Result<Self> {
        std::fs::create_dir_all(&dir)?;
        let mut store = SegmentStore {
            dir,
            current_seg: 0,
            seg_entries: 0,
            current_offset: 0,
            locations: HashMap::new(),
            total_counts: HashMap::new(),
            ack_counts: HashMap::new(),
            dirty_segments: std::collections::HashSet::new(),
            msg_mmap: None,
            msg_file: None,
            msg_cap: 0,
        };
        store.ensure_msg_mmap()?;
        Ok(store)
    }

    /// Ensure the current segment's .msg file is mmap'd. Allocates or extends
    /// the file to MSG_FILE_INITIAL_SIZE if needed.
    fn ensure_msg_mmap(&mut self) -> std::io::Result<()> {
        let seg = self.current_seg;
        let path = self.msg_path(seg);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        let len = file.metadata()?.len();
        let cap = if len < MSG_FILE_INITIAL_SIZE {
            file.set_len(MSG_FILE_INITIAL_SIZE)?;
            MSG_FILE_INITIAL_SIZE
        } else {
            len
        };
        let mmap = unsafe { MmapMut::map_mut(&file)? };
        self.msg_mmap = Some(mmap);
        self.msg_file = Some(file);
        self.msg_cap = cap;
        Ok(())
    }

    /// Extend the current segment's .msg file + remap if the write would
    /// exceed the current capacity.
    fn maybe_extend_msg(&mut self, needed: u64) -> std::io::Result<()> {
        if self.current_offset + needed <= self.msg_cap {
            return Ok(());
        }
        // Flush old mmap, extend file, remap.
        if let Some(mmap) = self.msg_mmap.take() {
            mmap.flush()?;
        }
        let new_cap = (self.msg_cap * 2).max(self.current_offset + needed);
        if let Some(file) = &self.msg_file {
            file.set_len(new_cap)?;
            let mmap = unsafe { MmapMut::map_mut(file)? };
            self.msg_mmap = Some(mmap);
            self.msg_cap = new_cap;
        }
        Ok(())
    }

    fn msg_path(&self, seg: u32) -> PathBuf {
        self.dir.join(format!("seg_{seg:05}.msg"))
    }
    fn idx_path(&self, seg: u32) -> PathBuf {
        self.dir.join(format!("seg_{seg:05}.idx"))
    }

    fn ensure_segment(&mut self) -> std::io::Result<()> {
        if self.seg_entries >= SEGMENT_MAX_ENTRIES {
            // Flush + close old mmap before rolling.
            self.flush_msg_mmap()?;
            self.current_seg += 1;
            self.seg_entries = 0;
            self.current_offset = 0;
            self.ensure_msg_mmap()?;
        }
        Ok(())
    }

    /// Flush the current mmap to disk (msync async).
    fn flush_msg_mmap(&mut self) -> std::io::Result<()> {
        if let Some(mmap) = &self.msg_mmap {
            mmap.flush()?;
        }
        Ok(())
    }

    /// Append a message record + index entry via mmap.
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
            8 + 4 + props_bytes.len() as u32 + 4 + body.len() as u32;
        let total_write = 4 + record_len as u64; // len prefix + record

        // Ensure the mmap is large enough.
        self.maybe_extend_msg(total_write)?;

        let offset = self.current_offset;
        // Write directly to the mmap'd region — no syscall per write.
        if let Some(mmap) = &mut self.msg_mmap {
            let buf = &mut mmap[offset as usize..(offset + total_write) as usize];
            let mut pos = 0usize;
            buf[pos..pos+4].copy_from_slice(&record_len.to_be_bytes()); pos += 4;
            buf[pos..pos+8].copy_from_slice(&msg_id.to_be_bytes()); pos += 8;
            buf[pos..pos+4].copy_from_slice(&(props_bytes.len() as u32).to_be_bytes()); pos += 4;
            buf[pos..pos+props_bytes.len()].copy_from_slice(props_bytes); pos += props_bytes.len();
            buf[pos..pos+4].copy_from_slice(&(body.len() as u32).to_be_bytes()); pos += 4;
            buf[pos..pos+body.len()].copy_from_slice(body);
        }

        // Append the .idx entry (still via file write — random-access later).
        let slot = self.seg_entries as u64;
        let mut idx_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.idx_path(seg))?;
        idx_file.write_all(&msg_id.to_be_bytes())?;
        idx_file.write_all(&offset.to_be_bytes())?;
        idx_file.write_all(&[0u8])?;
        idx_file.flush()?;

        self.locations.insert(msg_id, (seg, slot));
        *self.total_counts.entry(seg).or_insert(0) += 1;
        self.seg_entries += 1;
        self.current_offset += total_write;
        self.dirty_segments.insert(seg);
        Ok(())
    }

    /// Number of distinct messages currently located (for tests).
    pub fn located_count(&self) -> usize {
        self.locations.len()
    }

    /// Batch-flush all dirty segments. Uses mmap flush (msync) for the current
    /// segment .msg and file sync_all for .idx + old segments. 对位 RabbitMQ
    /// msg_store persister.
    pub fn sync(&mut self) -> std::io::Result<()> {
        let dirty = std::mem::take(&mut self.dirty_segments);
        // Flush the current mmap'd segment first.
        self.flush_msg_mmap()?;
        // For old segments (no longer mmap'd), reopen + sync_all.
        for seg in dirty {
            if seg != self.current_seg {
                if let Ok(f) = OpenOptions::new().write(true).open(self.msg_path(seg)) {
                    let _ = f.sync_all();
                }
            }
            // .idx files are always file-based.
            if let Ok(f) = OpenOptions::new().write(true).open(self.idx_path(seg)) {
                let _ = f.sync_all();
            }
        }
        Ok(())
    }

    /// Rewrite the state byte of `msg_id`'s index entry in place.
    fn set_state(&mut self, msg_id: MsgId, state: u8) -> std::io::Result<()> {
        let Some((seg, slot)) = self.locations.get(&msg_id).copied() else {
            return Ok(()); // not a persisted message (transient) — nothing to do
        };
        let mut idx = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.idx_path(seg))?;
        // State byte sits at slot*17 + 16.
        idx.seek(SeekFrom::Start(slot * IDX_ENTRY_LEN + 16))?;
        idx.write_all(&[state])?;
        idx.flush()?;
        // No per-op fsync — batch sync (P9).
        self.dirty_segments.insert(seg);
        Ok(())
    }

    /// Mark a delivered (unacked) message. 对位: queue_index delivered state.
    pub fn mark_delivered(&mut self, msg_id: MsgId) -> std::io::Result<()> {
        self.set_state(msg_id, 1)
    }

    /// Mark a message acked; if the whole segment is now acked, reclaim its
    /// files (whole-segment GC).
    pub fn mark_acked(&mut self, msg_id: MsgId) -> std::io::Result<()> {
        self.set_state(msg_id, 2)?;
        let Some((seg, _)) = self.locations.get(&msg_id).copied() else {
            return Ok(());
        };
        *self.ack_counts.entry(seg).or_insert(0) += 1;
        self.locations.remove(&msg_id);
        let total = *self.total_counts.get(&seg).unwrap_or(&0);
        let acked = *self.ack_counts.get(&seg).unwrap_or(&0);
        if acked >= total && total > 0 {
            // Whole segment acked — reclaim files.
            let _ = std::fs::remove_file(self.msg_path(seg));
            let _ = std::fs::remove_file(self.idx_path(seg));
        }
        Ok(())
    }

    /// Open an existing store and recover the live (non-acked) messages.
    ///
    /// 对位: rabbit_classic_queue recovery / init from backing_queue recovery
    /// terms. Replays every segment's index; entries with state != 2 (available
    /// or delivered) are re-enqueued in (segment, slot) order. State=1
    /// (delivered/unacked at crash) is treated as available (re-delivered).
    /// Returns the live store ready for further appends.
    pub fn open(dir: PathBuf) -> std::io::Result<(SegmentStore, Vec<RecoveredMessage>)> {
        std::fs::create_dir_all(&dir)?;
        // Segments we can fully recover (those with a .idx). Tracked separately
        // from `max_seg_any` so a torn .msg with no .idx isn't reused.
        let mut segments: Vec<u32> = Vec::new();
        let mut max_seg_any: Option<u32> = None;
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(rest) = name.strip_prefix("seg_") {
                let stem = rest.strip_suffix(".idx").or_else(|| rest.strip_suffix(".msg"));
                if let Some(stem) = stem {
                    if let Ok(n) = stem.parse::<u32>() {
                        max_seg_any = Some(max_seg_any.map_or(n, |m| m.max(n)));
                        if rest.ends_with(".idx") {
                            segments.push(n);
                        }
                    }
                }
            }
        }
        segments.sort_unstable();

        let mut store = SegmentStore {
            dir: dir.clone(),
            current_seg: 0,
            seg_entries: 0,
            current_offset: 0,
            locations: HashMap::new(),
            total_counts: HashMap::new(),
            ack_counts: HashMap::new(),
            dirty_segments: std::collections::HashSet::new(),
            msg_mmap: None,
            msg_file: None,
            msg_cap: 0,
        };
        let mut recovered = Vec::new();

        for seg in &segments {
            let idx_path = store.idx_path(*seg);
            let msg_path = store.msg_path(*seg);
            let idx_bytes = std::fs::read(&idx_path)?;
            let msg_bytes = std::fs::read(&msg_path)?;
            let n_entries = (idx_bytes.len() / IDX_ENTRY_LEN as usize) as u32;
            store.total_counts.insert(*seg, n_entries);

            let mut slot = 0u64;
            let mut chunk = idx_bytes.as_slice();
            while chunk.len() >= IDX_ENTRY_LEN as usize {
                let mut entry = &chunk[..IDX_ENTRY_LEN as usize];
                let mut id_bytes = [0u8; 8];
                entry.read_exact(&mut id_bytes)?;
                let msg_id = u64::from_be_bytes(id_bytes);
                let mut off_bytes = [0u8; 8];
                entry.read_exact(&mut off_bytes)?;
                let offset = u64::from_be_bytes(off_bytes);
                let mut state_buf = [0u8; 1];
                entry.read_exact(&mut state_buf)?;
                let state = state_buf[0];

                if state != 2 {
                    // Re-read the message record from msg_bytes at `offset`.
                    let rec = read_record(&msg_bytes, offset)?;
                    recovered.push(RecoveredMessage {
                        msg_id,
                        properties: rec.0,
                        body: rec.1,
                    });
                    store.locations.insert(msg_id, (*seg, slot));
                } else {
                    *store.ack_counts.entry(*seg).or_insert(0) += 1;
                }
                slot += 1;
                chunk = &chunk[IDX_ENTRY_LEN as usize..];
            }
        }

        // Resume appending in a fresh segment past the highest segment number
        // present in EITHER a .msg or .idx file, so recovery + new appends
        // never collide with a partially-acked recovered segment or a torn
        // .msg whose .idx was never written.
        store.current_seg = max_seg_any.map(|m| m + 1).unwrap_or(0);
        store.seg_entries = 0;
        store.current_offset = 0;
        // Initialize mmap for the fresh current segment.
        store.ensure_msg_mmap()?;
        Ok((store, recovered))
    }
}

/// Parse one `[len][msg_id][props_len][props][body_len][body]` record starting
/// at `offset` in `msg_bytes`. Returns (properties, body).
fn read_record(msg_bytes: &[u8], offset: u64) -> std::io::Result<(BasicProperties, Vec<u8>)> {
    let mut i = offset as usize;
    // Bounds-check every fixed-width read so a corrupted/truncated .msg yields
    // an error (handled by recovery) rather than a panic.
    let need = |i: usize, n: usize| -> std::io::Result<()> {
        if i + n > msg_bytes.len() {
            Err(truncated())
        } else {
            Ok(())
        }
    };
    need(i, 4)?;
    let _len = u32::from_be_bytes(msg_bytes[i..i + 4].try_into().unwrap());
    i += 4;
    need(i, 8)?; // msg_id
    i += 8;
    need(i, 4)?;
    let props_len = u32::from_be_bytes(msg_bytes[i..i + 4].try_into().unwrap()) as usize;
    i += 4;
    need(i, props_len)?;
    let mut props_cursor = &msg_bytes[i..i + props_len];
    let properties = BasicProperties::decode(&mut props_cursor).map_err(|_| truncated())?;
    i += props_len;
    need(i, 4)?;
    let body_len = u32::from_be_bytes(msg_bytes[i..i + 4].try_into().unwrap()) as usize;
    i += 4;
    need(i, body_len)?;
    let body = msg_bytes[i..i + body_len].to_vec();
    Ok((properties, body))
}

fn truncated() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, "truncated store record")
}

impl BackingQueue for SegmentStore {
    fn append(
        &mut self,
        msg_id: MsgId,
        properties: &BasicProperties,
        body: &[u8],
    ) -> std::io::Result<()> {
        SegmentStore::append(self, msg_id, properties, body)
    }
    fn mark_delivered(&mut self, msg_id: MsgId) -> std::io::Result<()> {
        SegmentStore::mark_delivered(self, msg_id)
    }
    fn mark_acked(&mut self, msg_id: MsgId) -> std::io::Result<()> {
        SegmentStore::mark_acked(self, msg_id)
    }
    fn sync(&mut self) -> std::io::Result<()> {
        SegmentStore::sync(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props() -> BasicProperties {
        BasicProperties::default()
    }

    fn count_records(msg_path: &Path) -> usize {
        // Read the file and count records by parsing len-prefixed entries.
        // Stops at zero-length records (mmap pre-allocation padding).
        let mut buf = Vec::new();
        File::open(msg_path).unwrap().read_to_end(&mut buf).unwrap();
        let mut i = 0;
        let mut n = 0;
        while i + 4 <= buf.len() {
            let len = u32::from_be_bytes(buf[i..i + 4].try_into().unwrap()) as usize;
            if len == 0 && i + 4 >= buf.len() {
                break; // padding after last real record
            }
            if len == 0 {
                break; // zero-length = padding
            }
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

    fn read_state(s: &SegmentStore, seg: u32, slot: u64) -> u8 {
        let mut idx = File::open(s.idx_path(seg)).unwrap();
        idx.seek(SeekFrom::Start(slot * IDX_ENTRY_LEN + 16)).unwrap();
        let mut b = [0u8; 1];
        idx.read_exact(&mut b).unwrap();
        b[0]
    }

    #[test]
    fn mark_acked_updates_index_state() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = SegmentStore::create(tmp.path().to_path_buf()).unwrap();
        // Two messages so acking one does NOT fully-ack the segment (else GC
        // removes the file and the state byte is unobservable).
        s.append(7, &props(), b"hi").unwrap();
        s.append(8, &props(), b"yo").unwrap();
        s.mark_acked(7).unwrap();
        assert_eq!(read_state(&s, 0, 0), 2);
        assert_eq!(read_state(&s, 0, 1), 0); // the other stays available
    }

    #[test]
    fn whole_segment_gced_when_all_acked() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = SegmentStore::create(tmp.path().to_path_buf()).unwrap();
        for i in 0..SEGMENT_MAX_ENTRIES as u64 {
            s.append(i, &props(), b"x").unwrap();
        }
        for i in 0..SEGMENT_MAX_ENTRIES as u64 {
            s.mark_acked(i).unwrap();
        }
        assert!(!s.msg_path(0).exists());
        assert!(!s.idx_path(0).exists());
        assert_eq!(s.located_count(), 0);
    }

    #[test]
    fn partial_segment_not_gced() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = SegmentStore::create(tmp.path().to_path_buf()).unwrap();
        s.append(0, &props(), b"a").unwrap();
        s.append(1, &props(), b"b").unwrap();
        s.mark_acked(0).unwrap();
        assert!(s.msg_path(0).exists());
        assert!(s.idx_path(0).exists());
    }

    #[test]
    fn mark_delivered_sets_state_1() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = SegmentStore::create(tmp.path().to_path_buf()).unwrap();
        s.append(1, &props(), b"a").unwrap();
        s.mark_delivered(1).unwrap();
        assert_eq!(read_state(&s, 0, 0), 1);
    }

    #[test]
    fn recover_skips_acked_messages() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        {
            let mut s = SegmentStore::create(dir.clone()).unwrap();
            s.append(0, &props(), b"a").unwrap();
            s.append(1, &props(), b"b").unwrap();
            s.append(2, &props(), b"c").unwrap();
            // Ack the middle one (won't full-GC since others remain).
            s.mark_acked(1).unwrap();
        }
        let (mut _s, recovered) = SegmentStore::open(dir).unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].body, b"a");
        assert_eq!(recovered[1].body, b"c");
        assert!(recovered.iter().all(|m| m.msg_id != 1));
    }

    #[test]
    fn recover_redelivers_delivered_state() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        {
            let mut s = SegmentStore::create(dir.clone()).unwrap();
            s.append(0, &props(), b"a").unwrap();
            s.append(1, &props(), b"b").unwrap();
            s.mark_delivered(0).unwrap();
        }
        let (_, recovered) = SegmentStore::open(dir).unwrap();
        assert_eq!(recovered.len(), 2); // state=1 (delivered) is recovered
    }

    #[test]
    fn recover_handles_gced_segment() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        {
            let mut s = SegmentStore::create(dir.clone()).unwrap();
            for i in 0..SEGMENT_MAX_ENTRIES as u64 {
                s.append(i, &props(), b"x").unwrap();
            }
            for i in 0..SEGMENT_MAX_ENTRIES as u64 {
                s.mark_acked(i).unwrap();
            }
            // seg_0 fully acked + GC'd. Append one more into a fresh segment.
            s.append(SEGMENT_MAX_ENTRIES as u64, &props(), b"survivor").unwrap();
        }
        let (_, recovered) = SegmentStore::open(dir).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].body, b"survivor");
    }

    #[test]
    fn recover_empty_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        let (mut s, recovered) = SegmentStore::open(dir.clone()).unwrap();
        assert!(recovered.is_empty());
        // Store is usable for new appends (creates seg_0).
        s.append(0, &props(), b"first").unwrap();
        assert!(s.msg_path(0).exists());
    }

    #[test]
    fn recover_preserves_properties() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        let p = BasicProperties {
            delivery_mode: Some(2),
            content_type: Some("text/plain".into()),
            ..Default::default()
        };
        {
            let mut s = SegmentStore::create(dir.clone()).unwrap();
            s.append(0, &p, b"data").unwrap();
        }
        let (_, recovered) = SegmentStore::open(dir).unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].properties, p);
    }
}
