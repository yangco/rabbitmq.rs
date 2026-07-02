//! Stream queue core types.
//! 对位: osiris `#writer{}` / `#entry{}` records + rabbit_stream commands.

use bytes::Bytes;
use std::collections::HashMap;

pub type Offset = u64;

/// One append-only log record. `offset` is its absolute position in the stream
/// (1-based; the first record is `first_offset`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StreamRecord {
    pub offset: Offset,
    /// Publisher identity (the `publisher` id from `DECLARE_PUBLISHER`).
    pub publisher: u64,
    /// Per-publisher monotonic id (`publishing_id`); dedup key together with
    /// `publisher`. 对位 rabbit_stream `publishing_id`.
    pub publishing_id: u64,
    pub body: Bytes,
    /// AMQP-encoded `BasicProperties` bytes (opaque to the SM; the host
    /// encodes/decodes).
    pub properties: Bytes,
    /// Named filter values for SQL/Bloom property filtering. The publisher
    /// attaches these at PUBLISH time (e.g., `{"region": "emea"}`); subscribers
    /// filter by expression like `region = 'emea'`.
    pub filter_values: HashMap<String, String>,
    /// Append time (ms since epoch); drives `max-age` retention.
    pub timestamp_ms: u64,
}

/// Persisted stream configuration (replicated via `UpdateConfig`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
pub struct StreamConfig {
    /// `x-max-length-bytes`: trim head records (advance `first_offset`) once
    /// the retained body bytes exceed this.
    pub max_length_bytes: Option<u64>,
    /// `x-max-age` (ms): trim head records older than this (Expire tick).
    pub max_age_ms: Option<u64>,
    /// Dead-letter stream: when set, retention-trimmed records are routed here
    /// instead of being discarded.
    pub dlx_stream: Option<String>,
}

/// Raft command payload. 对位 osiris writer commands.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum StreamCommand {
    /// Append one message. Dedup by `(publisher, publishing_id)` (idempotent
    /// re-publish after a leader redirect returns the original offset).
    Append {
        publisher: u64,
        publishing_id: u64,
        body: Bytes,
        properties: Bytes,
        /// Named filter values for property-based stream filtering.
        filter_values: HashMap<String, String>,
    },
    /// Server-side offset tracking (rabbit_stream `STORE_OFFSET`).
    StoreOffset { name: String, stream: String, offset: Offset },
    /// Server-side offset read (rabbit_stream `QUERY_OFFSET`). Goes through
    /// raft apply so the read is linearizable.
    QueryOffset { name: String, stream: String },
    /// Retention tick: trim head records older than `max-age`.
    Expire,
    /// Drain retention-trimmed records (for dead-letter routing). Returns the
    /// trimmed records; the host publishes them to the configured DL stream.
    DrainTrimmed,
    /// Seed / update the persisted config (first boot only via the host).
    UpdateConfig { config: StreamConfig },
}

/// Result of applying a stream command.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum ApplyOutcome {
    /// `Append` accepted; the record's offset.
    Appended { offset: Offset },
    /// `Append` was a duplicate `(publisher, publishing_id)`; the original offset.
    Duplicate { offset: Offset },
    /// `StoreOffset` recorded.
    OffsetStored,
    /// `QueryOffset` result (0 when no stored offset).
    Offset { offset: Offset },
    /// Generic ok (Expire / UpdateConfig).
    Ok,
    /// `DrainTrimmed`: records trimmed by retention that the host must route
    /// to the dead-letter stream (empty when nothing was trimmed).
    Trimmed(Vec<StreamRecord>),
    /// Read-only stats (host / management).
    Stats { len: usize, first_offset: Offset, next_offset: Offset },
}
