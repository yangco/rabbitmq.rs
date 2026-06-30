//! Quorum queue core types.
//! 对位: deps/rabbit/src/rabbit_fifo.hrl (msg + command records).

pub type MsgId = u64;
pub type ConsumerId = u64;
pub type EnqueuerId = u64;
pub type Priority = u8;

/// A message stored in the quorum queue state machine.
///
/// `properties` holds the AMQP-encoded `BasicProperties` bytes (not the typed
/// struct) so Msg is serde-serializable for the Raft log without coupling to
/// amqp-codec's codegen output. The broker actor encodes on enqueue and
/// decodes on delivery (Phase 4).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Msg {
    pub id: MsgId,
    pub priority: Priority,
    pub body: bytes::Bytes,
    pub properties: bytes::Bytes,
    /// Absolute expiry timestamp in ms since epoch; None = no expiry.
    pub expiry_ts: Option<u64>,
    /// Increments only on consumer-side failure (Return), not on leader-change
    /// redelivery. Drives the AMQP `redelivered` flag (`> 0`).
    pub delivery_count: u64,
}

/// Max supported priority (bitmap fits in one u64). 对位: rabbit_fifo_pq ?MAX_PRIORITY.
pub const MAX_PRIORITY: u8 = 31; // buckets indexed 0..=31

pub const DEFAULT_PRIORITY: u8 = 4; // 对位: rabbit_fifo ?DEFAULT_PRIORITY
pub const DEFAULT_DELIVERY_LIMIT: u32 = 20; // 对位: rabbit_quorum_queue ?DEFAULT_DELIVERY_LIMIT
