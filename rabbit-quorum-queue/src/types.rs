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
    /// Timestamp (ms epoch) when this msg was last checked out (Deliver).
    /// 0 = never delivered. Used by consumer_timeout_ms.
    pub checked_out_at: u64,
    /// AMQP exchange the message was published to. Needed by the broker actor
    /// (Phase 4) to build the `Basic.Deliver` frame on checkout. Empty for
    /// the default exchange (published with routing key "").
    pub exchange: String,
    /// AMQP routing key the message was published with. Goes into the
    /// `Basic.Deliver` frame's routing-key field verbatim.
    pub routing_key: String,
}

/// Max supported priority (bitmap fits in one u64). 对位: rabbit_fifo_pq ?MAX_PRIORITY.
pub const MAX_PRIORITY: u8 = 31; // buckets indexed 0..=31

pub const DEFAULT_PRIORITY: u8 = 4; // 对位: rabbit_fifo ?DEFAULT_PRIORITY
pub const DEFAULT_DELIVERY_LIMIT: u32 = 20; // 对位: rabbit_quorum_queue ?DEFAULT_DELIVERY_LIMIT

/// Persisted queue configuration (replicated via UpdateConfig).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
pub struct QueueConfig {
    pub max_priority: Option<u8>,
    pub message_ttl: Option<u64>,       // ms; x-message-ttl
    pub delivery_limit: Option<u32>,    // default 20 if None when max_priority set
    pub dlx_exchange: Option<String>,
    pub dlx_routing_key: Option<String>,
    /// Initial backoff (ms) before a returned message becomes available for
    /// redelivery. Doubles on each retry (exponential). None/0 = immediate
    /// requeue (current behavior). Capped at 2^10 × initial.
    pub delivery_backoff_ms: Option<u64>,
    /// Consumer timeout (ms): messages checked out longer than this are
    /// requeued/dead-lettered. None = no timeout.
    /// 对位: x-consumer-timeout.
    pub consumer_timeout_ms: Option<u64>,
}

/// Raft command payload. 对位: rabbit_fifo #command{} records.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum QuorumCommand {
    Enqueue { enqueuer: EnqueuerId, seq: u64, msg: Msg },
    Checkout { consumer: ConsumerId, credit: u16 },
    /// Deliver one message to `consumer` in priority order. This is a real
    /// raft-replicated mutation (not a read): it pops from the buckets and
    /// inserts into `checked_out`, so the checkout state is consistent across
    /// leader failover. The apply outcome carries the full message content so
    /// the host broker actor can write the `Basic.Deliver` frame without a
    /// second read. 对位: rabbit_fifo checkout/deliver.
    Deliver { consumer: ConsumerId },
    Settle { consumer: ConsumerId, msg_ids: Vec<MsgId> },     // ack
    Return { consumer: ConsumerId, msg_ids: Vec<MsgId> },     // nack requeue=true
    Discard { consumer: ConsumerId, msg_ids: Vec<MsgId> },    // nack requeue=false
    Credit { consumer: ConsumerId, credit: u16 },
    Purge,
    UpdateConfig { config: QueueConfig },
    /// Read-only: returns priority_lengths snapshot (applied as a no-op command
    /// so the read goes through raft linearizable read / apply path).
    QueryStats,
    /// Drain TTL-expired messages (via `expire_now`) AND the SM's accumulated
    /// `dead_letter` vec (from Return delivery_limit / Discard / expiry) into a
    /// single `ApplyOutcome::DeadLetters`. The host routes each entry to the
    /// DLX. Idempotent across ticks: a second call with an empty vec returns
    /// `DeadLetters(vec![])`. This is a replicated command so expiry is durable
    /// across leader failover.
    ExpireAndDrain,
    /// Leader-change failover: return every checked-out message to its priority
    /// bucket tail WITHOUT incrementing `delivery_count` (对位: rabbit_fifo
    /// `return_all` DeliveryFailed=false path). Submitted by the host actor on
    /// leader-gain so the new leader can re-deliver the old leader's outstanding
    /// messages. Replicated so followers stay consistent.
    Failover,
    /// basic.get: pull one message (priority head) outside the consumer credit
    /// flow. When `no_ack` is false the SM tracks the message under the reserved
    /// `CONSUMER_ID_GET` so a later `Settle`/`Return`/`Discard` can settle it.
    CheckoutOne { no_ack: bool },
}

/// A dead-lettered message ready for DLX routing by the host actor. The
/// `properties` field carries the raw AMQP-encoded `BasicProperties` bytes
/// (same encoding the host uses for live delivery); the host decodes them
/// before re-publishing so it can mutate headers (e.g. add `x-death`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeadLetterEntry {
    pub exchange: String,
    pub routing_key: String,
    pub body: bytes::Bytes,
    pub properties: bytes::Bytes,
    pub reason: String,
}

/// Result of applying a command (what the SM hands back to the raft layer).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum ApplyOutcome {
    Ok,
    Enqueued { msg_id: MsgId },
    Duplicate,
    OutOfSequence,
    /// Outcome of `QuorumCommand::Deliver`. Carries the full message content
    /// (consumer + identity + AMQP routing fields + body + properties bytes)
    /// so the host broker actor can emit the `Basic.Deliver` frame directly
    /// from the apply response, with no second lookup into the SM.
    Delivered {
        consumer: ConsumerId,
        msg_id: MsgId,
        priority: Priority,
        redelivered: bool,
        exchange: String,
        routing_key: String,
        body: bytes::Bytes,
        properties: bytes::Bytes,
    },
    Stats { priority_lengths: Vec<(u8, usize)>, len: usize },
    DeadLettered { msg_id: MsgId, reason: String },
    /// Outcome of `QuorumCommand::ExpireAndDrain`: the dead-lettered messages
    /// the host must route to the DLX (empty when nothing expired/was discarded
    /// since the last tick — makes the drain idempotent).
    DeadLetters(Vec<DeadLetterEntry>),
    /// Outcome of `QuorumCommand::CheckoutOne` (basic.get): the pulled message
    /// + how many remain in the queue. `Ok` means the queue was empty.
    GotOne {
        msg_id: MsgId,
        exchange: String,
        routing_key: String,
        body: bytes::Bytes,
        properties: bytes::Bytes,
        redelivered: bool,
        remaining: u32,
    },
}
