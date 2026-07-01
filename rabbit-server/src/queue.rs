//! Shared queue message-protocol types.
//!
//! Classic queues have been removed — quorum is the only queue type. The
//! `QuorumQueue` actor (`crate::quorum::actor`) implements `Actor<QueueMessage>`
//! and reuses these AMQP-level types alongside the channel, broker, and
//! management API. 对位: deps/rabbit/src/rabbit_amqqueue_process.erl (the
//! message/callback records shared across queue implementations).

use amqp_codec::ContentMessage;
use ractor::ActorRef;

use crate::channel::ChannelMessage;

/// Server-internal message id (independent of the per-channel delivery_tag).
pub type MsgId = u64;

/// A message pulled via basic.get, returned to the requesting channel.
#[derive(Debug, Clone)]
pub struct GotMessage {
    pub msg_id: MsgId,
    pub no_ack: bool,
    pub exchange: String,
    pub routing_key: String,
    pub message: ContentMessage,
    pub message_count: u32,
}

/// Reply to a basic.get. `queue` lets the channel record unacked[delivery_tag]
/// = (queue, msg_id) for ack routing.
#[derive(Debug, Clone)]
pub struct GetResponse {
    pub result: Option<GotMessage>,
    pub queue: ActorRef<QueueMessage>,
}

/// A registered consumer.
#[derive(Debug, Clone)]
pub struct Consumer {
    /// Channel to deliver to.
    pub channel: ActorRef<ChannelMessage>,
    pub consumer_tag: String,
    pub no_ack: bool,
    /// Per-consumer prefetch limit (0 = unlimited). 对位 basic.qos global=false.
    pub prefetch: u16,
}

/// Messages handled by the queue actor.
#[allow(clippy::large_enum_variant)] // actor messages flow through a channel (heap-allocated anyway)
pub enum QueueMessage {
    /// Enqueue a message (routed from a publish). `confirm` carries the
    /// publisher-confirm handle (channel + publish seq) when confirms are on.
    Publish {
        exchange: String,
        routing_key: String,
        message: ContentMessage,
        confirm: Option<(ActorRef<ChannelMessage>, u64)>,
    },
    /// Register a consumer; backlog is flushed to it.
    AddConsumer(Consumer),
    /// Remove a consumer by tag.
    CancelConsumer(String),
    /// Pull one message (basic.get). `no_ack` matches the client's basic.get.
    Get {
        reply: ActorRef<ChannelMessage>,
        no_ack: bool,
    },
    /// Acknowledge (free) an unacked message by msg_id.
    Ack(MsgId),
    /// Negatively acknowledge an unacked message (basic.nack/reject).
    /// `requeue=true` returns it to its priority bucket tail; false discards.
    Nack { msg_id: MsgId, requeue: bool },
    /// Delete the queue (basic.queue.delete). Reply with the message count.
    Delete { reply: Option<ActorRef<ChannelMessage>> },
    /// Purge the backlog (basic.queue.purge). Reply with the purged count.
    Purge { reply: Option<ActorRef<ChannelMessage>> },
    /// Periodic housekeeping tick (TTL expiry + dead-letter drain + delivery pump).
    Sync,
    /// Backing-queue stats query (management API). Reply with the current
    /// depth + per-priority counts.
    StatsQuery { reply: tokio::sync::oneshot::Sender<QueueStats> },
}

/// Reply to `QueueMessage::StatsQuery`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct QueueStats {
    /// Total messages in the queue (backing depth).
    #[serde(rename = "messages")]
    pub len: usize,
    /// `(priority, count)` for each non-empty priority bucket, highest first.
    pub priority_lengths: Vec<(u8, usize)>,
}
