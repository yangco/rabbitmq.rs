//! Per-queue actor: message backlog, consumers, and unacked tracking.
//!
//! 对位: deps/rabbit/src/rabbit_amqqueue_process.erl. One actor per AMQP queue.
//! P2 scope: in-memory backlog, round-robin consumer push, basic.get pull,
//! manual + automatic ack. No prefetch/flow control (P5), no persistence (P4).

use std::collections::{HashMap, VecDeque};

use amqp_codec::generated::AmqpMethod;
use amqp_codec::ContentMessage;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tracing::debug;

use crate::channel::ChannelMessage;
use crate::queue_policy::QueuePolicy;

/// Server-internal message id (independent of the per-channel delivery_tag).
pub type MsgId = u64;

/// A message held in the queue, with routing context + internal id.
#[derive(Debug, Clone)]
pub struct QueuedMessage {
    pub msg_id: MsgId,
    pub exchange: String,
    pub routing_key: String,
    pub message: ContentMessage,
    /// Epoch-millisecond enqueue time (for TTL expiry checks).
    pub enqueued_at: u64,
}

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
    /// `requeue=true` puts it back at the front of the backlog; false drops it.
    Nack { msg_id: MsgId, requeue: bool },
    /// Delete the queue (basic.queue.delete). Reply with the message count.
    Delete { reply: Option<ActorRef<ChannelMessage>> },
    /// Purge the backlog (basic.queue.purge). Reply with the purged count.
    Purge { reply: Option<ActorRef<ChannelMessage>> },
    /// Periodic batch-fsync of dirty segment files + WAL (P9).
    Sync,
    /// Backing-queue stats query (management API). Reply with the current
    /// depth + per-priority counts. Classic queues return an empty
    /// `priority_lengths` (no per-priority tracking); quorum queues return
    /// the SM's real counts.
    StatsQuery { reply: tokio::sync::oneshot::Sender<QueueStats> },
}

/// Reply to `QueueMessage::StatsQuery`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct QueueStats {
    /// Total messages in the queue (backing depth).
    #[serde(rename = "messages")]
    pub len: usize,
    /// `(priority, count)` for each non-empty priority bucket, highest first.
    /// Empty for classic queues (which don't track per-priority counts).
    pub priority_lengths: Vec<(u8, usize)>,
}

pub struct QueueState {
    pub messages: VecDeque<QueuedMessage>,
    pub consumers: Vec<Consumer>,
    /// Round-robin cursor into `consumers`.
    pub next_consumer: usize,
    /// msg_id -> (owning consumer tag, unacked message). `None` tag = basic.get.
    pub unacked: HashMap<MsgId, (Option<String>, QueuedMessage)>,
    /// consumer_tag -> outstanding unacked deliveries (for per-consumer prefetch).
    pub consumer_unacked: HashMap<String, u32>,
    pub next_msg_id: MsgId,
    /// This queue's own actor ref (for embedding in delivery / get replies).
    pub myself: ActorRef<QueueMessage>,
    /// Durable backing store; None for non-durable/transient queues.
    pub backing: Option<Box<dyn rabbit_queue_classic::BackingQueue>>,
    /// For auto_delete self-removal:
    name: String,
    broker: crate::broker::SharedBroker,
    auto_delete: bool,
    /// Has the queue ever had a consumer (auto_delete only removes after one).
    had_consumer: bool,
    /// Queue policy (TTL / DLX / priority / max-length / etc).
    policy: QueuePolicy,
}

/// Startup arguments for a queue actor.
pub struct QueueArgs {
    /// Durable backing store if the queue is durable.
    pub backing: Option<Box<dyn rabbit_queue_classic::BackingQueue>>,
    /// Messages recovered from disk on startup (re-enqueued before serving).
    pub recovered: Vec<rabbit_queue_classic::RecoveredMessage>,
    /// Queue name + broker (for auto_delete self-removal).
    pub name: String,
    pub broker: crate::broker::SharedBroker,
    pub auto_delete: bool,
    /// Parsed queue policy (TTL / DLX / priority / max-length / etc).
    pub policy: QueuePolicy,
}

/// Queue actor. 对位: rabbit_amqqueue_process.
pub struct Queue;

impl Queue {
    fn alloc_msg_id(state: &mut QueueState) -> MsgId {
        state.next_msg_id += 1;
        state.next_msg_id
    }

    /// Can this consumer accept another manual-ack delivery (prefetch gate)?
    /// auto-ack consumers (no_ack) are always eligible; prefetch=0 = unlimited.
    fn consumer_eligible(state: &QueueState, c: &Consumer) -> bool {
        if c.no_ack || c.prefetch == 0 {
            return true;
        }
        let outstanding = state.consumer_unacked.get(&c.consumer_tag).copied().unwrap_or(0);
        (outstanding as u16) < c.prefetch
    }

    /// Deliver `qm` to consumer `idx`; track unacked if manual-ack.
    fn deliver_to(state: &mut QueueState, idx: usize, qm: QueuedMessage) {
        let consumer = state.consumers[idx].clone();
        let msg_id = qm.msg_id;
        let no_ack = consumer.no_ack;
        let ctag = consumer.consumer_tag.clone();
        let deliver = ChannelMessage::Deliver {
            consumer_tag: ctag.clone(),
            msg_id,
            no_ack,
            queue: state.myself.clone(),
            exchange: qm.exchange.clone(),
            routing_key: qm.routing_key.clone(),
            message: qm.message.clone(),
            // Classic queues don't track prior delivery attempts — always false
            // (parity with prior hardcoded behavior). Quorum queues set this
            // from the SM's `delivery_count > 0`.
            redelivered: false,
        };
        if !no_ack {
            // Persist delivered state for the durable backing (crash re-deliver).
            if let Some(b) = state.backing.as_mut() {
                let _ = b.mark_delivered(msg_id);
            }
            *state.consumer_unacked.entry(ctag.clone()).or_insert(0) += 1;
            state.unacked.insert(msg_id, (Some(ctag), qm));
        }
        let _ = consumer.channel.send_message(deliver);
    }

    /// Deliver the backlog to eligible consumers, round-robin. 对位: the
    /// queue's pump respecting per-consumer prefetch credit. Expires TTL-elapsed
    /// messages at the front before delivering.
    fn pump(state: &mut QueueState) {
        expire_ttl(state);
        // No eligible consumer at all → leave the backlog.
        while !state.messages.is_empty() && state.consumers.iter().any(|c| Self::consumer_eligible(state, c)) {
            // Find the next eligible consumer starting from the round-robin cursor.
            let n = state.consumers.len();
            let mut picked: Option<usize> = None;
            for off in 0..n {
                let idx = (state.next_consumer + off) % n;
                if Self::consumer_eligible(state, &state.consumers[idx]) {
                    picked = Some(idx);
                    state.next_consumer = idx + 1;
                    break;
                }
            }
            let Some(idx) = picked else { break };
            let qm = state.messages.pop_front().expect("non-empty checked above");
            Self::deliver_to(state, idx, qm);
        }
    }
}

impl Actor for Queue {
    type Msg = QueueMessage;
    type State = QueueState;
    type Arguments = QueueArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: QueueArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        // next_msg_id must continue past any recovered id (recovered ids are
        // preserved on disk under their original msg_id).
        let max_id = args.recovered.iter().map(|m| m.msg_id).max().unwrap_or(0);
        let mut messages: VecDeque<QueuedMessage> = VecDeque::with_capacity(args.recovered.len());
        for m in args.recovered {
            messages.push_back(QueuedMessage {
                msg_id: m.msg_id,
                exchange: String::new(),
                routing_key: String::new(),
                message: amqp_codec::ContentMessage {
                    properties: m.properties,
                    body: bytes::Bytes::from(m.body),
                },
                enqueued_at: now_ms(),
            });
        }
        let timer_ref = myself.clone();
        let state = QueueState {
            messages,
            consumers: Vec::new(),
            next_consumer: 0,
            unacked: HashMap::new(),
            consumer_unacked: HashMap::new(),
            next_msg_id: max_id,
            myself,
            backing: args.backing,
            name: args.name,
            broker: args.broker,
            auto_delete: args.auto_delete,
            had_consumer: false,
            policy: args.policy,
        };

        // P9: spawn a periodic batch-fsync timer (every 200ms) for durable
        // queues. 对位 RabbitMQ msg_store persister.
        if state.backing.is_some() {
            let sync_ref = timer_ref;
            let sync_ms: u64 = std::env::var("RABBITMQ_RS_SYNC_INTERVAL_MS")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(200);
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(std::time::Duration::from_millis(sync_ms));
                ticker.tick().await; // skip immediate first tick
                loop {
                    ticker.tick().await;
                    if sync_ref.send_message(QueueMessage::Sync).is_err() {
                        break; // queue actor stopped
                    }
                }
            });
        }

        Ok(state)
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            QueueMessage::Publish {
                exchange,
                routing_key,
                message,
                confirm,
            } => {
                let msg_id = Self::alloc_msg_id(state);
                // Persist if persistent (delivery_mode==2) and durable-backed.
                let persistent = message.properties.delivery_mode == Some(2);
                if persistent {
                    if let Some(b) = state.backing.as_mut() {
                        let _ = b.append(msg_id, &message.properties, &message.body);
                    }
                }
                // Publisher confirm: reply after the message is durably stored
                // (or accepted, for transient/non-durable). 对位 send_or_record_confirm.
                if let Some((chan, seq)) = confirm {
                    let _ = chan.send_message(ChannelMessage::Confirmed(seq));
                }
                let priority = message.properties.priority.unwrap_or(0);
                let qm = QueuedMessage {
                    msg_id,
                    exchange,
                    routing_key,
                    message,
                    enqueued_at: now_ms(),
                };
                // Insert by priority (higher first) if the queue supports priority.
                if state.policy.max_priority.is_some() {
                    insert_by_priority(state, qm, priority);
                } else {
                    state.messages.push_back(qm);
                }
                // Enforce max-length: drop-head (or dead-letter) oldest if over.
                enforce_max_length(state);
                // Expire any TTL-elapsed messages at the front.
                expire_ttl(state);
                if !state.consumers.is_empty() {
                    Self::pump(state);
                }
            }
            QueueMessage::AddConsumer(consumer) => {
                debug!(consumer_tag = %consumer.consumer_tag, "consumer added");
                state.had_consumer = true;
                state.consumers.push(consumer);
                Self::pump(state);
            }
            QueueMessage::CancelConsumer(tag) => {
                state.consumers.retain(|c| c.consumer_tag != tag);
                state.consumer_unacked.remove(&tag);
                if state.next_consumer > state.consumers.len() {
                    state.next_consumer = 0;
                }
                // A cancelled consumer may free the round-robin for others, or
                // a prefetch-saturated consumer may have been blocking delivery.
                Self::pump(state);
                // auto_delete: remove the queue once its last consumer leaves
                // (only after it has had at least one consumer). 对位:
                // rabbit_amqqueue auto_delete semantics.
                if state.auto_delete && state.had_consumer && state.consumers.is_empty() {
                    let name = state.name.clone();
                    let broker = state.broker.clone();
                    let myself2 = myself.clone();
                    if let Ok(mut b) = broker.write() {
                        let _ = b.delete_queue(&name);
                    }
                    myself2.stop(None);
                }
            }
            QueueMessage::Get { reply, no_ack } => {
                // Expire any TTL-elapsed messages before pulling.
                expire_ttl(state);
                let result = state.messages.pop_front().map(|qm| {
                    let remaining = state.messages.len() as u32;
                    let got = GotMessage {
                        msg_id: qm.msg_id,
                        no_ack,
                        exchange: qm.exchange.clone(),
                        routing_key: qm.routing_key.clone(),
                        message: qm.message.clone(),
                        message_count: remaining,
                    };
                    if !no_ack {
                        state.unacked.insert(qm.msg_id, (None, qm));
                    }
                    got
                });
                let _ = reply.send_message(ChannelMessage::GetResponse(GetResponse {
                    result,
                    queue: state.myself.clone(),
                }));
            }
            QueueMessage::Ack(msg_id) => {
                if let Some(b) = state.backing.as_mut() {
                    let _ = b.mark_acked(msg_id);
                }
                // Release the consumer's prefetch credit (if it was a push delivery).
                if let Some((Some(tag), _)) = state.unacked.remove(&msg_id) {
                    if let Some(v) = state.consumer_unacked.get_mut(&tag) {
                        *v = v.saturating_sub(1);
                    }
                }
                // A freed credit may let a pending backlog message through.
                Self::pump(state);
            }
            QueueMessage::Nack { msg_id, requeue } => {
                // Remove from unacked + release prefetch credit.
                if let Some((tag, mut qm)) = state.unacked.remove(&msg_id) {
                    if let Some(tag) = tag {
                        if let Some(v) = state.consumer_unacked.get_mut(&tag) {
                            *v = v.saturating_sub(1);
                        }
                    }
                    if requeue {
                        // Put it back at the front of the backlog for re-delivery.
                        qm.enqueued_at = now_ms(); // reset TTL clock
                        state.messages.push_front(qm);
                    } else {
                        // Dead-letter (route to DLX if configured) or drop.
                        dead_letter(state, qm, "rejected");
                    }
                }
                Self::pump(state);
            }
            QueueMessage::Delete { reply } => {
                let count = state.messages.len() as u32;
                if let Some(chan) = reply {
                    let _ = chan.send_message(ChannelMessage::QueueOpResult {
                        method: AmqpMethod::QueueDeleteOk(
                            amqp_codec::generated::QueueDeleteOkArgs { message_count: count },
                        ),
                    });
                }
                let name = state.name.clone();
                let broker = state.broker.clone();
                let myself2 = myself.clone();
                if let Ok(mut b) = broker.write() {
                    let _ = b.delete_queue(&name);
                }
                myself2.stop(None);
            }
            QueueMessage::Purge { reply } => {
                let count = state.messages.len() as u32;
                state.messages.clear();
                if let Some(chan) = reply {
                    let _ = chan.send_message(ChannelMessage::QueueOpResult {
                        method: AmqpMethod::QueuePurgeOk(
                            amqp_codec::generated::QueuePurgeOkArgs { message_count: count },
                        ),
                    });
                }
            }
            QueueMessage::Sync => {
                // P9: batch-fsync dirty segment files + WAL.
                if let Some(b) = state.backing.as_mut() {
                    let _ = b.sync();
                }
                let _ = state.broker.read().unwrap().sync_wal();
            }
            QueueMessage::StatsQuery { reply } => {
                // Classic queues track no per-priority counts.
                let stats = QueueStats {
                    len: state.messages.len(),
                    priority_lengths: Vec::new(),
                };
                let _ = reply.send(stats);
            }
        }
        Ok(())
    }
}

/// Current time in epoch milliseconds (for TTL). Uses SystemTime since
/// Instant has no epoch reference.
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Insert into the backlog by priority (higher priority first).
fn insert_by_priority(state: &mut QueueState, qm: QueuedMessage, priority: u8) {
    let pos = state
        .messages
        .iter()
        .position(|existing| {
            let ep = existing.message.properties.priority.unwrap_or(0);
            ep < priority
        })
        .unwrap_or(state.messages.len());
    state.messages.insert(pos, qm);
}

/// Drop (or dead-letter) the head message if the queue exceeds max-length.
fn enforce_max_length(state: &mut QueueState) {
    if let Some(max) = state.policy.max_length {
        while (state.messages.len() as u64) > max {
            if let Some(old) = state.messages.pop_front() {
                dead_letter(state, old, "maxlen");
            }
        }
    }
}

/// Expire messages whose per-queue or per-message TTL has elapsed. Scans from
/// the front (oldest first). Dead-letters or drops expired messages.
fn expire_ttl(state: &mut QueueState) {
    let now = now_ms();
    let queue_ttl = state.policy.message_ttl;
    loop {
        let front = state.messages.front();
        let expired = front.is_some_and(|qm| {
            // Per-message TTL (expiration shortstr, ms) overrides per-queue.
            let msg_ttl = qm
                .message
                .properties
                .expiration
                .as_ref()
                .and_then(|s| s.parse::<u64>().ok());
            let ttl = msg_ttl.or(queue_ttl);
            ttl.is_some_and(|t| now.saturating_sub(qm.enqueued_at) >= t)
        });
        if !expired {
            break;
        }
        let qm = state.messages.pop_front().expect("front checked above");
        dead_letter(state, qm, "expired");
    }
}

/// Route a dead-lettered message to the DLX (if configured) or drop it.
/// 对位 rabbit_dead_letter. Adds `x-death` table to the message headers.
fn dead_letter(state: &mut QueueState, qm: QueuedMessage, reason: &str) {
    let Some(dlx) = state.policy.dlx_exchange.clone() else {
        // No DLX → just drop (and free disk if durable).
        if let Some(b) = state.backing.as_mut() {
            let _ = b.mark_acked(qm.msg_id);
        }
        return;
    };
    let routing_key = state
        .policy
        .dlx_routing_key
        .clone()
        .unwrap_or_else(|| qm.routing_key.clone());
    // Build x-death headers.
    let mut headers = qm.message.properties.headers.clone().unwrap_or_default();
    let mut x_death = amqp_codec::domain::FieldTable::new();
    x_death.push("queue", amqp_codec::domain::FieldValue::LongString(state.name.as_bytes().to_vec()));
    x_death.push("reason", amqp_codec::domain::FieldValue::LongString(reason.as_bytes().to_vec()));
    x_death.push("exchange", amqp_codec::domain::FieldValue::LongString(qm.exchange.as_bytes().to_vec()));
    x_death.push("routing-keys", amqp_codec::domain::FieldValue::LongString(qm.routing_key.as_bytes().to_vec()));
    x_death.push("time", amqp_codec::domain::FieldValue::Timestamp(now_ms()));
    headers.push("x-death", amqp_codec::domain::FieldValue::Table(x_death));

    let mut msg = qm.message.clone();
    msg.properties.headers = Some(headers);
    // Route to the DLX via the broker.
    let targets = {
        let broker = state.broker.read().unwrap();
        broker.route_actors_with_headers(&dlx, &routing_key, msg.properties.headers.as_ref().unwrap_or(&Default::default()))
    };
    for q in targets {
        let _ = q.send_message(QueueMessage::Publish {
            exchange: dlx.clone(),
            routing_key: routing_key.clone(),
            message: msg.clone(),
            confirm: None,
        });
    }
    // Free the dead-lettered message's disk slot.
    if let Some(b) = state.backing.as_mut() {
        let _ = b.mark_acked(qm.msg_id);
    }
}


