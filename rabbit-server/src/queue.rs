//! Per-queue actor: message backlog, consumers, and unacked tracking.
//!
//! 对位: deps/rabbit/src/rabbit_amqqueue_process.erl. One actor per AMQP queue.
//! P2 scope: in-memory backlog, round-robin consumer push, basic.get pull,
//! manual + automatic ack. No prefetch/flow control (P5), no persistence (P4).

use std::collections::{HashMap, VecDeque};

use amqp_codec::ContentMessage;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tracing::debug;

use crate::channel::ChannelMessage;

/// Server-internal message id (independent of the per-channel delivery_tag).
pub type MsgId = u64;

/// A message held in the queue, with routing context + internal id.
#[derive(Debug, Clone)]
pub struct QueuedMessage {
    pub msg_id: MsgId,
    pub exchange: String,
    pub routing_key: String,
    pub message: ContentMessage,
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
}

/// Messages handled by the queue actor.
pub enum QueueMessage {
    /// Enqueue a message (routed from a publish).
    Publish {
        exchange: String,
        routing_key: String,
        message: ContentMessage,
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
}

pub struct QueueState {
    pub messages: VecDeque<QueuedMessage>,
    pub consumers: Vec<Consumer>,
    /// Round-robin cursor into `consumers`.
    pub next_consumer: usize,
    /// msg_id -> unacked message (manual-ack deliveries awaiting basic.ack).
    pub unacked: HashMap<MsgId, QueuedMessage>,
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
}

/// Queue actor. 对位: rabbit_amqqueue_process.
pub struct Queue;

impl Queue {
    fn alloc_msg_id(state: &mut QueueState) -> MsgId {
        state.next_msg_id += 1;
        state.next_msg_id
    }

    /// Deliver `qm` to consumer `idx`; track unacked if manual-ack.
    fn deliver_to(state: &mut QueueState, idx: usize, qm: QueuedMessage) {
        let consumer = state.consumers[idx].clone();
        let msg_id = qm.msg_id;
        let no_ack = consumer.no_ack;
        let deliver = ChannelMessage::Deliver {
            consumer_tag: consumer.consumer_tag,
            msg_id,
            no_ack,
            queue: state.myself.clone(),
            exchange: qm.exchange.clone(),
            routing_key: qm.routing_key.clone(),
            message: qm.message.clone(),
        };
        if !no_ack {
            // Persist delivered state for the durable backing (crash re-deliver).
            if let Some(b) = state.backing.as_mut() {
                let _ = b.mark_delivered(msg_id);
            }
            state.unacked.insert(msg_id, qm);
        }
        let _ = consumer.channel.send_message(deliver);
    }

    /// Deliver the backlog to available consumers, round-robin.
    fn pump(state: &mut QueueState) {
        while !state.messages.is_empty() && !state.consumers.is_empty() {
            let idx = state.next_consumer % state.consumers.len();
            state.next_consumer = state.next_consumer.wrapping_add(1);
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
            });
        }
        Ok(QueueState {
            messages,
            consumers: Vec::new(),
            next_consumer: 0,
            unacked: HashMap::new(),
            next_msg_id: max_id,
            myself,
            backing: args.backing,
            name: args.name,
            broker: args.broker,
            auto_delete: args.auto_delete,
            had_consumer: false,
        })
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
            } => {
                let msg_id = Self::alloc_msg_id(state);
                // Persist if persistent (delivery_mode==2) and durable-backed.
                let persistent = message.properties.delivery_mode == Some(2);
                if persistent {
                    if let Some(b) = state.backing.as_mut() {
                        let _ = b.append(msg_id, &message.properties, &message.body);
                    }
                }
                let qm = QueuedMessage {
                    msg_id,
                    exchange,
                    routing_key,
                    message,
                };
                if state.consumers.is_empty() {
                    state.messages.push_back(qm);
                } else {
                    let idx = state.next_consumer % state.consumers.len();
                    state.next_consumer = state.next_consumer.wrapping_add(1);
                    Self::deliver_to(state, idx, qm);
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
                if state.next_consumer > state.consumers.len() {
                    state.next_consumer = 0;
                }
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
                        state.unacked.insert(qm.msg_id, qm);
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
                state.unacked.remove(&msg_id);
            }
        }
        Ok(())
    }
}
