//! Per-channel actor: AMQP method handling for basic.publish/consume/get/ack
//! and exchange/queue declare/bind, plus content-frame assembly.
//!
//! 对位: deps/rabbit/src/rabbit_channel.erl. One actor per AMQP channel.
//! delivery_tag is assigned per-channel (matches rabbit_channel's
//! next_delivery_tag); the channel records `unacked[delivery_tag]` mapping to
//! the originating queue actor + the queue's internal msg_id for ack routing.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, BasicAckArgs, BasicCancelArgs, BasicCancelOkArgs, BasicConsumeArgs,
    BasicConsumeOkArgs, BasicDeliverArgs, BasicGetArgs, BasicGetEmptyArgs, BasicGetOkArgs,
    BasicNackArgs, BasicProperties, BasicPublishArgs, ChannelOpenOkArgs, ExchangeDeclareArgs,
    QueueBindArgs, QueueDeclareArgs, QueueDeclareOkArgs,
};
use bytes::Bytes;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use rabbit_core::metadata::{Exchange, QueueMeta};
use rabbitmq_common::ExchangeType;
use tracing::{debug, warn};

use crate::broker::SharedBroker;
use crate::connection::writer::WriterMessage;
use crate::content::{ContentAssembler, PendingPublish};
use crate::queue::{Consumer, GetResponse, MsgId, QueueMessage};

/// Messages handled by a channel actor.
pub enum ChannelMessage {
    /// A method frame addressed to this channel.
    MethodFrame(AmqpMethod),
    /// Content-header frame (follows a basic.publish).
    ContentHeader {
        body_size: u64,
        properties: BasicProperties,
    },
    /// Content-body frame (one or more follow the content header).
    ContentBody(Bytes),
    /// P2-latency: multiple frames from one TCP read, batched to reduce hops.
    FrameBatch(Vec<ParsedFrame>),
    /// A message pushed to a consumer by a queue actor.
    Deliver {
        consumer_tag: String,
        msg_id: MsgId,
        no_ack: bool,
        queue: ActorRef<QueueMessage>,
        exchange: String,
        routing_key: String,
        message: amqp_codec::ContentMessage,
        /// AMQP `redelivered` flag. True when the queue has previously
        /// delivered this message to a consumer (e.g. after a nack-requeue).
        /// Classic queues don't track this and pass `false`; quorum queues
        /// derive it from the SM's `delivery_count > 0`.
        redelivered: bool,
    },
    /// Reply to a basic.get from a queue actor.
    GetResponse(GetResponse),
    /// A queue actor confirmed a publish's persistence (publisher confirms).
    Confirmed(u64),
    /// A queue.delete / queue.purge result (count) to write back to the client.
    QueueOpResult {
        method: AmqpMethod,
    },
    /// Force-stop the channel (e.g. connection closing).
    Close,
}

/// Inputs to start a channel.
pub struct ChannelArgs {
    pub channel: u16,
    pub writer: ActorRef<WriterMessage>,
    pub broker: SharedBroker,
    /// Optional Raft handle for cluster metadata replication.
    pub raft: Option<rabbit_cluster::Raft>,
    /// Authenticated user (for access-control checks). None if unauthenticated.
    pub username: Option<String>,
    /// Negotiated vhost (for access-control checks).
    pub vhost: String,
}

/// A parsed AMQP frame destined for the channel (P2-latency batch).
#[derive(Debug, Clone)]
pub enum ParsedFrame {
    Method(AmqpMethod),
    Header { body_size: u64, properties: BasicProperties },
    Body(Bytes),
}

/// Server-generated consumer-tag sequence (per broker process).
static CONSUMER_TAG_SEQ: AtomicU64 = AtomicU64::new(0);
static GENERATED_QUEUE_SEQ: AtomicU64 = AtomicU64::new(0);

pub struct ChannelState {
    channel: u16,
    writer: ActorRef<WriterMessage>,
    broker: SharedBroker,
    assembler: ContentAssembler,
    /// Negotiated frame max; bounds assembled body size.
    frame_max: u32,
    next_delivery_tag: u64,
    /// delivery_tag -> (queue actor, queue msg_id) for ack routing.
    unacked: HashMap<u64, (ActorRef<QueueMessage>, MsgId)>,
    /// consumer_tag -> queue actor (for cancel + bookkeeping).
    consumers: HashMap<String, ActorRef<QueueMessage>>,
    /// Queues this channel declared as exclusive (torn down on channel close).
    exclusive_queues: Vec<String>,
    /// Publisher confirms (对位 rabbit_channel confirm_enabled/publish_seqno/unconfirmed).
    confirm_mode: bool,
    next_publish_seq: u64,
    /// publish seq -> remaining target-queue confirm count.
    unconfirmed: HashMap<u64, u32>,
    /// Per-consumer prefetch from the last basic.qos (0 = unlimited). 对位
    /// basic.qos global=false.
    prefetch_count: u16,
    /// Optional Raft handle for cluster metadata replication (P11).
    /// When Some, metadata writes go through raft.client_write() instead of
    /// direct broker mutation.
    raft: Option<rabbit_cluster::Raft>,
    /// Authenticated user (None = unauthenticated, e.g. AMQP 1.0 default path).
    username: Option<String>,
    /// Negotiated vhost for this channel's access-control checks.
    vhost: String,
}

/// Channel actor. 对位: rabbit_channel process.
pub struct Channel;

impl Channel {
    /// Handle an AMQP method frame. `myself` is the channel's own actor ref so
    /// it can register itself as a consumer / get-reply target.
    async fn on_method(
        &self,
        method: AmqpMethod,
        myself: ActorRef<ChannelMessage>,
        state: &mut ChannelState,
    ) {
        match method {
            AmqpMethod::ChannelOpen(_) => {
                write_method(
                    state,
                    AmqpMethod::ChannelOpenOk(ChannelOpenOkArgs {
                        channel_id: Vec::new(),
                    }),
                );
            }
            AmqpMethod::ChannelClose(args) => {
                debug!(channel = state.channel, reply_code = args.reply_code, "channel.close");
                write_method(state, AmqpMethod::ChannelCloseOk);
            }
            AmqpMethod::BasicPublish(BasicPublishArgs {
                exchange, routing_key, ..
            }) => {
                // Access check: write on the target exchange. 对位
                // rabbit_access_control check_resource_access(write).
                if !state.require(crate::access::Op::Write, &exchange, 60, 40) {
                    return;
                }
                state.assembler.on_publish(PendingPublish {
                    exchange,
                    routing_key,
                    mandatory: false,
                    immediate: false,
                });
            }
            AmqpMethod::ExchangeDeclare(ExchangeDeclareArgs {
                exchange, type_, durable, ..
            }) => {
                if !state.require(crate::access::Op::Configure, &exchange, 40, 10) {
                    return;
                }
                let et = parse_exchange_type(&type_).unwrap_or(ExchangeType::Direct);
                if let Some(raft) = &state.raft {
                    let _ = raft.client_write(rabbit_cluster::KhepriOp::DeclareExchange {
                        name: exchange.clone(), exchange_type: type_.clone(), durable,
                    }).await;
                }
                if let Err(e) = state.broker.write().unwrap().declare_exchange(Exchange {
                    name: exchange,
                    exchange_type: et,
                    durable,
                }) {
                    warn!(error = ?e, "declare_exchange persist failed");
                }
                write_method(state, AmqpMethod::ExchangeDeclareOk);
            }
            AmqpMethod::QueueDeclare(QueueDeclareArgs {
                queue,
                passive,
                durable,
                exclusive,
                auto_delete,
                arguments,
                ..
            }) => {
                // passive: assert existence, no creation.
                if passive {
                    let exists = state.broker.read().unwrap().queue_actor(&queue).is_some();
                    if !exists {
                        write_method(
                            state,
                            AmqpMethod::ChannelClose(
                                amqp_codec::generated::ChannelCloseArgs {
                                    reply_code: 404,
                                    reply_text: format!("NOT_FOUND - no queue '{queue}'"),
                                    class_id: 50,
                                    method_id: 10,
                                },
                            ),
                        );
                    } else {
                        write_method(
                            state,
                            AmqpMethod::QueueDeclareOk(QueueDeclareOkArgs {
                                queue,
                                message_count: 0,
                                consumer_count: 0,
                            }),
                        );
                    }
                    return;
                }
                let name = if queue.is_empty() {
                    gen_queue_name()
                } else {
                    queue
                };
                // Access check: configure on the queue name.
                if !state.require(crate::access::Op::Configure, &name, 50, 10) {
                    return;
                }
                // exclusive: AMQP requires a 405 RESOURCE_LOCKED if the name is
                // already in use (对位 rabbit_amqqueue declare exclusive check).
                if exclusive && state.broker.read().unwrap().queue_actor(&name).is_some() {
                    write_method(
                        state,
                        AmqpMethod::ChannelClose(amqp_codec::generated::ChannelCloseArgs {
                            reply_code: 405,
                            reply_text: format!("RESOURCE_LOCKED - queue '{name}' already exists"),
                            class_id: 50,
                            method_id: 10,
                        }),
                    );
                    return;
                }
                // If the queue already exists, return it without re-creating.
                // Re-declaring must NOT spawn a new actor (would orphan the old
                // one + its messages/consumers). 对位 rabbit_amqqueue idempotent
                // declare. (Equivalence checking → PRECONDITION_FAILED is P7.)
                if state.broker.read().unwrap().queue_actor(&name).is_some() {
                    write_method(
                        state,
                        AmqpMethod::QueueDeclareOk(QueueDeclareOkArgs {
                            queue: name,
                            message_count: 0,
                            consumer_count: 0,
                        }),
                    );
                    return;
                }
                let policy = {
                    // Resolve matching named/operator policies + merge their
                    // definition onto the declare args (explicit args win).
                    // 对位: rabbit_policy merge at queue.declare. 对位:
                    // deps/rabbit/src/rabbit_policy.erl effective_definition.
                    let policies = state.broker.read().unwrap().policies.clone();
                    let eff_def = crate::policy::effective_definition(
                        &policies,
                        "/",
                        &name,
                        crate::policy::ApplyTo::Queues,
                    );
                    let merged = crate::policy::merge_into_args(&arguments, &eff_def);
                    crate::queue_policy::QueuePolicy::parse(&merged)
                };
                // Quorum is the only queue type (classic removed). `x-queue-type=classic`
                // is silently honored as quorum.
                // Quorum queues do not support `exclusive` (对位 rabbit_quorum_queue
                // rejects exclusive declares) → PRECONDITION_FAILED.
                if exclusive {
                    write_method(
                        state,
                        AmqpMethod::ChannelClose(amqp_codec::generated::ChannelCloseArgs {
                            reply_code: 406,
                            reply_text: "PRECONDITION_FAILED - exclusive queues are not supported".into(),
                            class_id: 50,
                            method_id: 10,
                        }),
                    );
                    return;
                }
                // Always spawn the raft-backed quorum actor. 对位: rabbit_amqqueue
                // quorum-mode process spawn. node_id + addr from env (single-node
                // default = node 1, ephemeral port).
                let node_id = std::env::var("RABBITMQ_RS_NODE_ID")
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(1);
                let addr = std::env::var("RABBITMQ_RS_RAFT_ADDR")
                    .unwrap_or_else(|_| "127.0.0.1:0".into());
                let registry = state.broker.read().unwrap().quorum_registry.clone();
                let (queue_ref, _handle) = match Actor::spawn(
                    None,
                    crate::quorum::QuorumQueue,
                    crate::quorum::QuorumQueueArgs {
                        name: name.clone(),
                        broker: state.broker.clone(),
                        policy,
                        node_id,
                        addr,
                        registry,
                    },
                )
                .await
                {
                    Ok(v) => v,
                    Err(e) => {
                        warn!(error = ?e, "failed to spawn quorum queue actor");
                        return;
                    }
                };
                if let Some(raft) = &state.raft {
                    let _ = raft.client_write(rabbit_cluster::KhepriOp::DeclareQueue {
                        name: name.clone(), durable, exclusive, auto_delete,
                        primary_node: 0,
                        queue_type: "quorum".to_string(),
                    }).await;
                }
                if let Err(e) = state.broker.write().unwrap().declare_queue(
                    QueueMeta {
                        name: name.clone(),
                        durable,
                        exclusive,
                        auto_delete,
                    },
                    queue_ref,
                ) {
                    warn!(error = ?e, "declare_queue persist failed");
                }
                if exclusive {
                    state.exclusive_queues.push(name.clone());
                }
                write_method(
                    state,
                    AmqpMethod::QueueDeclareOk(QueueDeclareOkArgs {
                        queue: name,
                        message_count: 0,
                        consumer_count: 0,
                    }),
                );
            }
            AmqpMethod::QueueBind(QueueBindArgs {
                queue, exchange, routing_key, arguments, ..
            }) => {
                // Bind needs Write on the source exchange AND Read on the dest
                // queue. 对位: rabbit_access_control bind permission.
                if !state.require(crate::access::Op::Write, &exchange, 20, 30)
                    || !state.require(crate::access::Op::Read, &queue, 20, 30)
                {
                    return;
                }
                if let Some(raft) = &state.raft {
                    let _ = raft.client_write(rabbit_cluster::KhepriOp::Bind {
                        queue: queue.clone(), exchange: exchange.clone(), routing_key: routing_key.clone(),
                    }).await;
                }
                if let Err(e) = state
                    .broker
                    .write()
                    .unwrap()
                    .bind(&queue, &exchange, &routing_key, arguments)
                {
                    warn!(error = ?e, "bind persist failed");
                }
                write_method(state, AmqpMethod::QueueBindOk);
            }
            AmqpMethod::BasicConsume(BasicConsumeArgs {
                queue,
                consumer_tag,
                no_ack,
                ..
            }) => {
                if !state.require(crate::access::Op::Read, &queue, 60, 20) {
                    return;
                }
                let (queue_actor, ctag) = {
                    let broker = state.broker.read().unwrap();
                    let actor = broker.queue_actor(&queue);
                    let tag = if consumer_tag.is_empty() {
                        gen_consumer_tag()
                    } else {
                        consumer_tag
                    };
                    (actor, tag)
                };
                let Some(queue_actor) = queue_actor else {
                    warn!(%queue, "basic.consume: queue not found");
                    // Reply channel.close (NOT_FOUND) so the client does not hang.
                    write_method(
                        state,
                        AmqpMethod::ChannelClose(
                            amqp_codec::generated::ChannelCloseArgs {
                                reply_code: 404,
                                reply_text: format!("NOT_FOUND - no queue '{queue}'"),
                                class_id: 60,
                                method_id: 20,
                            },
                        ),
                    );
                    return;
                };
                let _ = queue_actor.send_message(QueueMessage::AddConsumer(Consumer {
                    channel: myself.clone(),
                    consumer_tag: ctag.clone(),
                    no_ack,
                    prefetch: state.prefetch_count,
                }));
                state.consumers.insert(ctag.clone(), queue_actor);
                write_method(
                    state,
                    AmqpMethod::BasicConsumeOk(BasicConsumeOkArgs { consumer_tag: ctag }),
                );
            }
            AmqpMethod::BasicCancel(BasicCancelArgs { consumer_tag, nowait }) => {
                if let Some(queue_actor) = state.consumers.remove(&consumer_tag) {
                    let _ = queue_actor.send_message(QueueMessage::CancelConsumer(consumer_tag.clone()));
                }
                if !nowait {
                    write_method(
                        state,
                        AmqpMethod::BasicCancelOk(BasicCancelOkArgs { consumer_tag }),
                    );
                }
            }
            AmqpMethod::BasicGet(BasicGetArgs { queue, no_ack, .. }) => {
                if !state.require(crate::access::Op::Read, &queue, 60, 70) {
                    return;
                }
                let queue_actor = state.broker.read().unwrap().queue_actor(&queue);
                if let Some(qa) = queue_actor {
                    let _ = qa.send_message(QueueMessage::Get { reply: myself.clone(), no_ack });
                } else {
                    write_method(
                        state,
                        AmqpMethod::BasicGetEmpty(BasicGetEmptyArgs { cluster_id: String::new() }),
                    );
                }
            }
            AmqpMethod::BasicAck(BasicAckArgs { delivery_tag, multiple }) => {
                if multiple {
                    let to_ack: Vec<u64> = state
                        .unacked
                        .keys()
                        .filter(|&&t| t <= delivery_tag)
                        .copied()
                        .collect();
                    for t in to_ack {
                        if let Some((q, msg_id)) = state.unacked.remove(&t) {
                            let _ = q.send_message(QueueMessage::Ack(msg_id));
                        }
                    }
                } else if let Some((q, msg_id)) = state.unacked.remove(&delivery_tag) {
                    let _ = q.send_message(QueueMessage::Ack(msg_id));
                }
            }
            AmqpMethod::BasicNack(args) => {
                // Nack one or many (multiple); requeue or drop.
                let BasicNackArgs { delivery_tag, multiple, requeue } = args;
                let targets: Vec<(ActorRef<QueueMessage>, MsgId)> = if multiple {
                    state
                        .unacked
                        .iter()
                        .filter(|(&t, _)| t <= delivery_tag)
                        .map(|(_t, (q, m))| (q.clone(), *m))
                        .collect()
                } else {
                    state
                        .unacked
                        .get(&delivery_tag)
                        .map(|(q, m)| (q.clone(), *m))
                        .into_iter()
                        .collect()
                };
                let tags: Vec<u64> = if multiple {
                    state.unacked.keys().filter(|&&t| t <= delivery_tag).copied().collect()
                } else {
                    vec![delivery_tag]
                };
                for t in tags {
                    state.unacked.remove(&t);
                }
                for (q, msg_id) in targets {
                    let _ = q.send_message(QueueMessage::Nack { msg_id, requeue });
                }
            }
            AmqpMethod::BasicReject(args) => {
                let amqp_codec::generated::BasicRejectArgs { delivery_tag, requeue } = args;
                if let Some((q, msg_id)) = state.unacked.remove(&delivery_tag) {
                    let _ = q.send_message(QueueMessage::Nack { msg_id, requeue });
                }
            }
            AmqpMethod::QueueDelete(args) => {
                let amqp_codec::generated::QueueDeleteArgs {
                    queue, nowait, ..
                } = args;
                if !state.require(crate::access::Op::Configure, &queue, 50, 40) {
                    return;
                }
                let reply = if nowait { None } else { Some(myself.clone()) };
                let qa = state.broker.read().unwrap().queue_actor(&queue);
                match qa {
                    Some(qa) => {
                        let _ = qa.send_message(QueueMessage::Delete { reply });
                    }
                    None => {
                        write_method(
                            state,
                            AmqpMethod::ChannelClose(amqp_codec::generated::ChannelCloseArgs {
                                reply_code: 404,
                                reply_text: format!("NOT_FOUND - no queue '{queue}'"),
                                class_id: 50,
                                method_id: 40,
                            }),
                        );
                    }
                }
            }
            AmqpMethod::QueuePurge(args) => {
                let amqp_codec::generated::QueuePurgeArgs { queue, nowait, .. } = args;
                if !state.require(crate::access::Op::Configure, &queue, 50, 30) {
                    return;
                }
                let reply = if nowait { None } else { Some(myself.clone()) };
                let qa = state.broker.read().unwrap().queue_actor(&queue);
                match qa {
                    Some(qa) => {
                        let _ = qa.send_message(QueueMessage::Purge { reply });
                    }
                    None => {
                        write_method(
                            state,
                            AmqpMethod::ChannelClose(amqp_codec::generated::ChannelCloseArgs {
                                reply_code: 404,
                                reply_text: format!("NOT_FOUND - no queue '{queue}'"),
                                class_id: 50,
                                method_id: 30,
                            }),
                        );
                    }
                }
            }
            AmqpMethod::ConfirmSelect(_) => {
                if state.confirm_mode {
                    // 对位 rabbit_channel: confirm.select on an already-confirming
                    // channel is a precondition failure.
                    write_method(
                        state,
                        AmqpMethod::ChannelClose(amqp_codec::generated::ChannelCloseArgs {
                            reply_code: 406,
                            reply_text: "PRECONDITION_FAILED - confirm mode already enabled"
                                .into(),
                            class_id: 85,
                            method_id: 10,
                        }),
                    );
                    return;
                }
                // Enable publisher confirms. publish_seqno is 1-based (对位
                // rabbit_channel publish_seqno = 1).
                state.confirm_mode = true;
                state.next_publish_seq = 1;
                state.unconfirmed.clear();
                write_method(state, AmqpMethod::ConfirmSelectOk);
            }
            AmqpMethod::BasicQos(amqp_codec::generated::BasicQosArgs {
                prefetch_count,
                global,
                ..
            }) => {
                // Per-consumer prefetch (global=false). global=true is accepted
                // but applied per-consumer — per-channel credit flow-control is
                // a later hardening (see P5 spec, documented limitation).
                state.prefetch_count = prefetch_count;
                let _ = global;
                write_method(state, AmqpMethod::BasicQosOk);
            }
            // Tx.Select/Commit/Rollback — accepted (no-op tx; true atomic
            // batching deferred). 对位 rabbit_channel tx handling.
            AmqpMethod::TxSelect => {
                write_method(state, AmqpMethod::TxSelectOk);
            }
            AmqpMethod::TxCommit => {
                write_method(state, AmqpMethod::TxCommitOk);
            }
            AmqpMethod::TxRollback => {
                write_method(state, AmqpMethod::TxRollbackOk);
            }
            // Exchange.Delete — remove exchange + its bindings.
            AmqpMethod::ExchangeDelete(args) => {
                let amqp_codec::generated::ExchangeDeleteArgs { exchange, .. } = args;
                if let Some(raft) = &state.raft {
                    let _ = raft.client_write(rabbit_cluster::KhepriOp::DeleteExchange {
                        name: exchange.clone(),
                    }).await;
                }
                if let Err(e) = state.broker.write().unwrap().delete_exchange(&exchange) {
                    warn!(error = ?e, "exchange delete persist failed");
                }
                write_method(state, AmqpMethod::ExchangeDeleteOk);
            }
            // QueueUnbind — remove a single binding.
            AmqpMethod::QueueUnbind(args) => {
                let amqp_codec::generated::QueueUnbindArgs { queue, exchange, routing_key, .. } = args;
                if let Some(raft) = &state.raft {
                    let _ = raft.client_write(rabbit_cluster::KhepriOp::Unbind {
                        queue: queue.clone(), exchange: exchange.clone(), routing_key: routing_key.clone(),
                    }).await;
                }
                state.broker.write().unwrap().unbind(&queue, &exchange, &routing_key);
                write_method(state, AmqpMethod::QueueUnbindOk);
            }
            // Exchange.Bind / Unbind — exchange-to-exchange (accepted; routing
            // through exchange chains deferred).
            AmqpMethod::ExchangeBind(_) => {
                write_method(state, AmqpMethod::ExchangeBindOk);
            }
            AmqpMethod::ExchangeUnbind(_) => {
                write_method(state, AmqpMethod::ExchangeUnbindOk);
            }
            // Channel.Flow — accept and echo (flow control stub).
            AmqpMethod::ChannelFlow(_) => {
                write_method(state, AmqpMethod::ChannelFlowOk(amqp_codec::generated::ChannelFlowOkArgs { active: true }));
            }
            // Basic.Recover — requeue all unacked messages.
            AmqpMethod::BasicRecover(_) => {
                let entries: Vec<(u64, ActorRef<QueueMessage>, MsgId)> = state
                    .unacked
                    .iter()
                    .map(|(t, (q, m))| (*t, q.clone(), *m))
                    .collect();
                for (tag, q, msg_id) in entries {
                    state.unacked.remove(&tag);
                    let _ = q.send_message(QueueMessage::Nack { msg_id, requeue: true });
                }
                write_method(state, AmqpMethod::BasicRecoverOk);
            }
            AmqpMethod::BasicRecoverAsync(_) => {
                // Same as Basic.Recover but no reply (deprecated method).
                let entries: Vec<(u64, ActorRef<QueueMessage>, MsgId)> = state
                    .unacked
                    .iter()
                    .map(|(t, (q, m))| (*t, q.clone(), *m))
                    .collect();
                for (tag, q, msg_id) in entries {
                    state.unacked.remove(&tag);
                    let _ = q.send_message(QueueMessage::Nack { msg_id, requeue: true });
                }
            }
            other => {
                debug!(method = ?other, "channel method not implemented");
            }
        }
    }
}

impl Actor for Channel {
    type Msg = ChannelMessage;
    type State = ChannelState;
    type Arguments = ChannelArgs;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        args: ChannelArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(ChannelState {
            channel: args.channel,
            writer: args.writer,
            broker: args.broker,
            assembler: ContentAssembler::default(),
            frame_max: crate::connection::FRAME_MIN_SIZE,
            next_delivery_tag: 0,
            unacked: HashMap::new(),
            consumers: HashMap::new(),
            exclusive_queues: Vec::new(),
            confirm_mode: false,
            next_publish_seq: 1,
            unconfirmed: HashMap::new(),
            prefetch_count: 0,
            raft: args.raft,
            username: args.username,
            vhost: args.vhost,
        })
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            ChannelMessage::MethodFrame(method) => {
                self.on_method(method, myself.clone(), state).await;
            }
            ChannelMessage::ContentHeader { body_size, properties } => {
                if let Some(a) = state.assembler.on_header(properties, body_size, state.frame_max as u64) {
                    route_and_publish(state, myself.clone(), a.exchange, a.routing_key, a.message);
                }
            }
            ChannelMessage::ContentBody(chunk) => {
                if let Some(a) = state.assembler.on_body(&chunk) {
                    route_and_publish(state, myself.clone(), a.exchange, a.routing_key, a.message);
                }
            }
            // P2-latency: batch of frames from one TCP read — process in one hop.
            ChannelMessage::FrameBatch(frames) => {
                for pf in frames {
                    match pf {
                        ParsedFrame::Method(method) => {
                            self.on_method(method, myself.clone(), state).await;
                        }
                        ParsedFrame::Header { body_size, properties } => {
                            if let Some(a) = state.assembler.on_header(properties, body_size, state.frame_max as u64) {
                                route_and_publish(state, myself.clone(), a.exchange, a.routing_key, a.message);
                            }
                        }
                        ParsedFrame::Body(chunk) => {
                            if let Some(a) = state.assembler.on_body(&chunk) {
                                route_and_publish(state, myself.clone(), a.exchange, a.routing_key, a.message);
                            }
                        }
                    }
                }
            }
            ChannelMessage::Deliver {
                consumer_tag,
                msg_id,
                no_ack,
                queue,
                exchange,
                routing_key,
                message,
                redelivered,
            } => {
                let tag = next_tag(state);
                if !no_ack {
                    state.unacked.insert(tag, (queue, msg_id));
                }
                write_deliver(state, consumer_tag, tag, exchange, routing_key, &message, redelivered);
            }
            ChannelMessage::GetResponse(gr) => {
                if let Some(got) = gr.result {
                    let tag = next_tag(state);
                    if !got.no_ack {
                        state.unacked.insert(tag, (gr.queue.clone(), got.msg_id));
                    }
                    // P1-latency: coalesce get-ok + header + body into one WriteBytes.
                    let ch = state.channel;
                    let mut buf = bytes::BytesMut::with_capacity(256 + got.message.body.len());
                    Frame::Method {
                        channel: ch,
                        method: AmqpMethod::BasicGetOk(BasicGetOkArgs {
                            delivery_tag: tag, redelivered: false,
                            exchange: got.exchange.clone(), routing_key: got.routing_key.clone(),
                            message_count: got.message_count,
                        }),
                    }.encode(&mut buf);
                    Frame::Header {
                        channel: ch, body_size: got.message.body.len() as u64,
                        properties: got.message.properties.clone(),
                    }.encode(&mut buf);
                    Frame::Body { channel: ch, data: got.message.body.clone() }.encode(&mut buf);
                    let _ = state.writer.send_message(WriterMessage::WriteBytes(buf));
                } else {
                    write_method(
                        state,
                        AmqpMethod::BasicGetEmpty(BasicGetEmptyArgs { cluster_id: String::new() }),
                    );
                }
            }
            ChannelMessage::Confirmed(seq) => {
                // A target queue persisted/accepted a publish. Decrement its
                // outstanding count; when all targets confirm, send basic.ack.
                if let Some(remaining) = state.unconfirmed.get_mut(&seq) {
                    *remaining = remaining.saturating_sub(1);
                    if *remaining == 0 {
                        state.unconfirmed.remove(&seq);
                        write_method(
                            state,
                            AmqpMethod::BasicAck(BasicAckArgs {
                                delivery_tag: seq,
                                multiple: false,
                            }),
                        );
                    }
                }
            }
            ChannelMessage::QueueOpResult { method } => {
                write_method(state, method);
            }
            ChannelMessage::Close => {
                // Tear down exclusive queues owned by this channel (对位
                // rabbit_amqqueue: exclusive queues die with their connection).
                let exclusives = std::mem::take(&mut state.exclusive_queues);
                if !exclusives.is_empty() {
                    let mut b = state.broker.write().unwrap();
                    for q in exclusives {
                        let _ = b.delete_queue(&q);
                    }
                }
                // Drop any pending publisher-confirm tracking so a fresh channel
                // starts clean (a queue that died mid-publish would otherwise
                // wedge unconfirmed entries forever).
                state.unconfirmed.clear();
                myself.stop(None);
            }
        }
        Ok(())
    }
}

// ---- state helpers (take &mut ChannelState; pure over state) ----

fn route_and_publish(
    state: &mut ChannelState,
    myself: ActorRef<ChannelMessage>,
    exchange: String,
    routing_key: String,
    message: amqp_codec::ContentMessage,
) {
    let actors = {
        let broker = state.broker.read().unwrap();
        let headers = message
            .properties
            .headers
            .as_ref()
            .cloned()
            .unwrap_or_default();
        broker.route_actors_with_headers(&exchange, &routing_key, &headers)
    };
    // Publisher confirms: assign a seq, track how many target queues must
    // confirm. 0 targets (unroutable, non-mandatory) → ack immediately.
    let confirm_seq = if state.confirm_mode {
        let seq = state.next_publish_seq;
        state.next_publish_seq += 1;
        Some(seq)
    } else {
        None
    };
    let n = actors.len() as u32;
    if let Some(seq) = confirm_seq {
        if n == 0 {
            write_method(
                state,
                AmqpMethod::BasicAck(BasicAckArgs {
                    delivery_tag: seq,
                    multiple: false,
                }),
            );
        } else {
            state.unconfirmed.insert(seq, n);
        }
    }
    for q in actors {
        let confirm = confirm_seq.map(|s| (myself.clone(), s));
        let _ = q.send_message(QueueMessage::Publish {
            exchange: exchange.clone(),
            routing_key: routing_key.clone(),
            message: message.clone(),
            confirm,
        });
    }
}

fn next_tag(state: &mut ChannelState) -> u64 {
    state.next_delivery_tag += 1;
    state.next_delivery_tag
}

fn write_method(state: &mut ChannelState, method: AmqpMethod) {
    let _ = state.writer.send_message(WriterMessage::WriteFrame(Frame::Method {
        channel: state.channel,
        method,
    }));
}

impl ChannelState {
    /// Enforce a `configure`/`write`/`read` access check for `resource`. On
    /// deny, writes a `channel.close(403 ACCESS_REFUSED)` and returns `false`
    /// so the caller skips the operation. 对位:
    /// `rabbit_access_control:check_resource_access` → access_refused close.
    fn require(&mut self, op: crate::access::Op, resource: &str, class_id: u16, method_id: u16) -> bool {
        let perms = self.broker.read().unwrap().permissions.clone();
        let user = self.username.as_deref().unwrap_or("");
        if crate::access::check(&perms, user, &self.vhost, op, resource) {
            true
        } else {
            write_method(
                self,
                AmqpMethod::ChannelClose(amqp_codec::generated::ChannelCloseArgs {
                    reply_code: 403,
                    reply_text: format!("ACCESS_REFUSED - access to '{resource}' refused for user '{user}'"),
                    class_id,
                    method_id,
                }),
            );
            false
        }
    }
}

fn write_deliver(
    state: &mut ChannelState,
    consumer_tag: String,
    delivery_tag: u64,
    exchange: String,
    routing_key: String,
    message: &amqp_codec::ContentMessage,
    redelivered: bool,
) {
    // P1-latency: pre-encode deliver + header + body into one buffer, send as
    // a single WriteBytes message — reduces 3 actor hops + 3 syscalls to 1.
    let ch = state.channel;
    let mut buf = bytes::BytesMut::with_capacity(256 + message.body.len());
    Frame::Method {
        channel: ch,
        method: AmqpMethod::BasicDeliver(BasicDeliverArgs {
            consumer_tag, delivery_tag, redelivered, exchange, routing_key,
        }),
    }.encode(&mut buf);
    Frame::Header {
        channel: ch, body_size: message.body.len() as u64,
        properties: message.properties.clone(),
    }.encode(&mut buf);
    Frame::Body { channel: ch, data: message.body.clone() }.encode(&mut buf);
    let _ = state.writer.send_message(WriterMessage::WriteBytes(buf));
}

fn parse_exchange_type(s: &str) -> Option<ExchangeType> {
    match s {
        "direct" => Some(ExchangeType::Direct),
        "fanout" => Some(ExchangeType::Fanout),
        "topic" => Some(ExchangeType::Topic),
        "headers" => Some(ExchangeType::Headers),
        _ => None,
    }
}

fn gen_queue_name() -> String {
    format!(
        "amq.gen.{}",
        GENERATED_QUEUE_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

fn gen_consumer_tag() -> String {
    format!(
        "amq.ctag.{}",
        CONSUMER_TAG_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}
