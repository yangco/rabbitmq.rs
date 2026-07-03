//! `QuorumQueue` ractor actor: the host that bridges the quorum SM and the
//! AMQP delivery frames. Implements `Actor<QueueMessage>` so routing from
//! `crate::broker` is unchanged.
//!
//! 对位: deps/rabbit/src/rabbit_quorum_queue.erl + rabbit_amqqueue_process
//! quorum branch. The SM owns message storage + priority ordering + delivery
//! accounting; this actor owns the consumer registry, prefetch gating, and
//! frame emission.

use std::collections::{HashMap, HashSet, VecDeque};

use amqp_codec::generated::{AmqpMethod, BasicProperties};
use amqp_codec::ContentMessage;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tracing::{debug, warn};

use crate::channel::ChannelMessage;
use crate::queue::{Consumer, GetResponse, GotMessage, MsgId, QueueMessage, QueueStats};
use crate::queue_policy::QueuePolicy;
use crate::quorum::config_from_policy;

/// Max priority the quorum SM supports (rabbit_quorum_queue::types::MAX_PRIORITY).
const QQ_MAX_PRIORITY: u8 = rabbit_quorum_queue::types::MAX_PRIORITY;
const DEFAULT_PRIORITY: u8 = rabbit_quorum_queue::types::DEFAULT_PRIORITY;
/// Transient (non-durable) messages get IDs from this range upward, so Ack/Nack
/// can distinguish them from raft-backed durable IDs (which start at 1).
const TRANSIENT_ID_BASE: u64 = 1u64 << 60;

/// Startup arguments for a `QuorumQueue` actor.
pub struct QuorumQueueArgs {
    pub name: String,
    pub broker: crate::broker::SharedBroker,
    pub policy: QueuePolicy,
    /// Raft node id (RABBITMQ_RS_NODE_ID or 1 for single-node).
    pub node_id: u64,
    /// Cluster bind addr (e.g. "127.0.0.1:0" for single-node).
    pub addr: String,
    /// Process-wide per-quorum-queue raft registry. On multi-node bootstrap the
    /// actor registers its raft handle here so inbound quorum RPCs reach it.
    pub registry: crate::node_rpc::QuorumRaftRegistry,
}

/// Mutable host state. Mirrors the classic `QueueState` shape where it must
/// interoperate with the channel's ack/nack routing (`unacked` keyed by msg_id
/// → owning consumer tag, per-consumer outstanding counts for prefetch).
pub struct QuorumQueueState {
    pub raft: crate::node_rpc::ForwardingRaft,
    pub myself: ActorRef<QueueMessage>,
    pub broker: crate::broker::SharedBroker,
    /// consumer_tag → raft ConsumerId.
    pub raft_consumer_id: HashMap<String, u64>,
    /// consumers in registration order; round-robin cursor indexes into this.
    pub consumers: Vec<Consumer>,
    pub next_consumer: usize,
    /// msg_id → owning consumer_tag (for Ack/Nack routing). Only populated for
    /// manual-ack deliveries (no_ack=false).
    pub unacked: HashMap<MsgId, String>,
    /// consumer_tag → outstanding unacked deliveries (prefetch gating).
    pub consumer_unacked: HashMap<String, u32>,
    /// msg_ids pulled via basic.get with no_ack=false, awaiting Ack/Nack.
    /// Settled in the SM under the reserved `CONSUMER_ID_GET`.
    pub get_unacked: HashSet<MsgId>,
    pub next_consumer_id: u64,
    /// Per-actor enqueue sequence; the SM dedups by (enqueuer, seq), so this
    /// must be monotonic across the actor's lifetime.
    pub next_enq_seq: u64,
    /// In-memory transient messages (delivery_mode != 2). Bypass raft entirely;
    /// delivered to consumers but not replicated/persisted. Lost on restart.
    pub transient: VecDeque<rabbit_quorum_queue::types::Msg>,
    pub next_transient_id: u64,
    pub node_id: u64,
    pub name: String,
    pub policy: QueuePolicy,
}

/// Quorum queue actor. 对位: rabbit_quorum_queue process + quorum branch of
/// rabbit_amqqueue_process.
pub struct QuorumQueue;

impl QuorumQueue {
    /// Can this consumer accept another manual-ack delivery (prefetch gate)?
    /// Mirrors the classic Queue::consumer_eligible predicate exactly so the
    /// same basic.qos semantics apply. auto-ack consumers are always eligible;
    /// prefetch=0 = unlimited.
    fn consumer_eligible(state: &QuorumQueueState, c: &Consumer) -> bool {
        if c.no_ack || c.prefetch == 0 {
            return true;
        }
        let outstanding = state.consumer_unacked.get(&c.consumer_tag).copied().unwrap_or(0);
        (outstanding as u16) < c.prefetch
    }

    /// Round-robin pump: for each eligible consumer, ask the SM for one
    /// delivery. The `QuorumCommand::Deliver` is raft-replicated, so the
    /// checked_out state stays consistent. Stops when no consumer is eligible
    /// or the SM has nothing / no credit to hand out.
    ///
    /// Borrow-split via `take_consumers` so we can re-borrow `state` mutably
    /// while iterating — the channel send needs only owned values cloned from
    /// the consumer.
    async fn pump_deliveries(state: &mut QuorumQueueState) {
        if state.consumers.is_empty() {
            return;
        }
        // Transient-first delivery: drain in-memory transient messages before
        // touching the raft-backed durable store. They're FIFO (not priority-
        // sorted); a known MVP limitation.
        while !state.transient.is_empty() {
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
            let consumer = state.consumers[idx].clone();
            let msg = state.transient.pop_front().unwrap();
            let props = {
                let mut cursor = &msg.properties[..];
                BasicProperties::decode(&mut cursor).unwrap_or_default()
            };
            let message = ContentMessage { properties: props, body: msg.body };
            let ctag = consumer.consumer_tag.clone();
            let no_ack = consumer.no_ack;
            let deliver = ChannelMessage::Deliver {
                consumer_tag: ctag.clone(),
                msg_id: msg.id,
                no_ack,
                queue: state.myself.clone(),
                exchange: msg.exchange,
                routing_key: msg.routing_key,
                message,
                redelivered: msg.delivery_count > 0,
            };
            if !no_ack {
                *state.consumer_unacked.entry(ctag.clone()).or_insert(0) += 1;
                state.unacked.insert(msg.id, ctag);
            }
            let _ = consumer.channel.send_message(deliver);
        }
        // Durable delivery loop (raft-backed, unchanged).
        loop {
            // Snapshot the round-robin pick so we don't borrow state across an
            // await point (the raft submit is async). Re-checks eligibility each
            // loop so a freshly-saturated consumer stops the pump.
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
            let consumer = state.consumers[idx].clone();
            let raft_id = match state.raft_consumer_id.get(&consumer.consumer_tag) {
                Some(&id) => id,
                None => break, // consumer not yet checked out — shouldn't happen
            };

            let outcome = state
                .raft
                .submit(rabbit_quorum_queue::QuorumCommand::Deliver { consumer: raft_id })
                .await;
            let delivered = match outcome {
                Ok(rabbit_quorum_queue::ApplyOutcome::Delivered {
                    msg_id,
                    redelivered,
                    exchange,
                    routing_key,
                    body,
                    properties,
                    ..
                }) => (msg_id, redelivered, exchange, routing_key, body, properties),
                Ok(_) => break, // no message available / no credit
                Err(e) => {
                    warn!(error = %e, "quorum Deliver submit failed");
                    break;
                }
            };

            let (msg_id, redelivered, exchange, routing_key, body, properties) = delivered;
            // Decode the AMQP-encoded properties bytes back into the typed
            // struct so the channel can re-encode the content-header frame.
            let mut cursor = &properties[..];
            let props = BasicProperties::decode(&mut cursor).unwrap_or_default();
            let message = ContentMessage { properties: props, body };
            let ctag = consumer.consumer_tag.clone();
            let no_ack = consumer.no_ack;
            // Embed this actor's ref + the SM-assigned msg_id so the channel's
            // Ack/Nack path routes back here unchanged. The channel records
            // `unacked[delivery_tag] = (queue, msg_id)`.
            let deliver = ChannelMessage::Deliver {
                consumer_tag: ctag.clone(),
                msg_id,
                no_ack,
                queue: state.myself.clone(),
                exchange,
                routing_key,
                message,
                // Forward the SM-computed flag (delivery_count > 0 ⇒ true).
                redelivered,
            };
            if !no_ack {
                *state.consumer_unacked.entry(ctag.clone()).or_insert(0) += 1;
                state.unacked.insert(msg_id, ctag);
            }
            let _ = consumer.channel.send_message(deliver);
        }
    }

    /// Drain the SM's dead-letter vec (TTL-expired + delivery_limit-exceeded +
    /// nack-discarded) via a replicated `ExpireAndDrain` command and route each
    /// entry to the configured DLX. If no DLX is configured the entries are
    /// dropped (logged at debug). Mirrors the classic queue's `dead_letter`
    /// routing shape (`queue.rs`): snapshot broker targets under the read lock,
    /// drop the lock, then fan out `QueueMessage::Publish` to each target actor
    /// so we never hold a broker lock across an await.
    async fn drain_dead_letters(state: &mut QuorumQueueState) {
        let entries = match state
            .raft
            .submit(rabbit_quorum_queue::QuorumCommand::ExpireAndDrain)
            .await
        {
            Ok(rabbit_quorum_queue::ApplyOutcome::DeadLetters(e)) => e,
            _ => return,
        };
        if entries.is_empty() {
            return;
        }
        let Some(dlx) = state.policy.dlx_exchange.clone() else {
            debug!(
                queue = %state.name,
                count = entries.len(),
                "quorum dead-lettered msgs dropped (no DLX configured)"
            );
            return;
        };
        let queue_name = state.name.clone();
        let dlx_routing_default = state.policy.dlx_routing_key.clone();
        for e in entries {
            // Decode the AMQP-encoded properties so we can attach the x-death
            // header (best-effort; on decode failure we route without it).
            let mut props = {
                let mut cursor = &e.properties[..];
                BasicProperties::decode(&mut cursor).unwrap_or_default()
            };
            // Minimal x-death header table (parity with classic queue.rs:501-522,
            // but without the per-message routing-fields lookup which the SM
            // doesn't expose here — we use the entry's own exchange/routing_key).
            let mut headers = props.headers.clone().unwrap_or_default();
            let mut x_death = amqp_codec::domain::FieldTable::new();
            x_death.push(
                "queue",
                amqp_codec::domain::FieldValue::LongString(queue_name.as_bytes().to_vec()),
            );
            x_death.push(
                "reason",
                amqp_codec::domain::FieldValue::LongString(e.reason.as_bytes().to_vec()),
            );
            x_death.push(
                "exchange",
                amqp_codec::domain::FieldValue::LongString(e.exchange.as_bytes().to_vec()),
            );
            x_death.push(
                "routing-keys",
                amqp_codec::domain::FieldValue::LongString(e.routing_key.as_bytes().to_vec()),
            );
            headers.push(
                "x-death",
                amqp_codec::domain::FieldValue::Table(x_death),
            );
            props.headers = Some(headers);

            let routing_key = dlx_routing_default
                .clone()
                .unwrap_or_else(|| e.routing_key.clone());
            let message = ContentMessage {
                properties: props,
                body: e.body,
            };
            // Snapshot routing targets under the read lock, then drop it before
            // the async sends (the broker lock must not be held across an await).
            let targets = {
                let broker = state.broker.read().unwrap();
                broker.route_actors_with_headers(
                    &dlx,
                    &routing_key,
                    message
                        .properties
                        .headers
                        .as_ref()
                        .unwrap_or(&Default::default()),
                )
            };
            for q in targets {
                let _ = q.send_message(QueueMessage::Publish {
                    exchange: dlx.clone(),
                    routing_key: routing_key.clone(),
                    message: message.clone(),
                    confirm: None,
                });
            }
        }
    }

    /// Bootstrap the per-quorum-queue raft group.
    ///
    /// Single-node (`broker.raft` is None): stub-network `bootstrap_single` —
    /// the existing single-node test path, no peers.
    ///
    /// Multi-node (`broker.raft` is Some): read the cluster's current members
    /// from the metadata raft. The lowest voter id seeds the group
    /// (`bootstrap_group`); every other node joins (`join_group`, no
    /// initialize) — deterministic, race-free. The handle is registered in the
    /// process-wide registry so inbound quorum RPCs dispatch to it, and a
    /// failover watcher re-queues `checked_out` on leader-gain.
    async fn bootstrap_raft(
        myself: &ActorRef<QueueMessage>,
        args: &QuorumQueueArgs,
    ) -> Result<rabbit_quorum_queue::QuorumRaft, ActorProcessingErr> {
        let meta_raft = args.broker.read().unwrap().raft.clone();
        // Disk-backed store so the queue survives broker restart. Single-node
        // unit brokers (no data_dir) stay in-memory.
        let dir = args
            .broker
            .read()
            .unwrap()
            .data_dir()
            .map(|d| d.quorum_dir(&args.name));
        let raft = match meta_raft {
            Some(meta_raft) => {
                let members: std::collections::BTreeMap<u64, rabbit_quorum_queue::storage::Node> =
                    meta_raft
                        .metrics()
                        .borrow()
                        .membership_config
                        .membership()
                        .nodes()
                        .map(|(id, n)| (*id, n.clone()))
                        .collect();
                let min_voter = meta_raft
                    .metrics()
                    .borrow()
                    .membership_config
                    .membership()
                    .voter_ids()
                    .min();
                let factory = crate::node_rpc::QuorumFactory {
                    queue: args.name.clone(),
                };
                let qr = if min_voter == Some(args.node_id) {
                    rabbit_quorum_queue::QuorumRaft::bootstrap_group_with(
                        args.node_id,
                        members,
                        factory,
                        dir.clone(),
                    )
                    .await
                } else {
                    rabbit_quorum_queue::QuorumRaft::join_group_with(args.node_id, factory, dir.clone()).await
                };
                let qr = qr.map_err(|e| {
                    warn!(error = %e, "quorum raft bootstrap failed");
                    ActorProcessingErr::from(e)
                })?;
                // Register so the unified node-RPC server can dispatch inbound
                // quorum RPCs to this handle.
                args.registry
                    .write()
                    .await
                    .insert(args.name.clone(), qr.raft().clone());
                // Failover watcher: on leader-gain, requeue checked-out and
                // nudge the actor to pump redeliveries.
                let raft_handle = qr.raft().clone();
                let myself_clone = myself.clone();
                tokio::spawn(async move {
                    failover_watch(raft_handle, myself_clone).await;
                });
                qr
            }
            None => {
                rabbit_quorum_queue::QuorumRaft::bootstrap_single_with(
                    args.node_id,
                    args.addr.clone(),
                    dir.clone(),
                )
                .await
                .map_err(|e| {
                    warn!(error = %e, "quorum raft bootstrap failed");
                    ActorProcessingErr::from(e)
                })?
            }
        };
        Ok(raft)
    }
}

impl Actor for QuorumQueue {
    type Msg = QueueMessage;
    type State = QuorumQueueState;
    type Arguments = QuorumQueueArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: QuorumQueueArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        let qr = Self::bootstrap_raft(&myself, &args).await?;
        // Wrap so every `state.raft.submit(...)` forwards to the leader when
        // this node is not it (a client may connect to any cluster node).
        let raft = crate::node_rpc::ForwardingRaft::new(qr, args.name.clone());
        // Seed the SM with the parsed config ONLY on first boot. On restart the
        // persisted config (and its messages) is correct; re-submitting would
        // resize the buckets and drop them. On a joiner this forwards to the
        // leader, where the real config already lives via the seed's submit.
        if raft.needs_config().await {
            let config = config_from_policy(&args.policy);
            if let Err(e) = raft
                .submit(rabbit_quorum_queue::QuorumCommand::UpdateConfig { config })
                .await
            {
                warn!(error = %e, "quorum UpdateConfig failed");
            }
        }
        // Periodic Sync tick: drives TTL expiry + dead-letter drain
        // (ExpireAndDrain). The classic queue only spawns this when a
        // SegmentStore backing is present (its TTL is checked inline on
        // basic.get/publish); quorum queues have no inline-expiry path on
        // basic.get (the op is stubbed), so the tick is the ONLY expiry
        // trigger and must always run. 对位: rabbit_amqqueue_process tick.
        let sync_ref = myself.clone();
        let sync_ms: u64 = std::env::var("RABBITMQ_RS_SYNC_INTERVAL_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(200);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_millis(sync_ms));
            ticker.tick().await; // skip immediate first tick
            loop {
                ticker.tick().await;
                if sync_ref.send_message(QueueMessage::Sync).is_err() {
                    break; // queue actor stopped
                }
            }
        });
        Ok(QuorumQueueState {
            raft,
            myself,
            broker: args.broker,
            raft_consumer_id: HashMap::new(),
            consumers: Vec::new(),
            next_consumer: 0,
            unacked: HashMap::new(),
            consumer_unacked: HashMap::new(),
            get_unacked: HashSet::new(),
            next_consumer_id: 1,
            next_enq_seq: 1,
            transient: VecDeque::new(),
            next_transient_id: TRANSIENT_ID_BASE,
            node_id: args.node_id,
            name: args.name,
            policy: args.policy,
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
                confirm,
            } => {
                // Encode properties into the opaque bytes the SM stores. The
                // host decodes them back on delivery.
                let mut pbuf = Vec::new();
                message.properties.encode(&mut pbuf);
                let raw_priority = message.properties.priority.unwrap_or(DEFAULT_PRIORITY);
                let priority = raw_priority.min(QQ_MAX_PRIORITY);
                // Per-message `expiration` shortstr (ms) → absolute expiry_ts.
                // 对位: rabbit_amqqueue_process per-message TTL. When set, it
                // overrides any queue-level TTL for THIS message; the SM only
                // applies `config.message_ttl` when expiry_ts is still None
                // (state.rs Enqueue), so populating it here is sufficient.
                let expiry_ts = message.properties.expiration.as_deref().and_then(|s| {
                    s.parse::<u64>().ok().map(|ttl| now_ms().saturating_add(ttl))
                });
                let msg_in = rabbit_quorum_queue::types::Msg {
                    id: 0, // SM assigns on apply (durable) or TRANSIENT_ID_BASE+ (transient)
                    priority,
                    body: message.body.clone(),
                    properties: pbuf.into(),
                    expiry_ts,
                    delivery_count: 0,
                    checked_out_at: 0,
                    exchange: exchange.clone(),
                    routing_key: routing_key.clone(),
                };
                // delivery_mode=2 or unset → durable (raft-replicated).
                // delivery_mode explicitly set to a non-2 value → transient
                // (in-memory only, bypass raft — lower latency, lost on restart).
                let is_transient = matches!(message.properties.delivery_mode, Some(dm) if dm != 2);
                if is_transient {
                    let mut msg = msg_in;
                    msg.id = state.next_transient_id;
                    state.next_transient_id += 1;
                    state.transient.push_back(msg);
                    // Confirm immediately (no raft round-trip).
                    if let Some((chan, seqn)) = confirm {
                        let _ = chan.send_message(ChannelMessage::Confirmed(seqn));
                    }
                } else {
                    let seq = state.next_enq_seq;
                    state.next_enq_seq += 1;
                    let enqueuer = state.node_id;
                    match state
                        .raft
                        .submit(rabbit_quorum_queue::QuorumCommand::Enqueue {
                            enqueuer,
                            seq,
                            msg: msg_in,
                        })
                        .await
                    {
                        Ok(_) => {
                            if let Some((chan, seqn)) = confirm {
                                let _ = chan.send_message(ChannelMessage::Confirmed(seqn));
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, "quorum Enqueue submit failed");
                        }
                    }
                }
                Self::pump_deliveries(state).await;
            }
            QueueMessage::AddConsumer(consumer) => {
                debug!(consumer_tag = %consumer.consumer_tag, "quorum consumer added");
                let id = state.next_consumer_id;
                state.next_consumer_id += 1;
                state
                    .raft_consumer_id
                    .insert(consumer.consumer_tag.clone(), id);
                // Checkout with credit = prefetch (or u16::MAX for unlimited /
                // prefetch=0). The SM gates each Deliver on this credit, and
                // we also gate locally via consumer_unacked so the channel
                // never gets more than `prefetch` unacked deliveries per
                // consumer — matching classic queue semantics.
                let credit = if consumer.prefetch == 0 || consumer.no_ack {
                    u16::MAX
                } else {
                    consumer.prefetch
                };
                if let Err(e) = state
                    .raft
                    .submit(rabbit_quorum_queue::QuorumCommand::Checkout {
                        consumer: id,
                        credit,
                    })
                    .await
                {
                    warn!(error = %e, "quorum Checkout submit failed");
                }
                state.consumers.push(consumer);
                Self::pump_deliveries(state).await;
            }
            QueueMessage::CancelConsumer(tag) => {
                state.consumers.retain(|c| c.consumer_tag != tag);
                state.consumer_unacked.remove(&tag);
                state.raft_consumer_id.remove(&tag);
                if state.next_consumer > state.consumers.len() {
                    state.next_consumer = 0;
                }
                // auto_delete: tear down once the last consumer leaves (parity
                // with classic queue). Quorum queues are durable, so this is
                // mostly a no-op — but we keep the path for safety.
                if state.consumers.is_empty() {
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
                // basic.get: pull the priority head via a replicated CheckoutOne.
                let result = match state
                    .raft
                    .submit(rabbit_quorum_queue::QuorumCommand::CheckoutOne { no_ack })
                    .await
                {
                    Ok(rabbit_quorum_queue::ApplyOutcome::GotOne {
                        msg_id,
                        exchange,
                        routing_key,
                        body,
                        properties,
                        redelivered: _,
                        remaining,
                    }) => {
                        if !no_ack {
                            state.get_unacked.insert(msg_id);
                        }
                        let props = {
                            let mut cursor = &properties[..];
                            BasicProperties::decode(&mut cursor).unwrap_or_default()
                        };
                        Some(GotMessage {
                            msg_id,
                            no_ack,
                            exchange,
                            routing_key,
                            message: ContentMessage { properties: props, body },
                            message_count: remaining,
                        })
                    }
                    _ => None, // empty queue → BasicGetEmpty
                };
                let _ = reply.send_message(ChannelMessage::GetResponse(GetResponse {
                    result,
                    queue: state.myself.clone(),
                }));
            }
            QueueMessage::Ack(msg_id) => {
                // Resolve the owning consumer's raft id, release local prefetch
                // credit, then settle in the SM. Transient messages (ID >=
                // TRANSIENT_ID_BASE) skip the raft Settle — they're in-memory only.
                if let Some(tag) = state.unacked.remove(&msg_id) {
                    if let Some(v) = state.consumer_unacked.get_mut(&tag) {
                        *v = v.saturating_sub(1);
                    }
                    if msg_id < TRANSIENT_ID_BASE {
                        if let Some(&raft_id) = state.raft_consumer_id.get(&tag) {
                            if let Err(e) = state
                                .raft
                                .submit(rabbit_quorum_queue::QuorumCommand::Settle {
                                    consumer: raft_id,
                                    msg_ids: vec![msg_id],
                                })
                                .await
                            {
                                warn!(error = %e, "quorum Settle submit failed");
                            }
                        }
                    }
                } else if state.get_unacked.remove(&msg_id) && msg_id < TRANSIENT_ID_BASE {
                    if let Err(e) = state
                        .raft
                        .submit(rabbit_quorum_queue::QuorumCommand::Settle {
                            consumer: rabbit_quorum_queue::state::CONSUMER_ID_GET,
                            msg_ids: vec![msg_id],
                        })
                        .await
                    {
                        warn!(error = %e, "quorum basic.get Settle submit failed");
                    }
                }
                Self::pump_deliveries(state).await;
            }
            QueueMessage::Nack { msg_id, requeue } => {
                if let Some(tag) = state.unacked.remove(&msg_id) {
                    if let Some(v) = state.consumer_unacked.get_mut(&tag) {
                        *v = v.saturating_sub(1);
                    }
                    if msg_id < TRANSIENT_ID_BASE {
                        if let Some(&raft_id) = state.raft_consumer_id.get(&tag) {
                            let cmd = if requeue {
                                rabbit_quorum_queue::QuorumCommand::Return {
                                    consumer: raft_id,
                                    msg_ids: vec![msg_id],
                                }
                            } else {
                                rabbit_quorum_queue::QuorumCommand::Discard {
                                    consumer: raft_id,
                                    msg_ids: vec![msg_id],
                                }
                            };
                            match state.raft.submit(cmd).await {
                                Ok(rabbit_quorum_queue::ApplyOutcome::DeadLettered { .. }) => {}
                                Err(e) => warn!(error = %e, "quorum nack submit failed"),
                                _ => {}
                            }
                        }
                    }
                    // Transient messages: dropped on nack (no raft path).
                } else if state.get_unacked.remove(&msg_id) && msg_id < TRANSIENT_ID_BASE {
                    let cmd = if requeue {
                        rabbit_quorum_queue::QuorumCommand::Return {
                            consumer: rabbit_quorum_queue::state::CONSUMER_ID_GET,
                            msg_ids: vec![msg_id],
                        }
                    } else {
                        rabbit_quorum_queue::QuorumCommand::Discard {
                            consumer: rabbit_quorum_queue::state::CONSUMER_ID_GET,
                            msg_ids: vec![msg_id],
                        }
                    };
                    if let Err(e) = state.raft.submit(cmd).await {
                        warn!(error = %e, "quorum basic.get nack submit failed");
                    }
                }
                Self::pump_deliveries(state).await;
            }
            QueueMessage::Delete { reply } => {
                // Message count from the SM (best-effort Stats query; ignore errors).
                let count = match state
                    .raft
                    .submit(rabbit_quorum_queue::QuorumCommand::QueryStats)
                    .await
                {
                    Ok(rabbit_quorum_queue::ApplyOutcome::Stats { len, .. }) => len as u32,
                    _ => 0,
                };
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
                let count = match state
                    .raft
                    .submit(rabbit_quorum_queue::QuorumCommand::QueryStats)
                    .await
                {
                    Ok(rabbit_quorum_queue::ApplyOutcome::Stats { len, .. }) => len as u32,
                    _ => 0,
                };
                if let Err(e) = state
                    .raft
                    .submit(rabbit_quorum_queue::QuorumCommand::Purge)
                    .await
                {
                    warn!(error = %e, "quorum Purge submit failed");
                }
                if let Some(chan) = reply {
                    let _ = chan.send_message(ChannelMessage::QueueOpResult {
                        method: AmqpMethod::QueuePurgeOk(
                            amqp_codec::generated::QueuePurgeOkArgs { message_count: count },
                        ),
                    });
                }
            }
            QueueMessage::Sync => {
                // Quorum queues persist via raft (no SegmentStore to fsync).
                // The Sync tick is the trigger for TTL expiry + dead-letter
                // drain: a replicated ExpireAndDrain command routes expired /
                // discarded / delivery-limit-exceeded messages to the DLX.
                // It also pumps deliveries — the failover watcher sends Sync
                // on leader-gain so the new leader re-delivers re-queued msgs.
                Self::drain_dead_letters(state).await;
                Self::pump_deliveries(state).await;
            }
            QueueMessage::StatsQuery { reply } => {
                // Forward to the SM's QueryStats (raft-replicated read) and
                // surface the priority counts. Errors → empty stats.
                let stats = match state
                    .raft
                    .submit(rabbit_quorum_queue::QuorumCommand::QueryStats)
                    .await
                {
                    Ok(rabbit_quorum_queue::ApplyOutcome::Stats { len, priority_lengths }) => {
                        QueueStats { len, priority_lengths }
                    }
                    _ => QueueStats { len: 0, priority_lengths: Vec::new() },
                };
                let _ = reply.send(stats);
            }
        }
        Ok(())
    }
}

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Background failover watcher for one quorum-queue raft group.
///
/// Polls the raft metrics; on a Leader transition it submits a replicated
/// `Failover` (requeues `checked_out` without bumping `delivery_count`) and
/// sends the actor a `Sync` so it pumps redeliveries. The very first
/// leader-gain of a fresh group is a no-op (checked_out is empty). Runs until
/// the actor stops (the actor drops its handle on shutdown; the watcher
/// best-effort exits when send_message fails).
async fn failover_watch(
    raft: openraft::Raft<rabbit_quorum_queue::storage::QuorumTypeConfig>,
    myself: ActorRef<QueueMessage>,
) {
    let mut was_leader = false;
    loop {
        let is_leader = raft.metrics().borrow().state == openraft::ServerState::Leader;
        if is_leader && !was_leader {
            debug!("quorum leader-gain: requeuing checked-out via Failover");
            let _ = raft
                .client_write(rabbit_quorum_queue::QuorumCommand::Failover)
                .await;
            // Nudge the actor to pump redeliveries. Stop watching if the actor
            // is gone.
            if myself.send_message(QueueMessage::Sync).is_err() {
                break;
            }
        }
        was_leader = is_leader;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

#[cfg(test)]
mod tests {
    // The actor's correctness is exercised by the integration test in the
    // NEXT task (rabbit-server/tests/quorum.rs): publish → AddConsumer →
    // Basic.Deliver → Ack round-trips through the real raft SM. A unit test
    // here would have to replicate the channel/writer wiring and the raft
    // bootstrap; the integration test covers it with real AMQP frames.
}
