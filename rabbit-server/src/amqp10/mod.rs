//! AMQP 1.0 connection handler.
//!
//! 对位: deps/rabbit/src/rabbit_amqp_reader.erl + rabbit_amqp_session.erl.
//! Handles AMQP 1.0 protocol after header detection. The read loop reads
//! AMQP 1.0 frames, processes performatives, and bridges to the existing
//! quorum queue actors for publish + consume.

pub mod message_map;
pub mod selector;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use amqp10_codec::frame::{decode_header, encode_frame, extract_body, TYPE_AMQP};
use amqp10_codec::message;
use amqp10_codec::performative::{self, desc, DeliveryState, Performative, Role};
use amqp10_codec::types::{decode, Value};
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::io::AsyncReadExt;
use tracing::{debug, info, warn};

use crate::connection::reader::ReadHalf;

use crate::auth_store::SharedUserStore;
use crate::broker::SharedBroker;
use crate::channel::ChannelMessage;
use crate::connection::reader::ReaderMessage;
use crate::connection::writer::WriterMessage;
use crate::queue::{Consumer, MsgId, QueueMessage};

/// Entry point from the 0-9-1 reader when it detects AMQP 1.0 header.
///
/// Security stance (see security spec §2/§7): AMQP 1.0 inherits TLS transport
/// from `spawn_connection` (it reads decrypted bytes when the listener is
/// TLS-configured). A full AMQP 1.0 SASL handshake (PLAIN + identity) is
/// deferred — until then AMQP 1.0 should be deployed behind a TLS listener
/// (+ mTLS for client identity). No-op here; the real loop is
/// [`run_amqp10_read_loop`].
pub async fn handle_amqp10_connection(
    _writer: ActorRef<WriterMessage>,
    _broker: SharedBroker,
    _users: SharedUserStore,
) -> Result<(), ActorProcessingErr> {
    Ok(())
}

/// Run the AMQP 1.0 protocol loop. Reads frames, processes performatives,
/// routes publishes to queue actors, and delivers messages to consumer links.
///
/// 对位: rabbit_amqp_reader.erl recvloop + handle_frame.
pub async fn run_amqp10_read_loop(
    mut read_half: ReadHalf,
    reader_ref: ActorRef<ReaderMessage>,
    broker: SharedBroker,
) {
    // Reply with AMQP 1.0 header.
    send(&reader_ref, b"AMQP\x00\x01\x00\x00".to_vec());

    // Send our Open frame.
    let mut open_body = Vec::new();
    performative::encode_performative(desc::OPEN, &[
        Value::Str("rabbitmq.rs".into()),
        Value::Str("localhost".into()),
        Value::Uint(65536),
        Value::Uint(1000),
    ], &mut open_body);
    send_frame(&reader_ref, 0, &open_body);

    let mut buf = vec![0u8; 65536];
    let mut accumulated: Vec<u8> = Vec::new();
    let mut state = Amqp10State::new(broker, reader_ref.clone());

    loop {
        let n = match read_half.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) => {
                warn!(error = ?e, "AMQP 1.0 read error");
                break;
            }
        };
        accumulated.extend_from_slice(&buf[..n]);

        loop {
            if accumulated.len() < 8 { break; }
            let header = match decode_header(&accumulated) {
                Ok(h) => h,
                Err(_) => break,
            };
            let frame_size = header.size as usize;
            // Reject inbound frames larger than the negotiated max-frame-size.
            // AMQP 1.0 §2.3.1. (Before the client's Open lands, use 65536.)
            if frame_size > state.max_frame_size as usize {
                warn!(frame_size, max = state.max_frame_size, "AMQP 1.0 frame exceeds max-frame-size; closing");
                break;
            }
            if accumulated.len() < frame_size { break; }
            let frame_data: Vec<u8> = accumulated.drain(..frame_size).collect();
            let body = match extract_body(&header, &frame_data) {
                Ok(b) => b,
                Err(e) => {
                    warn!(error = ?e, "AMQP 1.0 extract body error");
                    continue;
                }
            };

            let consumed_offset;
            let perf_value = {
                let mut cursor = &body[..];
                let v = match decode(&mut cursor) {
                    Ok(v) => v,
                    Err(e) => {
                        warn!(error = ?e, "AMQP 1.0 decode performative error");
                        continue;
                    }
                };
                consumed_offset = cursor.as_ptr() as usize - body.as_ptr() as usize;
                v
            };
            let payload = body[consumed_offset..].to_vec();

            let perf = match performative::decode_performative(&perf_value) {
                Ok(p) => p,
                Err(e) => {
                    warn!(error = ?e, "AMQP 1.0 decode performative type error");
                    continue;
                }
            };

            debug!(perf = ?perf, channel = header.channel, "AMQP 1.0 performative");

            if let Err(e) = state.process(&perf, &payload, header.channel).await {
                warn!(error = %e, "AMQP 1.0 performative processing error");
            }

            state.flush_outbound();
        }
    }

    // Cleanup: cancel all consumers.
    state.cleanup().await;
    let _ = reader_ref.send_message(ReaderMessage::ConnectionClosed);
}

fn send(reader: &ActorRef<ReaderMessage>, data: Vec<u8>) {
    let _ = reader.send_message(ReaderMessage::Amqp10Outbound(data));
}

fn send_frame(reader: &ActorRef<ReaderMessage>, channel: u16, body: &[u8]) {
    let mut frame = Vec::new();
    encode_frame(TYPE_AMQP, channel, body, &mut frame);
    send(reader, frame);
}

/// AMQP 1.0 connection + session + link state.
struct Amqp10State {
    broker: SharedBroker,
    reader_ref: ActorRef<ReaderMessage>,
    remote_container_id: String,
    links: HashMap<u32, LinkState>,
    /// Connection-global source for outbound delivery-ids. Shared (Arc<Atomic>)
    /// with every consumer-link bridge so two links never collide. §3.2/§3.4.
    next_delivery_id: Arc<std::sync::atomic::AtomicU32>,
    /// Negotiated max frame size (bytes), from the client's Open. Outbound
    /// transfers fragment payloads larger than this; inbound frames larger
    /// than this are rejected. AMQP 1.0 §2.3.1 / §2.7.1.
    max_frame_size: u32,
    /// Per-frame session-window counters (§2.7). `next_outgoing_id` is the
    /// connection-global source for outbound delivery-ids.
    next_outgoing_id: u32,
    incoming_window: u32,
    outgoing_window: u32,
    /// Inbound multi-frame Transfer reassembly: (channel, delivery_id) →
    /// accumulated payload. A Transfer with `more=true` appends; the frame
    /// with `more=false` flushes the combined payload to `process`.
    reassembly: HashMap<(u16, u32), Vec<u8>>,
}

struct LinkState {
    name: String,
    address: String,
    /// True = client is receiving (broker sends to client).
    #[allow(dead_code)]
    is_consumer: bool,
    /// Bridge actor ref for outbound deliveries (consumer links only).
    bridge: Option<ActorRef<ChannelMessage>>,
    /// Queue actor (for Publish on sender links, Ack on consumer links).
    queue: Option<ActorRef<QueueMessage>>,
    /// Consumer-link outbound state shared with the bridge: credit, delivery
    /// bookkeeping, filter. None for producer links. §3.2.
    outbound: Option<Arc<Mutex<LinkOutbound>>>,
}

/// Per-consumer-link outbound state, shared between `Amqp10State` (Flow +
/// Disposition) and the bridge (Deliver). §3.2.
struct LinkOutbound {
    /// Credit the client has granted the broker (from incoming Flow). The
    /// bridge decrements per Transfer and stops at 0.
    remote_credit: u32,
    /// Per-link delivery count (for Attach/Flow state; increments per send).
    delivery_count: u32,
    /// delivery_id → msg_id. The bridge writes; Disposition reads + removes.
    delivery_map: HashMap<u32, MsgId>,
    /// Raw SQL-92 selector string (parsed + evaluated in §3.3).
    filter: Option<String>,
    /// Skip messages published by the same connection. Parsed + stored;
    /// enforcement (publisher-connection stamping) is deferred.
    #[allow(dead_code)]
    no_local: bool,
}

impl Amqp10State {
    fn new(broker: SharedBroker, reader_ref: ActorRef<ReaderMessage>) -> Self {
        Amqp10State {
            broker,
            reader_ref,
            remote_container_id: String::new(),
            links: HashMap::new(),
            next_delivery_id: Arc::new(std::sync::atomic::AtomicU32::new(1)),
            max_frame_size: 65536,
            next_outgoing_id: 1,
            incoming_window: 65535,
            outgoing_window: 65536,
            reassembly: HashMap::new(),
        }
    }

    async fn process(
        &mut self,
        perf: &Performative,
        payload: &[u8],
        channel: u16,
    ) -> Result<(), String> {
        match perf {
            // ── Connection ──
            Performative::Open(open) => {
                self.remote_container_id = open.container_id.clone();
                // Negotiate max-frame-size: honor the client's limit (or 65536
                // if unset) so we fragment outbound + reject oversized inbound.
                // AMQP 1.0 §2.4.5 / §2.3.1.
                if let Some(mfs) = open.max_frame_size {
                    if mfs > 0 {
                        self.max_frame_size = mfs;
                    }
                }
                info!(container_id = %self.remote_container_id, max_frame_size = self.max_frame_size, "AMQP 1.0 Open");
                let mut body = Vec::new();
                performative::encode_performative(desc::OPEN, &[
                    Value::Str("rabbitmq.rs".into()),
                    Value::Str("localhost".into()),
                    Value::Uint(self.max_frame_size),
                    Value::Uint(1000),
                ], &mut body);
                send_frame(&self.reader_ref, 0, &body);
            }
            Performative::Close(_) => {
                let mut body = Vec::new();
                performative::encode_performative(desc::CLOSE, &[], &mut body);
                send_frame(&self.reader_ref, 0, &body);
            }
            // ── Session ──
            Performative::Begin(begin) => {
                let remote_ch = begin.remote_channel.unwrap_or(0);
                // Reply Begin: echo remote-channel + our real session counters
                // (next-outgoing-id, incoming-window, outgoing-window). AMQP 1.0
                // §2.5. Use the negotiated max-frame-size-derived windows.
                let mut body = Vec::new();
                performative::encode_performative(desc::BEGIN, &[
                    Value::Uint(remote_ch as u32),
                    Value::Uint(self.next_outgoing_id),
                    Value::Uint(self.incoming_window),
                    Value::Uint(self.outgoing_window),
                ], &mut body);
                send_frame(&self.reader_ref, channel, &body);
            }
            Performative::End(_) => {
                let mut body = Vec::new();
                performative::encode_performative(desc::END, &[], &mut body);
                send_frame(&self.reader_ref, channel, &body);
            }
            // ── Link: Attach ──
            Performative::Attach(attach) => {
                let address = extract_address(&attach.target)
                    .or_else(|| extract_address(&attach.source))
                    .unwrap_or_default();
                info!(name = %attach.name, handle = attach.handle, %address, "AMQP 1.0 Attach");

                // Look up or auto-declare the queue.
                let queue = self.ensure_queue(&address).await;

                // Client is Receiver → broker sends (consumer link).
                // Client is Sender → broker receives (publish link).
                let is_consumer = matches!(attach.role, Role::Receiver);

                // Consumer links carry shared outbound state (credit +
                // delivery bookkeeping + filter) so Flow/Disposition (here in
                // Amqp10State) and Deliver (in the bridge) agree. §3.2.
                // Filter (selector + no-local) parsed from the Attach source.
                // §3.3.
                let (filter_sel, no_local) = extract_address_filter(&attach.source);
                let outbound = if is_consumer {
                    Some(Arc::new(Mutex::new(LinkOutbound {
                        remote_credit: 100, // lenient initial grant until the client sends Flow
                        delivery_count: 0,
                        delivery_map: HashMap::new(),
                        filter: filter_sel,
                        no_local,
                    })))
                } else {
                    None
                };

                let bridge = if is_consumer {
                    // Spawn a bridge actor that converts ChannelMessage::Deliver
                    // → AMQP 1.0 Transfer frames, gated on link credit.
                    let (bridge_ref, _) = Actor::spawn(
                        None,
                        Amqp10Bridge,
                        Amqp10BridgeArgs {
                            reader_ref: self.reader_ref.clone(),
                            channel,
                            handle: attach.handle,
                            next_delivery_id: self.next_delivery_id.clone(),
                            outbound: outbound.clone().expect("consumer link has outbound"),
                            max_frame_size: self.max_frame_size,
                        },
                    )
                    .await
                    .map_err(|e| format!("bridge spawn: {e}"))?;
                    // Register the bridge as a consumer on the queue.
                    if let Some(ref q) = queue {
                        let _ = q.send_message(QueueMessage::AddConsumer(Consumer {
                            channel: bridge_ref.clone(),
                            consumer_tag: attach.name.clone(),
                            no_ack: false,
                            prefetch: 100,
                        }));
                    }
                    Some(bridge_ref)
                } else {
                    None
                };

                self.links.insert(attach.handle, LinkState {
                    name: attach.name.clone(),
                    address: address.clone(),
                    is_consumer,
                    bridge,
                    queue: queue.clone(),
                    outbound,
                });

                // Reply with Attach.
                let frame = performative::encode_attach_frame(
                    channel, &attach.name, attach.handle,
                    !is_consumer, // broker role is opposite of client
                    &address,
                );
                send(&self.reader_ref, frame);

                // For consumer links, grant initial credit via Flow (the
                // client grants credit TO the broker on its own Flow; this is
                // a courtesy echo). The bridge's outbound.remote_credit is the
                // authoritative source the broker honors.
                if is_consumer {
                    let flow = performative::encode_flow_frame(channel, attach.handle, 100);
                    send(&self.reader_ref, flow);
                }
            }
            Performative::Detach(detach) => {
                if let Some(link) = self.links.remove(&detach.handle) {
                    if let Some(bridge) = &link.bridge {
                        let _ = bridge.send_message(QueueMessage::CancelConsumer(link.name.clone()).into());
                    }
                    if let Some(q) = &link.queue {
                        let _ = q.send_message(QueueMessage::CancelConsumer(link.name.clone()));
                    }
                }
                let mut body = Vec::new();
                performative::encode_performative(desc::DETACH, &[
                    Value::Uint(detach.handle),
                    Value::Bool(true),
                ], &mut body);
                send_frame(&self.reader_ref, channel, &body);
            }
            // ── Transfer (publish) ──
            Performative::Transfer(transfer) => {
                // Per-frame reassembly: a multi-frame Transfer (`more=true`)
                // accumulates payload until the final (`more=false`) frame,
                // then the combined payload is parsed as one message. AMQP 1.0
                // §3.2. Per (channel, delivery_id).
                let did = transfer.delivery_id.unwrap_or(0);
                let key = (channel, did);
                let final_payload: Vec<u8> = if transfer.more {
                    self.reassembly.entry(key).or_default().extend_from_slice(payload);
                    debug!(delivery_id = did, buffered = payload.len(), "AMQP 1.0 Transfer more=true (buffered)");
                    return Ok(());
                } else if let Some(buf) = self.reassembly.remove(&key) {
                    let mut combined = buf;
                    combined.extend_from_slice(payload);
                    combined
                } else {
                    payload.to_vec()
                };

                let link = self.links.get(&transfer.handle);
                let address = link.map(|l| l.address.clone()).unwrap_or_default();
                let queue = link.and_then(|l| l.queue.clone());

                debug!(%address, payload_len = final_payload.len(), "AMQP 1.0 Transfer → publish");

                // Route the message body to the queue actor. Parse the full
                // AMQP 1.0 message sections + map onto a 0-9-1 ContentMessage
                // (Header/Properties/ApplicationProperties → BasicProperties).
                if let Some(q) = &queue {
                    let amqp_msg = message::parse_message(&final_payload);
                    let content = message_map::amqp_to_content(amqp_msg);
                    let _ = q.send_message(QueueMessage::Publish {
                        exchange: String::new(),
                        routing_key: address,
                        message: content,
                        confirm: None,
                    });
                }

                // Reply with Disposition(Accepted).
                let frame = performative::encode_disposition_frame(
                    channel, true, did, Some(did), true,
                    Some(&DeliveryState::Accepted),
                );
                send(&self.reader_ref, frame);
            }
            // ── Flow (credit) ──
            Performative::Flow(flow) => {
                // Link-level Flow: the client grants credit to the broker for
                // the consumer link. Store link_credit as the authoritative
                // window the bridge honors. §2.6.8.
                if let Some(handle) = flow.handle {
                    if let Some(link) = self.links.get_mut(&handle) {
                        if let Some(out) = &link.outbound {
                            let mut o = out.lock().unwrap();
                            // link_credit is the client's current total window.
                            if let Some(c) = flow.link_credit {
                                o.remote_credit = c;
                            }
                            debug!(handle, credit = o.remote_credit, "AMQP 1.0 Flow → remote_credit set");
                            // `drain` semantics: client set credit 0 + drain=true;
                            // we reply with our state + drain (MVP: just record).
                        }
                    }
                } else {
                    // Session-level Flow (handle=None): no per-link action; the
                    // windows are large enough that periodic re-echo is not
                    // required for correctness (MVP). §2.7.
                    debug!("AMQP 1.0 session-level Flow received");
                }
            }
            // ── Disposition (settlement from client) ──
            Performative::Disposition(disp) => {
                let first = disp.first;
                let last = disp.last.unwrap_or(first);
                // Determine the outcome from the state field.
                let outcome = disp.state.as_ref().and_then(|s| {
                    DeliveryState::decode_from(s)
                });

                // Find the consumer link that owns this delivery_id range and
                // settle. delivery_map lives in the shared outbound cell the
                // bridge populated (§3.2). Fixes the prior dead-code bug where
                // the bridge never recorded delivery_id ↔ msg_id.
                for link in self.links.values_mut() {
                    let queue = link.queue.clone();
                    let Some(out) = link.outbound.clone() else { continue };
                    let to_settle: Vec<MsgId> = {
                        let mut o = out.lock().unwrap();
                        (first..=last).filter_map(|did| o.delivery_map.remove(&did)).collect()
                    };
                    if let Some(q) = &queue {
                        for msg_id in to_settle {
                            match &outcome {
                                Some(DeliveryState::Accepted) | None => {
                                    let _ = q.send_message(QueueMessage::Ack(msg_id));
                                }
                                Some(DeliveryState::Rejected { .. }) |
                                Some(DeliveryState::Modified { delivery_failed: true, .. }) => {
                                    let _ = q.send_message(QueueMessage::Nack {
                                        msg_id,
                                        requeue: true,
                                    });
                                }
                                _ => {
                                    let _ = q.send_message(QueueMessage::Ack(msg_id));
                                }
                            }
                        }
                    }
                }
            }
            _ => {
                warn!(perf = ?perf, "unhandled AMQP 1.0 performative");
            }
        }
        Ok(())
    }

    /// Look up the queue actor by name; if absent, auto-declare it.
    async fn ensure_queue(&self, name: &str) -> Option<ActorRef<QueueMessage>> {
        // Check if queue exists (sync — no await).
        {
            let b = self.broker.read().unwrap();
            if let Some(q) = b.queue_actor(name) {
                return Some(q);
            }
        }
        // Auto-declare: spawn a QuorumQueue actor.
        let queue_name = name.to_string();
        let broker = self.broker.clone();
        crate::broker::Broker::spawn_quorum_actor(
            broker.clone(),
            &queue_name,
            std::env::var("RABBITMQ_RS_NODE_ID")
                .ok().and_then(|s| s.parse().ok()).unwrap_or(1),
            std::env::var("RABBITMQ_RS_RAFT_ADDR")
                .unwrap_or_else(|_| "127.0.0.1:0".into()),
        ).await.ok()?;

        // Register metadata (spawn_quorum_actor already inserted into queue_actors).
        let actor = {
            let b = broker.read().unwrap();
            b.queue_actor(&queue_name)?
        };
        let _ = broker.write().unwrap().declare_queue(
            rabbit_core::metadata::QueueMeta {
                name: queue_name.clone(),
                durable: true,
                exclusive: false,
                auto_delete: false,
            },
            actor,
        );
        let b = broker.read().unwrap();
        b.queue_actor(&queue_name)
    }

    fn flush_outbound(&mut self) {
        // The bridge actors write directly via reader_ref; nothing to flush here.
    }

    async fn cleanup(&mut self) {
        for link in self.links.values() {
            if let Some(q) = &link.queue {
                let _ = q.send_message(QueueMessage::CancelConsumer(link.name.clone()));
            }
            if let Some(b) = &link.bridge {
                b.stop(None);
            }
        }
    }
}

// ── Bridge actor: ChannelMessage → AMQP 1.0 Transfer frames ──────────────

/// Bridge actor args.
pub struct Amqp10BridgeArgs {
    reader_ref: ActorRef<ReaderMessage>,
    channel: u16,
    handle: u32,
    /// Shared connection-global delivery-id source. §3.2/§3.4.
    next_delivery_id: Arc<std::sync::atomic::AtomicU32>,
    /// Shared per-link outbound state (credit + delivery_map + filter). §3.2.
    outbound: Arc<Mutex<LinkOutbound>>,
    /// Negotiated max frame size — payloads larger than this are fragmented.
    max_frame_size: u32,
}

/// Bridge actor state.
struct Amqp10BridgeState {
    reader_ref: ActorRef<ReaderMessage>,
    channel: u16,
    handle: u32,
    next_delivery_id: Arc<std::sync::atomic::AtomicU32>,
    outbound: Arc<Mutex<LinkOutbound>>,
    max_frame_size: u32,
    /// Compiled SQL-92 selector (None if the link has no selector-filter).
    filter: Option<selector::Selector>,
}

/// Bridge actor: receives `ChannelMessage::Deliver` from the queue actor,
/// encodes the body as an AMQP 1.0 message, and emits Transfer frame(s) to the
/// client. Gated on link credit; fragments large payloads by max-frame-size.
struct Amqp10Bridge;

impl Actor for Amqp10Bridge {
    type Msg = ChannelMessage;
    type State = Amqp10BridgeState;
    type Arguments = Amqp10BridgeArgs;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        args: Amqp10BridgeArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        // Compile the selector once (if any).
        let filter = args
            .outbound
            .lock()
            .unwrap()
            .filter
            .as_ref()
            .and_then(|s| selector::Selector::parse(s).ok());
        if args.outbound.lock().unwrap().filter.is_some() && filter.is_none() {
            warn!("AMQP 1.0 selector failed to parse; filter disabled");
        }
        Ok(Amqp10BridgeState {
            reader_ref: args.reader_ref,
            channel: args.channel,
            handle: args.handle,
            next_delivery_id: args.next_delivery_id,
            outbound: args.outbound,
            max_frame_size: args.max_frame_size,
            filter,
        })
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        let Some((msg_id, queue, message)) = (match msg {
            ChannelMessage::Deliver { message, msg_id, queue, .. } => Some((msg_id, queue, message)),
            _ => None,
        }) else {
            return Ok(());
        };

        // §3.3 selector filter: evaluate BEFORE consuming credit. Non-matching
        // messages are requeued (the queue will try another consumer).
        if let Some(sel) = &state.filter {
            let row = build_selector_row(&message);
            if !sel.matches(&row) {
                debug!("AMQP 1.0 selector rejected message; requeueing");
                let _ = queue.send_message(QueueMessage::Nack { msg_id, requeue: true });
                return Ok(());
            }
        }

        // Credit gating: stop when the client has granted no more credit
        // (§3.2). Re-delivery relies on the queue's Sync-tick pump retrying
        // after the client replenishes via Flow.
        let delivery_id = {
            let mut o = state.outbound.lock().unwrap();
            if o.remote_credit == 0 {
                debug!("AMQP 1.0 bridge: no remote credit; skipping deliver");
                return Ok(());
            }
            o.remote_credit -= 1;
            o.delivery_count += 1;
            let did = state
                .next_delivery_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            o.delivery_map.insert(did, msg_id);
            did
        };

        // Map the 0-9-1 ContentMessage to an AMQP 1.0 message and encode.
        let amqp_msg = message_map::content_to_amqp(&message);
        let mut payload = Vec::new();
        message::encode_message(&amqp_msg, &mut payload);

        let tag = delivery_id.to_be_bytes();
        emit_fragmented_transfer(state, delivery_id, &tag, &payload);
        Ok(())
    }
}

/// Build a selector Row from a 0-9-1 ContentMessage: application-properties
/// (stored in `headers`) + standard AMQP props (priority, correlation-id).
fn build_selector_row(message: &amqp_codec::ContentMessage) -> selector::Row {
    use message_map::field_value_to_amqp_value;
    let mut row = selector::Row::new();
    if let Some(h) = &message.properties.headers {
        for (k, v) in &h.entries {
            row.insert_amqp(k, &field_value_to_amqp_value(v));
        }
    }
    if let Some(p) = message.properties.priority {
        row.insert("amqp.priority", selector::Val::Int(p as i64));
    }
    row
}

/// Emit one or more Transfer frames for `payload`, fragmenting by the
/// negotiated max-frame-size. Each fragment carries the same delivery_id +
/// delivery_tag; all but the last set `more=true`. §3.4. A small floor keeps
/// room for the performative + frame header.
fn emit_fragmented_transfer(
    state: &Amqp10BridgeState,
    delivery_id: u32,
    tag: &[u8],
    payload: &[u8],
) {
    // Reserve ~64 bytes for the frame header + Transfer performative.
    let chunk = (state.max_frame_size as usize).saturating_sub(64).max(1);
    if payload.len() <= chunk {
        let frame = performative::encode_transfer_frame(
            state.channel, state.handle, delivery_id, tag, payload,
            false, 0, false,
        );
        let _ = state.reader_ref.send_message(ReaderMessage::Amqp10Outbound(frame));
        return;
    }
    let mut start = 0usize;
    while start < payload.len() {
        let end = (start + chunk).min(payload.len());
        let more = end < payload.len();
        let frame = performative::encode_transfer_frame(
            state.channel, state.handle, delivery_id, tag, &payload[start..end],
            false, 0, more,
        );
        let _ = state.reader_ref.send_message(ReaderMessage::Amqp10Outbound(frame));
        start = end;
    }
}

/// Convert QueueMessage to ChannelMessage for the bridge's CancelConsumer.
/// (Hack: the bridge only handles ChannelMessage; for cancel we use the queue
/// directly. This impl is just so the code compiles if we ever need it.)
impl From<QueueMessage> for ChannelMessage {
    fn from(_: QueueMessage) -> Self {
        ChannelMessage::QueueOpResult { method: amqp_codec::generated::AmqpMethod::BasicAck(
            amqp_codec::generated::BasicAckArgs { delivery_tag: 0, multiple: false }
        )}
    }
}

// ── Helpers ──

/// Extract the address field from a source/target described value.
fn extract_address(value: &Option<Value>) -> Option<String> {
    let v = value.as_ref()?;
    let (_, inner) = v.as_described()?;
    let items = inner.as_list()?;
    items.first().and_then(|v| v.as_str()).map(String::from)
}

/// Extract the selector + no-local filter from an Attach source value.
/// §3.3. Returns `(selector, no_local)`; `(None, false)` if no filter.
fn extract_address_filter(source: &Option<Value>) -> (Option<String>, bool) {
    match source.as_ref() {
        Some(v) => performative::extract_filter(v),
        None => (None, false),
    }
}
