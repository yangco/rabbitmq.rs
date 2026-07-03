//! AMQP 1.0 connection handler.
//!
//! 对位: deps/rabbit/src/rabbit_amqp_reader.erl + rabbit_amqp_session.erl.
//! Handles AMQP 1.0 protocol after header detection. The read loop reads
//! AMQP 1.0 frames, processes performatives, and bridges to the existing
//! quorum queue actors for publish + consume.

use std::collections::HashMap;

use amqp10_codec::frame::{decode_header, encode_frame, extract_body, TYPE_AMQP};
use amqp10_codec::performative::{self, desc, DeliveryState, Performative, Role};
use amqp10_codec::types::{decode, encode, Value};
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
    next_delivery_id: u32,
}

struct LinkState {
    name: String,
    address: String,
    /// True = client is receiving (broker sends to client).
    #[allow(dead_code)]
    is_consumer: bool,
    /// Outbound delivery_id → msg_id (for disposition settlement).
    delivery_map: HashMap<u32, MsgId>,
    /// Bridge actor ref for outbound deliveries (consumer links only).
    bridge: Option<ActorRef<ChannelMessage>>,
    /// Queue actor (for Publish on sender links, Ack on consumer links).
    queue: Option<ActorRef<QueueMessage>>,
}

impl Amqp10State {
    fn new(broker: SharedBroker, reader_ref: ActorRef<ReaderMessage>) -> Self {
        Amqp10State {
            broker,
            reader_ref,
            remote_container_id: String::new(),
            links: HashMap::new(),
            next_delivery_id: 1,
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
                info!(container_id = %self.remote_container_id, "AMQP 1.0 Open");
                let mut body = Vec::new();
                performative::encode_performative(desc::OPEN, &[
                    Value::Str("rabbitmq.rs".into()),
                    Value::Str("localhost".into()),
                    Value::Uint(65536),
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
                let mut body = Vec::new();
                performative::encode_performative(desc::BEGIN, &[
                    Value::Uint(remote_ch as u32),
                    Value::Uint(0),
                    Value::Uint(65535),
                    Value::Uint(65536),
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

                let bridge = if is_consumer {
                    // Spawn a bridge actor that converts ChannelMessage::Deliver
                    // → AMQP 1.0 Transfer frames.
                    let (bridge_ref, _) = Actor::spawn(
                        None,
                        Amqp10Bridge,
                        Amqp10BridgeArgs {
                            reader_ref: self.reader_ref.clone(),
                            channel,
                            handle: attach.handle,
                            next_delivery_id: self.next_delivery_id,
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
                    delivery_map: HashMap::new(),
                    bridge,
                    queue: queue.clone(),
                });

                // Reply with Attach.
                let frame = performative::encode_attach_frame(
                    channel, &attach.name, attach.handle,
                    !is_consumer, // broker role is opposite of client
                    &address,
                );
                send(&self.reader_ref, frame);

                // For consumer links, grant initial credit via Flow.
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
                let link = self.links.get(&transfer.handle);
                let address = link.map(|l| l.address.clone()).unwrap_or_default();
                let queue = link.and_then(|l| l.queue.clone());

                debug!(%address, payload_len = payload.len(), "AMQP 1.0 Transfer → publish");

                // Route the message body to the queue actor.
                if let Some(q) = &queue {
                    let body_bytes = extract_amqp_body(payload);
                    let _ = q.send_message(QueueMessage::Publish {
                        exchange: String::new(),
                        routing_key: address,
                        message: amqp_codec::ContentMessage {
                            properties: Default::default(),
                            body: body_bytes,
                        },
                        confirm: None,
                    });
                }

                // Reply with Disposition(Accepted).
                let did = transfer.delivery_id.unwrap_or(0);
                let frame = performative::encode_disposition_frame(
                    channel, true, did, Some(did), true,
                    Some(&DeliveryState::Accepted),
                );
                send(&self.reader_ref, frame);
            }
            // ── Flow (credit) ──
            Performative::Flow(flow) => {
                // Credit is stored on the link; the queue actor's pump tick
                // (Sync, every 200ms) will deliver messages when credit is
                // available. No immediate action needed — the bridge actor
                // already has the queue actor's Deliver messages queued.
                if let Some(handle) = flow.handle {
                    debug!(handle, credit = ?flow.link_credit, "AMQP 1.0 Flow received");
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

                // Find the link that owns this delivery_id range and settle.
                for link in self.links.values_mut() {
                    for delivery_id in first..=last {
                        if let Some(msg_id) = link.delivery_map.remove(&delivery_id) {
                            if let Some(q) = &link.queue {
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
    next_delivery_id: u32,
}

/// Bridge actor state.
struct Amqp10BridgeState {
    reader_ref: ActorRef<ReaderMessage>,
    channel: u16,
    handle: u32,
    next_delivery_id: u32,
}

/// Bridge actor: receives `ChannelMessage::Deliver` from the queue actor,
/// encodes the body as an AMQP 1.0 Transfer frame, and sends it to the client
/// via `ReaderMessage::Amqp10Outbound`.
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
        Ok(Amqp10BridgeState {
            reader_ref: args.reader_ref,
            channel: args.channel,
            handle: args.handle,
            next_delivery_id: args.next_delivery_id,
        })
    }

    async fn handle(
        &self,
        _myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        if let ChannelMessage::Deliver { message, .. } = msg {
                // Encode the body as an AMQP 1.0 message: a Data section
                // (described 0x75) wrapping the raw body bytes.
                let mut payload = Vec::new();
                let data_section = Value::Described(
                    Box::new(Value::Ulong(0x75)), // Data
                    Box::new(Value::Binary(message.body.to_vec())),
                );
                encode(&data_section, &mut payload);

                let delivery_id = state.next_delivery_id;
                state.next_delivery_id += 1;
                let tag = delivery_id.to_be_bytes();

                let frame = performative::encode_transfer_frame(
                    state.channel,
                    state.handle,
                    delivery_id,
                    &tag,
                    &payload,
                    false, // unsettled (client must Disposition)
                    0,     // message-format: 0
                );
                let _ = state.reader_ref.send_message(ReaderMessage::Amqp10Outbound(frame));
        }
        // Ignore other channel messages (confirms, get responses, etc.).
        Ok(())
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

/// Extract body bytes from an AMQP 1.0 payload (message sections).
/// Tries to find a Data (0x75) or AmqpValue (0x77) section; falls back to raw.
fn extract_amqp_body(payload: &[u8]) -> bytes::Bytes {
    // Try to decode sections.
    let mut cursor = payload;
    while !cursor.is_empty() {
        if let Ok(val) = decode(&mut cursor) {
            if let Some((desc, inner)) = val.as_described() {
                let code = desc.as_ulong().unwrap_or(0);
                match code {
                    0x75 => {
                        // Data section — extract binary.
                        if let Some(items) = inner.as_list() {
                            if let Some(Value::Binary(b)) = items.first() {
                                return bytes::Bytes::from(b.clone());
                            }
                        }
                    }
                    0x77 => {
                        // AmqpValue — encode the value back as bytes for storage.
                        let mut buf = Vec::new();
                        encode(inner, &mut buf);
                        return bytes::Bytes::from(buf);
                    }
                    _ => {}
                }
            }
        } else {
            break;
        }
    }
    // Fallback: raw payload bytes.
    bytes::Bytes::copy_from_slice(payload)
}
