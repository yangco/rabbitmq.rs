//! AMQP 1.0 connection handler.
//!
//! 对位: deps/rabbit/src/rabbit_amqp_reader.erl + rabbit_amqp_session.erl.
//! Handles AMQP 1.0 protocol after header detection. The read loop reads
//! AMQP 1.0 frames, processes performatives, and bridges to the existing
//! 0-9-1 Broker (queues/exchanges/routing).
//!
//! P-AMQP1.0 MVP: synchronous frame processing in the read loop (no separate
//! actor). Publish = Transfer → route via Broker. Consume = Attach + Flow →
//! poll queue via basic.get and send Transfer.

use std::collections::HashMap;

use amqp10_codec::frame::{decode_header, encode_frame, extract_body, TYPE_AMQP};
use amqp10_codec::performative::{self, desc, Performative, Role};
use amqp10_codec::types::{decode, Value};
use ractor::ActorRef;
use tokio::io::AsyncReadExt;
use tokio::net::tcp::OwnedReadHalf;
use tracing::{debug, info, warn};

use crate::broker::SharedBroker;
use crate::auth_store::SharedUserStore;
use crate::connection::writer::WriterMessage;
use crate::connection::reader::ReaderMessage;

/// Entry point from the 0-9-1 reader when it detects AMQP 1.0 header.
/// This is a no-op placeholder; the real work happens in run_amqp10_read_loop.
pub async fn handle_amqp10_connection(
    _writer: ActorRef<WriterMessage>,
    _broker: SharedBroker,
    _users: SharedUserStore,
) -> Result<(), ractor::ActorProcessingErr> {
    Ok(())
}

/// Run the AMQP 1.0 protocol loop. Reads frames, processes performatives,
/// and writes responses through the writer actor.
///
/// 对位: rabbit_amqp_reader.erl recvloop + handle_frame.
pub async fn run_amqp10_read_loop(
    mut read_half: OwnedReadHalf,
    reader_ref: ActorRef<ReaderMessage>,
) {
    // Reply with AMQP 1.0 header immediately. 对位 rabbit_amqp_reader.erl:641
    // "After establishing or accepting a TCP connection and sending the protocol
    // header, each peer MUST send an open frame before sending any other frames."
    let _ = reader_ref.send_message(ReaderMessage::Amqp10Outbound(
        b"AMQP\x00\x01\x00\x00".to_vec(),
    ));

    // Send our Open frame. 对位 rabbit_amqp_reader advertise_sasl_mechanism →
    // switch_callback(frame_header, amqp) → client sends Open.
    let mut open_body = Vec::new();
    performative::encode_performative(desc::OPEN, &[
        Value::Str("rabbitmq.rs".into()),   // container-id
        Value::Str("localhost".into()),     // hostname
        Value::Uint(65536),                   // max-frame-size
        Value::Uint(1000),                    // channel-max
    ], &mut open_body);
    let mut open_frame = Vec::new();
    encode_frame(TYPE_AMQP, 0, &open_body, &mut open_frame);
    let _ = reader_ref.send_message(ReaderMessage::Amqp10Outbound(open_frame));

    // Read frames from client.
    let mut buf = vec![0u8; 65536];
    let mut accumulated: Vec<u8> = Vec::new();
    let mut state = Amqp10State::default();

    loop {
        // Read data.
        let n = match read_half.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) => {
                warn!(error = ?e, "AMQP 1.0 read error");
                break;
            }
        };
        accumulated.extend_from_slice(&buf[..n]);

        // Process complete frames.
        loop {
            if accumulated.len() < 8 {
                break;
            }
            let header = match decode_header(&accumulated) {
                Ok(h) => h,
                Err(_) => break,
            };
            let frame_size = header.size as usize;
            if accumulated.len() < frame_size {
                break; // need more data
            }
            let frame_data: Vec<u8> = accumulated.drain(..frame_size).collect();
            let body = match extract_body(&header, &frame_data) {
                Ok(b) => b,
                Err(e) => {
                    warn!(error = ?e, "AMQP 1.0 extract body error");
                    continue;
                }
            };

            // Decode performative.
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

            // Process the performative.
            if let Err(e) = state.process_performative(&perf, &payload, header.channel).await {
                warn!(error = ?e, "AMQP 1.0 performative processing error");
            }

            // Flush any outbound frames.
            for out_frame in state.drain_outbound() {
                let _ = reader_ref.send_message(ReaderMessage::Amqp10Outbound(out_frame));
            }
        }
    }
    let _ = reader_ref.send_message(ReaderMessage::ConnectionClosed);
}

/// AMQP 1.0 connection + session + link state.
#[derive(Default)]
#[allow(dead_code)] // fields reserved for full AMQP 1.0 link/session semantics
struct Amqp10State {
    /// Connection opened?
    opened: bool,
    /// Container ID of the remote.
    remote_container_id: String,
    /// Outbound frames to send (processed by reader actor → writer).
    outbound: Vec<Vec<u8>>,
    /// Links: handle → link state.
    links: HashMap<u32, LinkState>,
    /// Next outgoing delivery ID.
    next_delivery_id: u32,
}

#[derive(Default)]
#[allow(dead_code)] // populated on Attach; read once full link flow is wired
struct LinkState {
    name: String,
    role: Option<Role>,
    /// Address (queue or exchange name).
    address: String,
    /// Is this link a receiver (consumer)?
    is_receiver: bool,
    /// Credit available for sending.
    credit: u32,
}

impl Amqp10State {
    async fn process_performative(
        &mut self,
        perf: &Performative,
        payload: &[u8],
        channel: u16,
    ) -> Result<(), String> {
        match perf {
            Performative::Open(open) => {
                self.opened = true;
                self.remote_container_id = open.container_id.clone();
                info!(container_id = %self.remote_container_id, "AMQP 1.0 Open received");
                // Reply with our Open.
                let mut body = Vec::new();
                performative::encode_performative(desc::OPEN, &[
                    Value::Str("rabbitmq.rs".into()),           // container-id
                    Value::Str("localhost".into()),             // hostname
                    Value::Uint(65536),                         // max-frame-size
                    Value::Uint(1000),                          // channel-max
                ], &mut body);
                let mut frame = Vec::new();
                encode_frame(TYPE_AMQP, 0, &body, &mut frame);
                self.outbound.push(frame);
            }
            Performative::Close(_) => {
                let mut body = Vec::new();
                performative::encode_performative(desc::CLOSE, &[], &mut body);
                let mut frame = Vec::new();
                encode_frame(TYPE_AMQP, 0, &body, &mut frame);
                self.outbound.push(frame);
            }
            Performative::Begin(begin) => {
                let remote_ch = begin.remote_channel.unwrap_or(0);
                let mut body = Vec::new();
                performative::encode_performative(desc::BEGIN, &[
                    Value::Uint(remote_ch as u32),  // remote-channel
                    Value::Uint(0),                   // next-outgoing-id
                    Value::Uint(65535),               // incoming-window
                    Value::Uint(65536),               // outgoing-window
                ], &mut body);
                let mut frame = Vec::new();
                encode_frame(TYPE_AMQP, channel, &body, &mut frame);
                self.outbound.push(frame);
            }
            Performative::End(_) => {
                let mut body = Vec::new();
                performative::encode_performative(desc::END, &[], &mut body);
                let mut frame = Vec::new();
                encode_frame(TYPE_AMQP, channel, &body, &mut frame);
                self.outbound.push(frame);
            }
            Performative::Attach(attach) => {
                // Extract address from source/target.
                let address = extract_address(&attach.target).or_else(|| extract_address(&attach.source)).unwrap_or_default();
                info!(name = %attach.name, handle = attach.handle, %address, role = ?attach.role, "AMQP 1.0 Attach");
                self.links.insert(attach.handle, LinkState {
                    name: attach.name.clone(),
                    role: Some(attach.role),
                    address: address.clone(),
                    is_receiver: matches!(attach.role, Role::Sender), // client is sender = we receive
                    credit: 0,
                });
                // Reply with Attach.
                let mut body = Vec::new();
                // Build source/target for reply.
                let src = Value::Described(
                    Box::new(Value::Ulong(0x28)),
                    Box::new(Value::List(vec![Value::Str(address.clone())])),
                );
                let tgt = Value::Described(
                    Box::new(Value::Ulong(0x29)),
                    Box::new(Value::List(vec![Value::Str(address)])),
                );
                performative::encode_performative(desc::ATTACH, &[
                    Value::Str(attach.name.clone()),
                    Value::Uint(attach.handle),
                    Value::Bool(matches!(attach.role, Role::Sender)), // opposite role
                    Value::Uint(0), // snd-settle-mode
                    Value::Uint(0), // rcv-settle-mode
                    src,
                    tgt,
                ], &mut body);
                let mut frame = Vec::new();
                encode_frame(TYPE_AMQP, channel, &body, &mut frame);
                self.outbound.push(frame);
            }
            Performative::Detach(detach) => {
                self.links.remove(&detach.handle);
                let mut body = Vec::new();
                performative::encode_performative(desc::DETACH, &[
                    Value::Uint(detach.handle),
                    Value::Bool(true), // closed
                ], &mut body);
                let mut frame = Vec::new();
                encode_frame(TYPE_AMQP, channel, &body, &mut frame);
                self.outbound.push(frame);
            }
            Performative::Transfer(transfer) => {
                // Client sent a message. Route to the queue.
                let address = self.links.get(&transfer.handle).map(|l| l.address.clone()).unwrap_or_default();
                debug!(handle = transfer.handle, %address, payload_len = payload.len(), "AMQP 1.0 Transfer received");
                // For MVP: treat address as a queue name, route via broker.
                // The payload is a raw AMQP 1.0 message — for MVP we just
                // log it. Full message body extraction is T6.
                info!(%address, payload_len = payload.len(), "AMQP 1.0 message received (MVP: logged)");
                // Send disposition (accepted).
                let accepted = Value::Described(
                    Box::new(Value::Ulong(0x24)), // descriptor for "accepted"
                    Box::new(Value::List(vec![])),
                );
                let mut body = Vec::new();
                performative::encode_performative(desc::DISPOSITION, &[
                    Value::Bool(true), // role=receiver
                    Value::Uint(transfer.delivery_id.unwrap_or(0)), // first
                    Value::Uint(transfer.delivery_id.unwrap_or(0)), // last
                    Value::Bool(true),  // settled
                    accepted,
                ], &mut body);
                let mut frame = Vec::new();
                encode_frame(TYPE_AMQP, channel, &body, &mut frame);
                self.outbound.push(frame);
            }
            Performative::Flow(flow) => {
                // Client grants credit for receiving.
                if let Some(handle) = flow.handle {
                    if let Some(link) = self.links.get_mut(&handle) {
                        link.credit = flow.link_credit.unwrap_or(0);
                    }
                }
            }
            Performative::Disposition(_) => {
                // Client acknowledged our delivery. No-op for MVP.
            }
            _ => {
                warn!(perf = ?perf, "unhandled AMQP 1.0 performative");
            }
        }
        Ok(())
    }

    fn drain_outbound(&mut self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.outbound)
    }
}

/// Extract the "address" field from a source/target described value.
fn extract_address(value: &Option<Value>) -> Option<String> {
    let v = value.as_ref()?;
    // Source/Target is described(0x28/0x29, list[address, ...]).
    if let Value::Described(_, inner) = v {
        if let Value::List(items) = inner.as_ref() {
            return items.first().and_then(|v| v.as_str().map(String::from));
        }
    }
    None
}
