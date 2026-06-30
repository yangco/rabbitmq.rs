//! RabbitMQ Streams server.
//!
//! 对位: deps/rabbitmq_stream/src/rabbit_stream.erl.
//! Listens on :5552, handles the Stream binary protocol:
//! PeerProperties → SASL → Tune → Open → CreateStream/DeclarePublisher/
//! Publish/Subscribe/Credit/StoreOffset/QueryOffset.
//!
//! Wire format matches rstream / rabbitmq-stream-java-client:
//!   [size:4 BE] [key:2 BE] [version:2 BE] [payload]
//! (see stream_codec::frame). `size` excludes itself; key bit 15 = response flag.
//!
//! Streams, publishers, and stored offsets live in a process-wide `StreamState`
//! shared across connections — rstream opens separate TCP connections for its
//! locator, producer, and consumer, so they must see one shared log.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex, RwLock};
use tracing::{debug, error, info, warn};

use stream_codec::command;
use stream_codec::constants::{cmd, code};
use stream_codec::Frame;

use crate::auth_store::SharedUserStore;

/// Default Stream listener bind.
pub const DEFAULT_STREAM_BIND: &str = "0.0.0.0:5552";

/// In-memory stream log: (publishing_id, body), indexed by offset == position.
type StreamLog = Vec<(u64, Vec<u8>)>;

/// A live subscriber: its cursor + a channel to push Deliver frames back to the
/// owning connection's writer task.
pub(crate) struct LiveSubscriber {
    stream: String,
    next_offset: u64,
    credit: u16,
    /// Outbound Deliver frames go here; the connection task drains + writes them.
    outbox: mpsc::UnboundedSender<Frame>,
}

/// Process-wide stream state shared across all connections.
#[derive(Default)]
pub struct StreamState {
    /// stream_name → message log.
    pub streams: RwLock<HashMap<String, StreamLog>>,
    /// publisher_id → stream_name (per connection in the real broker, but shared
    /// here is fine for a single-node MVP — publisher ids are reused per conn).
    pub publishers: Mutex<HashMap<u8, String>>,
    /// (stream, reference) → stored offset.
    pub offsets: RwLock<HashMap<(String, String), u64>>,
    /// Global subscriber registry: subscription_id → live subscriber. Shared so
    /// a publish on one connection can deliver to a subscriber on another.
    pub(crate) subscribers: Mutex<HashMap<u8, LiveSubscriber>>,
}

pub type SharedStreamState = Arc<StreamState>;

/// Advertised broker host/port returned in Metadata responses. Single-node only.
#[derive(Clone)]
struct AdvertisedEndpoint {
    host: String,
    port: u32,
}

/// Start the Stream listener. Spawns a tokio task per connection.
pub async fn serve_stream(bind: &str, users: SharedUserStore) {
    let state: SharedStreamState = Arc::new(StreamState::default());
    // Advertise the bind host/port (strip the listen address's host part).
    let (adv_host, adv_port) = parse_advertised(bind);
    let advertised = AdvertisedEndpoint { host: adv_host, port: adv_port };
    let listener = match TcpListener::bind(bind).await {
        Ok(l) => {
            info!(%bind, "Stream listener started");
            l
        }
        Err(e) => {
            error!(%bind, error = ?e, "failed to bind Stream listener");
            return;
        }
    };
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                info!(%peer, "Stream connection accepted");
                let _ = sock.set_nodelay(true);
                let users = users.clone();
                let state = state.clone();
                let advertised = advertised.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_stream_connection(sock, users, state, advertised).await {
                        warn!(error = ?e, "Stream connection error");
                    }
                });
            }
            Err(e) => {
                error!(error = ?e, "Stream accept failed");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

/// Handle one Stream connection.
async fn handle_stream_connection(
    sock: TcpStream,
    users: SharedUserStore,
    state: SharedStreamState,
    advertised: AdvertisedEndpoint,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (mut reader, mut writer) = sock.into_split();
    let mut buf = vec![0u8; 65536];
    let mut accumulated: Vec<u8> = Vec::new();

    // Phase 1: optional RIQP handshake (4 bytes). rstream does NOT send it — it
    // opens the TCP connection and writes a PeerProperties frame immediately. So
    // if the first 4 bytes are not the RIQP magic, treat them as a frame prefix.
    let mut header = [0u8; 4];
    reader.read_exact(&mut header).await?;
    if &header == stream_codec::PROTOCOL_HEADER {
        writer.write_all(stream_codec::PROTOCOL_HEADER).await?;
        info!("Stream RIQP handshake done");
    } else {
        debug!("Stream connection (no RIQP, direct frame mode)");
        accumulated.extend_from_slice(&header);
    }

    // Outbox for async frames (Deliver) generated by other connections. The
    // connection task owns the writer, so it drains the outbox inline between
    // reads — no separate task that would fight over the write half.
    let (outbox_tx, mut outbox_rx) = mpsc::unbounded_channel::<Frame>();

    // subscription_ids owned by this connection (for cleanup on disconnect).
    let mut owned_subscriptions: Vec<u8> = Vec::new();

    loop {
        // Drain any Deliver frames pushed since the last iteration first.
        while let Ok(frame) = outbox_rx.try_recv() {
            let encoded = frame.encode();
            debug!(
                cmd = frame.command_id,
                len = encoded.len(),
                "Stream async frame sending"
            );
            writer.write_all(&encoded).await?;
        }

        tokio::select! {
            res = reader.read(&mut buf) => {
                match res {
                    Ok(0) => break,
                    Ok(n) => accumulated.extend_from_slice(&buf[..n]),
                    Err(_) => break,
                }
            }
            Some(frame) = outbox_rx.recv() => {
                let encoded = frame.encode();
                if writer.write_all(&encoded).await.is_err() {
                    break;
                }
                continue; // re-loop to drain any more before reading
            }
        }

        // Process all complete frames currently buffered.
        loop {
            let (frame, consumed) = match Frame::decode(&accumulated) {
                Some(v) => v,
                None => break,
            };
            accumulated.drain(..consumed);

            let responses = process_command(
                &frame,
                &users,
                &state,
                &advertised,
                &outbox_tx,
                &mut owned_subscriptions,
            )
            .await;

            for resp in responses {
                let encoded = resp.encode();
                debug!(
                    cmd = resp.command_id,
                    response = resp.response,
                    len = encoded.len(),
                    "Stream response sending"
                );
                writer.write_all(&encoded).await?;
            }
            // After handling a frame, drain any Deliver it triggered.
            while let Ok(frame) = outbox_rx.try_recv() {
                let encoded = frame.encode();
                writer.write_all(&encoded).await?;
            }
        }
    }

    // Clean up this connection's subscribers from the global registry.
    if !owned_subscriptions.is_empty() {
        let mut subs = state.subscribers.lock().await;
        for id in &owned_subscriptions {
            subs.remove(id);
        }
    }
    info!("Stream connection closed");
    Ok(())
}

/// Extract (correlation_id, rest-of-payload) for commands that carry a corr.
fn corr_of(frame: &Frame) -> (u32, &[u8]) {
    command::read_correlation_id(&frame.payload).unwrap_or((0, &[]))
}

/// Parse a bind string "host:port" into the advertised (host, port). A wildcard
/// host (0.0.0.0 / ::) is advertised as "127.0.0.1" so clients on loopback resolve it.
fn parse_advertised(bind: &str) -> (String, u32) {
    let (host, port) = match bind.rsplit_once(':') {
        Some((h, p)) => (h, p),
        None => return ("127.0.0.1".into(), 5552),
    };
    let host = if host == "0.0.0.0" || host == "::" || host.is_empty() {
        "127.0.0.1".to_string()
    } else {
        host.to_string()
    };
    let port = port.parse::<u32>().unwrap_or(5552);
    (host, port)
}

/// Process one Stream command, return response frame(s) to write synchronously.
/// Async frames (Deliver) for OTHER connections are pushed through their outbox;
/// Deliver for the current connection's own subscribers is pushed there too and
/// returned via the same outbox (drained by the connection task).
async fn process_command(
    frame: &Frame,
    users: &SharedUserStore,
    state: &SharedStreamState,
    advertised: &AdvertisedEndpoint,
    outbox: &mpsc::UnboundedSender<Frame>,
    owned_subscriptions: &mut Vec<u8>,
) -> Vec<Frame> {
    match frame.command_id {
        cmd::PEER_PROPERTIES => {
            let (corr, _) = corr_of(frame);
            let props = vec![
                ("product".to_string(), "rabbitmq.rs".to_string()),
                ("version".to_string(), "0.1.0".to_string()),
                ("platform".to_string(), "rust/tokio".to_string()),
            ];
            vec![Frame::response(
                cmd::PEER_PROPERTIES,
                command::encode_peer_properties_response(corr, &props),
            )]
        }
        cmd::SASL_HANDSHAKE => {
            let (corr, _) = corr_of(frame);
            vec![Frame::response(
                cmd::SASL_HANDSHAKE,
                command::encode_sasl_handshake_response(corr, &["PLAIN"]),
            )]
        }
        cmd::SASL_AUTHENTICATE => {
            let (corr, rest) = corr_of(frame);
            let (mechanism, response) = command::decode_sasl_authenticate(rest);
            let auth_ok = mechanism == "PLAIN" && auth::authenticate_plain(&response, users).await;
            let auth_frame = Frame::response(
                cmd::SASL_AUTHENTICATE,
                command::encode_sasl_authenticate_response(corr, auth_ok),
            );
            if auth_ok {
                // Server proactively sends Tune after successful auth.
                let tune_frame = Frame::notification(cmd::TUNE, command::encode_tune(16_777_216, 60));
                vec![auth_frame, tune_frame]
            } else {
                vec![auth_frame]
            }
        }
        cmd::TUNE => {
            // Client's Tune (frame_max + heartbeat). No reply.
            debug!("Stream client Tune received");
            vec![]
        }
        cmd::OPEN => {
            let (corr, _) = corr_of(frame);
            vec![Frame::response(cmd::OPEN, command::encode_open_response(corr))]
        }
        cmd::CREATE_STREAM => {
            let (corr, rest) = corr_of(frame);
            let stream_name = command::decode_stream_name(rest);
            state.streams.write().await.entry(stream_name.clone()).or_default();
            info!(stream = %stream_name, "Stream created");
            vec![Frame::response(
                cmd::CREATE_STREAM,
                command::encode_simple_response(corr, code::OK),
            )]
        }
        cmd::DELETE_STREAM => {
            let (corr, rest) = corr_of(frame);
            let stream_name = command::decode_stream_name(rest);
            state.streams.write().await.remove(&stream_name);
            vec![Frame::response(
                cmd::DELETE_STREAM,
                command::encode_simple_response(corr, code::OK),
            )]
        }
        cmd::QUERY_PUBLISHER_SEQUENCE => {
            let (corr, rest) = corr_of(frame);
            // Single-node MVP: no persisted sequence, always start from 0.
            let _ = command::decode_query_publisher_sequence(rest);
            vec![Frame::response(
                cmd::QUERY_PUBLISHER_SEQUENCE,
                command::encode_query_publisher_sequence_response(corr, 0),
            )]
        }
        cmd::DECLARE_PUBLISHER => {
            let (corr, rest) = corr_of(frame);
            let (pub_id, _writer_ref, stream_name) = command::decode_declare_publisher(rest);
            state.publishers.lock().await.insert(pub_id, stream_name);
            vec![Frame::response(
                cmd::DECLARE_PUBLISHER,
                command::encode_simple_response(corr, code::OK),
            )]
        }
        cmd::DELETE_PUBLISHER => {
            let (corr, rest) = corr_of(frame);
            let pub_id = rest.first().copied().unwrap_or(0);
            state.publishers.lock().await.remove(&pub_id);
            vec![Frame::response(
                cmd::DELETE_PUBLISHER,
                command::encode_simple_response(corr, code::OK),
            )]
        }
        cmd::PUBLISH => {
            // No correlation_id.
            let (pub_id, messages) = command::decode_publish(&frame.payload);
            let stream_name = match state.publishers.lock().await.get(&pub_id).cloned() {
                Some(s) => s,
                None => return vec![],
            };
            let mut store = state.streams.write().await;
            let log = store.entry(stream_name.clone()).or_default();
            let mut confirmed_ids = Vec::with_capacity(messages.len());
            for (id, body) in &messages {
                log.push((*id, body.clone()));
                confirmed_ids.push(*id);
            }
            debug!(stream = %stream_name, count = messages.len(), "Published to stream");
            // Fan out to any subscribers of this stream (possibly on other conns).
            drop(store);
            deliver_to_stream(&stream_name, &state).await;
            vec![Frame::notification(
                cmd::PUBLISH_CONFIRM,
                command::encode_publish_confirm(pub_id, &confirmed_ids),
            )]
        }
        cmd::SUBSCRIBE => {
            let (corr, rest) = corr_of(frame);
            let (sub_id, stream_name, offset_type, offset) = command::decode_subscribe(rest);
            // Offset types per rstream OffsetType: FIRST=1, LAST=2, NEXT=3, OFFSET=4.
            const OT_FIRST: u16 = 1;
            const OT_LAST: u16 = 2;
            const OT_NEXT: u16 = 3;
            const OT_OFFSET: u16 = 4;
            let start_offset = match offset_type {
                OT_FIRST => 0,
                // LAST and NEXT both start at the current tail — LAST = last
                // message, NEXT = next (only future messages). For a tail-read
                // log the distinction collapses to len().
                OT_LAST | OT_NEXT => {
                    state.streams.read().await
                        .get(&stream_name)
                        .map(|l| l.len())
                        .unwrap_or(0) as u64
                }
                OT_OFFSET => offset,
                _ => 0,
            };
            debug!(sub_id, stream = %stream_name, offset = start_offset, "Stream subscribe");
            {
                let mut subs = state.subscribers.lock().await;
                subs.insert(
                    sub_id,
                    LiveSubscriber {
                        stream: stream_name.clone(),
                        next_offset: start_offset,
                        credit: 10,
                        outbox: outbox.clone(),
                    },
                );
            }
            if !owned_subscriptions.contains(&sub_id) {
                owned_subscriptions.push(sub_id);
            }
            let out = vec![Frame::response(
                cmd::SUBSCRIBE,
                command::encode_simple_response(corr, code::OK),
            )];
            // Deliver anything immediately available within initial credit.
            deliver_to_stream(&stream_name, &state).await;
            out
        }
        cmd::UNSUBSCRIBE => {
            let (corr, rest) = corr_of(frame);
            let sub_id = rest.first().copied().unwrap_or(0);
            state.subscribers.lock().await.remove(&sub_id);
            owned_subscriptions.retain(|&id| id != sub_id);
            vec![Frame::response(
                cmd::UNSUBSCRIBE,
                command::encode_simple_response(corr, code::OK),
            )]
        }
        cmd::CREDIT => {
            let (sub_id, credit) = command::decode_credit(&frame.payload);
            {
                let mut subs = state.subscribers.lock().await;
                if let Some(sub) = subs.get_mut(&sub_id) {
                    sub.credit = sub.credit.saturating_add(credit);
                }
            }
            // Credit may have unlocked delivery for this subscriber.
            let stream = {
                let subs = state.subscribers.lock().await;
                subs.get(&sub_id).map(|s| s.stream.clone())
            };
            if let Some(stream) = stream {
                deliver_to_stream(&stream, &state).await;
            }
            vec![]
        }
        cmd::STORE_OFFSET => {
            // No correlation_id; client does not expect a response.
            let (reference, stream, offset) = command::decode_store_offset(&frame.payload);
            debug!(stream = %stream, reference = %reference, offset, "Stream store_offset");
            state.offsets.write().await.insert((stream, reference), offset);
            vec![]
        }
        cmd::QUERY_OFFSET => {
            let (corr, rest) = corr_of(frame);
            let (reference, stream) = command::decode_query_offset(rest);
            let offset = state
                .offsets
                .read()
                .await
                .get(&(stream.clone(), reference.clone()))
                .copied()
                .unwrap_or(0);
            debug!(stream = %stream, reference = %reference, offset, "Stream query_offset");
            // Always OK — rstream raises on any code > 1, including NO_OFFSET.
            vec![Frame::response(
                cmd::QUERY_OFFSET,
                command::encode_query_offset_response(corr, offset),
            )]
        }
        cmd::METADATA => {
            let (corr, rest) = corr_of(frame);
            let streams = command::decode_metadata_streams(rest);
            vec![Frame::response(
                cmd::METADATA,
                command::encode_metadata_response(corr, &advertised.host, advertised.port, &streams),
            )]
        }
        cmd::HEARTBEAT => {
            vec![Frame::notification(cmd::HEARTBEAT, vec![])]
        }
        cmd::CLOSE => {
            let (corr, _) = corr_of(frame);
            info!("Stream close received");
            vec![Frame::response(cmd::CLOSE, command::encode_close_response(corr))]
        }
        other => {
            warn!(cmd = other, "unhandled Stream command");
            vec![]
        }
    }
}

/// Push Deliver frames to every live subscriber of `stream` that has credit and
/// un-consumed messages. Each chunk respects the subscriber's remaining credit.
/// Frames go to the subscriber's outbox (owned by its connection's writer task),
/// so delivery works across connections.
async fn deliver_to_stream(stream: &str, state: &SharedStreamState) {
    loop {
        // Collect the subscriber ids interested in this stream.
        let target_ids: Vec<u8> = {
            let subs = state.subscribers.lock().await;
            subs.iter()
                .filter(|(_, s)| s.stream == stream && s.credit > 0)
                .map(|(id, _)| *id)
                .collect()
        };
        if target_ids.is_empty() {
            return;
        }

        // Snapshot the log once for this pass.
        let log_snapshot: Vec<Vec<u8>> = {
            let store = state.streams.read().await;
            match store.get(stream) {
                Some(l) => l.iter().map(|(_id, body)| body.clone()).collect(),
                None => return,
            }
        };
        let log_len = log_snapshot.len();

        let mut delivered_any = false;
        for sub_id in target_ids {
            loop {
                let chunk = {
                    let mut subs = state.subscribers.lock().await;
                    let sub = match subs.get_mut(&sub_id) {
                        Some(s) => s,
                        None => break,
                    };
                    if sub.credit == 0 {
                        break;
                    }
                    let start = (sub.next_offset as usize).min(log_len);
                    if start >= log_len {
                        break; // fully caught up
                    }
                    let end = (start + sub.credit as usize).min(log_len);
                    let bodies: Vec<Vec<u8>> = log_snapshot[start..end].to_vec();
                    let n = bodies.len() as u16;
                    let chunk_first = sub.next_offset;
                    sub.next_offset += n as u64;
                    sub.credit = sub.credit.saturating_sub(n);
                    (chunk_first, bodies)
                };
                let (chunk_first, bodies) = chunk;
                if bodies.is_empty() {
                    break;
                }
                let frame = Frame::notification(
                    cmd::DELIVER,
                    command::encode_deliver(sub_id, chunk_first, &bodies),
                );
                // Push to the subscriber's outbox. If the receiver is gone (conn
                // closed), the frame is silently dropped.
                let outbox = {
                    let subs = state.subscribers.lock().await;
                    subs.get(&sub_id).map(|s| s.outbox.clone())
                };
                if let Some(outbox) = outbox {
                    let _ = outbox.send(frame);
                }
                delivered_any = true;
            }
        }
        // If every subscriber is caught up / out of credit, stop.
        if !delivered_any {
            return;
        }
    }
}

/// Auth helper for Stream SASL PLAIN.
mod auth {
    use super::SharedUserStore;
    pub async fn authenticate_plain(response: &[u8], users: &SharedUserStore) -> bool {
        if response.is_empty() || response[0] != 0 {
            return false;
        }
        let rest = &response[1..];
        let nul = match rest.iter().position(|&b| b == 0) {
            Some(p) => p,
            None => return false,
        };
        let user = match std::str::from_utf8(&rest[..nul]) {
            Ok(s) => s,
            Err(_) => return false,
        };
        let pass = match std::str::from_utf8(&rest[nul + 1..]) {
            Ok(s) => s,
            Err(_) => return false,
        };
        let store = users.read().unwrap();
        match store.get(user) {
            Some(u) => u.password == pass,
            None => false,
        }
    }
}
