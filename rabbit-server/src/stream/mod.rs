//! RabbitMQ Streams server.
//!
//! 对位: deps/rabbitmq_stream/src/rabbit_stream.erl.
//! Listens on :5552, handles the Stream binary protocol: RIQP handshake →
//! PeerProperties → SASL → Tune → Open → CreateStream/Publish/Subscribe.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info, warn};

use stream_codec::command;
use stream_codec::constants::{cmd, code};
use stream_codec::{Frame, PROTOCOL_HEADER, RESPONSE, VERSION_1};

use crate::auth_store::{self, SharedUserStore};

/// Default Stream listener bind.
pub const DEFAULT_STREAM_BIND: &str = "0.0.0.0:5552";

/// Start the Stream listener. Spawns a tokio task per connection.
pub async fn serve_stream(bind: &str, users: SharedUserStore) {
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
                tokio::spawn(async move {
                    if let Err(e) = handle_stream_connection(sock, users).await {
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

/// In-memory stream store: stream_name → messages.
type StreamLog = Vec<(u64, Vec<u8>)>; // (publishing_id, body)
type StreamStore = Arc<tokio::sync::RwLock<HashMap<String, StreamLog>>>;

/// Handle one Stream connection.
async fn handle_stream_connection(
    sock: TcpStream,
    users: SharedUserStore,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (mut reader, mut writer) = sock.into_split();
    let mut buf = vec![0u8; 65536];
    let mut accumulated: Vec<u8> = Vec::new();

    // Phase 1: RIQP handshake (4 bytes).
    let mut header = [0u8; 4];
    reader.read_exact(&mut header).await?;
    if &header != PROTOCOL_HEADER {
        warn!("invalid Stream protocol header: {:?}", header);
        return Ok(());
    }
    writer.write_all(PROTOCOL_HEADER).await?;
    info!("Stream RIQP handshake done");

    let streams: StreamStore = Arc::new(tokio::sync::RwLock::new(HashMap::new()));
    // Track subscribers: subscription_id → (stream_name, offset, credit).
    let mut subscribers: HashMap<u8, (String, u64, u16)> = HashMap::new();
    // Track publishers: publisher_id → stream_name.
    let mut publishers: HashMap<u8, String> = HashMap::new();
    // Track stored offsets: (stream, ref) → offset.
    let mut offsets: HashMap<(String, String), u64> = HashMap::new();
    // Next publishing_id per stream.
    let mut next_pub_id: HashMap<String, u64> = HashMap::new();

    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        accumulated.extend_from_slice(&buf[..n]);

        // Process complete frames.
        loop {
            let (frame, consumed) = match Frame::decode(&accumulated) {
                Some(v) => v,
                None => break,
            };
            accumulated.drain(..consumed);

            debug!(cmd = frame.command_id, corr = frame.correlation_id, "Stream command");

            let response = process_command(
                &frame,
                &users,
                &streams,
                &mut subscribers,
                &mut publishers,
                &mut offsets,
                &mut next_pub_id,
            ).await;

            // Send response(s).
            for resp in response {
                let encoded = resp.encode();
                writer.write_all(&encoded).await?;
            }
        }
    }
    info!("Stream connection closed");
    Ok(())
}

/// Process one Stream command, return response frame(s).
async fn process_command(
    frame: &Frame,
    users: &SharedUserStore,
    streams: &StreamStore,
    subscribers: &mut HashMap<u8, (String, u64, u16)>,
    publishers: &mut HashMap<u8, String>,
    offsets: &mut HashMap<(String, String), u64>,
    next_pub_id: &mut HashMap<String, u64>,
) -> Vec<Frame> {
    match frame.command_id {
        cmd::PEER_PROPERTIES => {
            let props = vec![
                ("product".to_string(), "rabbitmq.rs".to_string()),
                ("version".to_string(), "0.1.0".to_string()),
                ("platform".to_string(), "rust/tokio".to_string()),
            ];
            let payload = command::encode_peer_properties_response(&props);
            vec![Frame::response(cmd::PEER_PROPERTIES, frame.correlation_id, payload)]
        }
        cmd::SASL_HANDSHAKE => {
            let payload = command::encode_sasl_handshake_response(&["PLAIN"]);
            vec![Frame::response(cmd::SASL_HANDSHAKE, frame.correlation_id, payload)]
        }
        cmd::SASL_AUTHENTICATE => {
            let (mechanism, response) = command::decode_sasl_authenticate(&frame.payload);
            let auth_ok = if mechanism == "PLAIN" {
                auth::authenticate_plain(&response, users).await
            } else {
                false
            };
            let auth_payload = command::encode_sasl_authenticate_response(auth_ok);
            if auth_ok {
                // Server proactively sends Tune after successful auth.
                let tune_payload = command::encode_tune(1048576, 60);
                let auth_frame = Frame::response(cmd::SASL_AUTHENTICATE, frame.correlation_id, auth_payload);
                let tune_frame = Frame::response(cmd::TUNE, 0, tune_payload);
                vec![auth_frame, tune_frame]
            } else {
                vec![Frame::response(cmd::SASL_AUTHENTICATE, frame.correlation_id, auth_payload)]
            }
        }
        cmd::TUNE => {
            // Client's Tune response (max_frame_size + heartbeat). No reply needed.
            debug!("Stream client Tune received");
            vec![]
        }
        cmd::OPEN => {
            // Client opens a virtual host.
            let payload = command::encode_open_response(code::OK);
            vec![Frame::response(cmd::OPEN, frame.correlation_id, payload)]
        }
        cmd::CREATE_STREAM => {
            let stream_name = command::decode_stream_name(&frame.payload);
            streams.write().await.entry(stream_name.clone()).or_default();
            info!(stream = %stream_name, "Stream created");
            vec![Frame::response(cmd::CREATE_STREAM, frame.correlation_id, command::encode_simple_response(code::OK))]
        }
        cmd::DELETE_STREAM => {
            let stream_name = command::decode_stream_name(&frame.payload);
            streams.write().await.remove(&stream_name);
            vec![Frame::response(cmd::DELETE_STREAM, frame.correlation_id, command::encode_simple_response(code::OK))]
        }
        cmd::DECLARE_PUBLISHER => {
            let (pub_id, _writer_ref, stream_name) = command::decode_declare_publisher(&frame.payload);
            publishers.insert(pub_id, stream_name);
            vec![Frame::response(cmd::DECLARE_PUBLISHER, frame.correlation_id, command::encode_declare_publisher_response(code::OK))]
        }
        cmd::PUBLISH => {
            let (pub_id, messages) = command::decode_publish(&frame.payload);
            let stream_name = publishers.get(&pub_id).cloned().unwrap_or_default();
            if stream_name.is_empty() {
                return vec![];
            }
            let mut store = streams.write().await;
            let log = store.entry(stream_name.clone()).or_default();
            let mut confirmed_ids = Vec::new();
            for (id, body) in &messages {
                log.push((*id, body.clone()));
                confirmed_ids.push(*id);
            }
            debug!(stream = %stream_name, count = messages.len(), "Published to stream");
            // Send PublishConfirm.
            let confirm_payload = command::encode_publish_confirm(pub_id, &confirmed_ids);
            vec![Frame::response(cmd::PUBLISH_CONFIRM, 0, confirm_payload)]
        }
        cmd::DELETE_PUBLISHER => {
            let pub_id = frame.payload.first().copied().unwrap_or(0);
            publishers.remove(&pub_id);
            vec![Frame::response(cmd::DELETE_PUBLISHER, frame.correlation_id, command::encode_simple_response(code::OK))]
        }
        cmd::SUBSCRIBE => {
            let (sub_id, stream_name, offset_type, offset) = command::decode_subscribe(&frame.payload);
            let start_offset = match offset_type {
                stream_codec::offset::FIRST => 0,
                stream_codec::offset::LAST => {
                    let store = streams.read().await;
                    store.get(&stream_name).map(|l| l.len()).unwrap_or(0) as u64
                }
                stream_codec::offset::OFFSET => offset,
                _ => 0, // NEXT
            };
            subscribers.insert(sub_id, (stream_name, start_offset, 10)); // default credit 10
            vec![Frame::response(cmd::SUBSCRIBE, frame.correlation_id, command::encode_subscribe_response(code::OK))]
        }
        cmd::UNSUBSCRIBE => {
            let sub_id = frame.payload.first().copied().unwrap_or(0);
            subscribers.remove(&sub_id);
            vec![Frame::response(cmd::UNSUBSCRIBE, frame.correlation_id, command::encode_simple_response(code::OK))]
        }
        cmd::CREDIT => {
            let (sub_id, credit) = command::decode_credit(&frame.payload);
            if let Some((stream_name, offset, stored_credit)) = subscribers.get_mut(&sub_id) {
                *stored_credit = credit;
                // Deliver available messages.
                let store = streams.read().await;
                if let Some(log) = store.get(stream_name) {
                    let start = (*offset as usize).min(log.len());
                    let end = (start + credit as usize).min(log.len());
                    if start < end {
                        let messages: Vec<(u64, Vec<u8>)> = log[start..end].to_vec();
                        let deliver_offset = start as u64;
                        drop(store);
                        let payload = command::encode_deliver(sub_id, deliver_offset, &messages);
                        *offset = end as u64;
                        return vec![Frame::response(cmd::DELIVER, 0, payload)];
                    }
                }
            }
            vec![]
        }
        cmd::STORE_OFFSET => {
            let (stream, off_ref, offset) = command::decode_store_offset(&frame.payload);
            offsets.insert((stream, off_ref), offset);
            vec![Frame::response(cmd::STORE_OFFSET, frame.correlation_id, command::encode_store_offset_response(code::OK))]
        }
        cmd::QUERY_OFFSET => {
            let (stream, off_ref) = command::decode_query_offset(&frame.payload);
            let offset = offsets.get(&(stream, off_ref)).copied().unwrap_or(0);
            let rc = if offset == 0 { code::NO_OFFSET } else { code::OK };
            let payload = command::encode_query_offset_response(rc, offset);
            vec![Frame::response(cmd::QUERY_OFFSET, frame.correlation_id, payload)]
        }
        cmd::HEARTBEAT => {
            vec![Frame::response(cmd::HEARTBEAT, 0, vec![])]
        }
        cmd::CLOSE => {
            info!("Stream close received");
            vec![Frame::response(cmd::CLOSE, frame.correlation_id, command::encode_simple_response(code::OK))]
        }
        other => {
            warn!(cmd = other, "unhandled Stream command");
            vec![]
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
        let user = match std::str::from_utf8(&rest[..nul]) { Ok(s) => s, Err(_) => return false };
        let pass = match std::str::from_utf8(&rest[nul+1..]) { Ok(s) => s, Err(_) => return false };
        let store = users.read().unwrap();
        match store.get(user) {
            Some(u) => u.password == pass,
            None => false,
        }
    }
}
