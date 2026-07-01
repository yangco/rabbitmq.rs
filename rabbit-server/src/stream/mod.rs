//! RabbitMQ Streams server.
//!
//! 对位: deps/rabbitmq_stream/src/rabbit_stream.erl.
//! Listens on :5552, handles the Stream binary protocol.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info, warn};

use stream_codec::command;
use stream_codec::constants::{cmd, code};
use stream_codec::{Frame, PROTOCOL_HEADER};

use crate::auth_store::SharedUserStore;

pub const DEFAULT_STREAM_BIND: &str = "0.0.0.0:5552";

pub async fn serve_stream(bind: &str, users: SharedUserStore) {
    let listener = match TcpListener::bind(bind).await {
        Ok(l) => { info!(%bind, "Stream listener started"); l }
        Err(e) => { error!(%bind, error = ?e, "failed to bind Stream listener"); return; }
    };
    loop {
        match listener.accept().await {
            Ok((sock, _peer)) => {
                let _ = sock.set_nodelay(true);
                let users = users.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_connection(sock, users).await {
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

type StreamLog = Vec<(u64, Vec<u8>)>;
type StreamStore = Arc<tokio::sync::RwLock<HashMap<String, StreamLog>>>;

async fn handle_connection(
    sock: TcpStream,
    users: SharedUserStore,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (mut reader, mut writer) = sock.into_split();
    let mut buf = vec![0u8; 65536];
    let mut accumulated: Vec<u8> = Vec::new();

    // Phase 1: RIQP handshake (4 bytes) — optional for rstream clients.
    let mut header = [0u8; 4];
    reader.read_exact(&mut header).await?;
    if header == PROTOCOL_HEADER {
        writer.write_all(PROTOCOL_HEADER).await?;
        info!("Stream RIQP handshake done");
    } else {
        info!("Stream connection (direct frame mode, no RIQP)");
        accumulated.extend_from_slice(&header);
    }

    let streams: StreamStore = Arc::new(tokio::sync::RwLock::new(HashMap::new()));
    let mut subscribers: HashMap<u8, (String, u64)> = HashMap::new();
    let mut publishers: HashMap<u8, String> = HashMap::new();
    let mut offsets: HashMap<(String, String), u64> = HashMap::new();
    let mut next_corr: u32 = 0;

    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 { break; }
        accumulated.extend_from_slice(&buf[..n]);
        while let Some((frame, consumed)) = Frame::decode(&accumulated) {
            accumulated.drain(..consumed);

            // Extract correlation_id for commands that carry one.
            let (corr_id, post_corr_payload) = if frame.response {
                (0u32, frame.payload.as_slice())
            } else {
                match command::read_correlation_id(&frame.payload) {
                    Some((c, rest)) => (c, rest),
                    None => (0, frame.payload.as_slice()),
                }
            };
            // Use corr_id from the frame if we read one, else our counter.
            let corr = if corr_id > 0 { corr_id } else { next_corr.wrapping_add(1) };
            next_corr = next_corr.max(corr);

            let responses = process(
                &frame, corr, post_corr_payload,
                &users, &streams, &mut subscribers, &mut publishers, &mut offsets,
            ).await;

            for resp in responses {
                let encoded = resp.encode();
                writer.write_all(&encoded).await?;
            }
        }
    }
    info!("Stream connection closed");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process(
    frame: &Frame,
    corr: u32,
    payload: &[u8],
    users: &SharedUserStore,
    streams: &StreamStore,
    subscribers: &mut HashMap<u8, (String, u64)>,
    publishers: &mut HashMap<u8, String>,
    offsets: &mut HashMap<(String, String), u64>,
) -> Vec<Frame> {
    debug!(cmd = frame.command_id, corr, "Stream command");
    match frame.command_id {
        cmd::PEER_PROPERTIES => {
            let props = vec![
                ("product".to_string(), "rabbitmq.rs".to_string()),
                ("version".to_string(), "0.1.0".to_string()),
                ("platform".to_string(), "rust/tokio".to_string()),
            ];
            vec![Frame::response(cmd::PEER_PROPERTIES, command::encode_peer_properties_response(corr, &props))]
        }
        cmd::SASL_HANDSHAKE => {
            vec![Frame::response(cmd::SASL_HANDSHAKE, command::encode_sasl_handshake_response(corr, &["PLAIN"]))]
        }
        cmd::SASL_AUTHENTICATE => {
            let (mechanism, response) = command::decode_sasl_authenticate(payload);
            let auth_ok = if mechanism == "PLAIN" {
                auth_plain(&response, users)
            } else { false };
            let auth_frame = Frame::response(
                cmd::SASL_AUTHENTICATE,
                command::encode_sasl_authenticate_response(corr, auth_ok),
            );
            if auth_ok {
                // Server proactively sends Tune after successful auth.
                vec![
                    auth_frame,
                    Frame::notification(cmd::TUNE, command::encode_tune(1048576, 60)),
                ]
            } else {
                vec![auth_frame]
            }
        }
        cmd::TUNE => {
            // Client's Tune response after our proactive Tune — no reply needed.
            vec![]
        }
        cmd::OPEN => {
            vec![Frame::response(cmd::OPEN, command::encode_open_response(corr))]
        }
        cmd::CREATE_STREAM => {
            let name = command::decode_stream_name(payload);
            streams.write().await.entry(name.clone()).or_default();
            info!(stream = %name, "Stream created");
            vec![Frame::response(cmd::CREATE_STREAM, command::encode_simple_response(corr, code::OK))]
        }
        cmd::DELETE_STREAM => {
            let name = command::decode_stream_name(payload);
            streams.write().await.remove(&name);
            vec![Frame::response(cmd::DELETE_STREAM, command::encode_simple_response(corr, code::OK))]
        }
        cmd::DECLARE_PUBLISHER => {
            let (pid, _ref, stream) = command::decode_declare_publisher(payload);
            publishers.insert(pid, stream);
            vec![Frame::response(cmd::DECLARE_PUBLISHER, command::encode_simple_response(corr, code::OK))]
        }
        cmd::DELETE_PUBLISHER => {
            let pid = payload.first().copied().unwrap_or(0);
            publishers.remove(&pid);
            vec![Frame::response(cmd::DELETE_PUBLISHER, command::encode_simple_response(corr, code::OK))]
        }
        cmd::QUERY_PUBLISHER_SEQUENCE => {
            // rstream calls this before publishing to get the last sequence.
            // For MVP we always return sequence=0 (fresh publisher).
            vec![Frame::response(
                cmd::QUERY_PUBLISHER_SEQUENCE,
                command::encode_query_publisher_sequence_response(corr, 0),
            )]
        }
        cmd::PUBLISH => {
            let (pid, messages) = command::decode_publish(payload);
            let stream_name = publishers.get(&pid).cloned().unwrap_or_default();
            if !stream_name.is_empty() {
                let mut store = streams.write().await;
                let log = store.entry(stream_name.clone()).or_default();
                let ids: Vec<u64> = messages.iter().map(|(id, _)| *id).collect();
                for (id, body) in &messages {
                    log.push((*id, body.clone()));
                }
                debug!(stream = %stream_name, count = messages.len(), "Published");
                vec![Frame::notification(cmd::PUBLISH_CONFIRM, command::encode_publish_confirm(pid, &ids))]
            } else { vec![] }
        }
        cmd::SUBSCRIBE => {
            let (sub_id, stream, _off_type, _off) = command::decode_subscribe(payload);
            let store = streams.read().await;
            let start = store.get(&stream).map(|l| l.len()).unwrap_or(0) as u64;
            drop(store);
            subscribers.insert(sub_id, (stream, start));
            vec![Frame::response(cmd::SUBSCRIBE, command::encode_simple_response(corr, code::OK))]
        }
        cmd::UNSUBSCRIBE => {
            let sub_id = payload.first().copied().unwrap_or(0);
            subscribers.remove(&sub_id);
            vec![Frame::response(cmd::UNSUBSCRIBE, command::encode_simple_response(corr, code::OK))]
        }
        cmd::CREDIT => {
            let (sub_id, credit) = command::decode_credit(payload);
            if let Some((stream, offset)) = subscribers.get_mut(&sub_id) {
                let store = streams.read().await;
                if let Some(log) = store.get(stream) {
                    let start = (*offset as usize).min(log.len());
                    let end = (start + credit as usize).min(log.len());
                    if start < end {
                        let bodies: Vec<Vec<u8>> = log[start..end].iter().map(|(_, b)| b.clone()).collect();
                        let deliver_offset = start as u64;
                        drop(store);
                        *offset = end as u64;
                        return vec![Frame::notification(cmd::DELIVER,
                            command::encode_deliver(sub_id, deliver_offset, &bodies))];
                    }
                }
            }
            vec![]
        }
        cmd::STORE_OFFSET => {
            let (reference, stream, offset) = command::decode_store_offset(payload);
            offsets.insert((reference, stream), offset);
            vec![]
        }
        cmd::QUERY_OFFSET => {
            let (reference, stream) = command::decode_query_offset(payload);
            let offset = offsets.get(&(reference, stream)).copied().unwrap_or(0);
            vec![Frame::response(cmd::QUERY_OFFSET, command::encode_query_offset_response(corr, offset))]
        }
        cmd::HEARTBEAT => { vec![Frame::notification(cmd::HEARTBEAT, vec![])] }
        cmd::CLOSE => {
            vec![Frame::response(cmd::CLOSE, command::encode_close_response(corr))]
        }
        cmd::METADATA => {
            let names = command::decode_metadata_streams(payload);
            vec![Frame::response(cmd::METADATA, command::encode_metadata_response(corr, "127.0.0.1", 5552, &names))]
        }
        other => {
            warn!(cmd = other, "unhandled Stream command");
            vec![]
        }
    }
}

fn auth_plain(response: &[u8], users: &SharedUserStore) -> bool {
    if response.is_empty() || response[0] != 0 { return false; }
    let rest = &response[1..];
    let nul = match rest.iter().position(|&b| b == 0) { Some(p) => p, None => return false };
    let user = match std::str::from_utf8(&rest[..nul]) { Ok(s) => s, Err(_) => return false };
    let pass = match std::str::from_utf8(&rest[nul+1..]) { Ok(s) => s, Err(_) => return false };
    let store = users.read().unwrap();
    match store.get(user) {
        Some(u) => u.password == pass,
        None => false,
    }
}
