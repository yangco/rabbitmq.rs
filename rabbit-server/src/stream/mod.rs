//! RabbitMQ Streams server.
//!
//! 对位: deps/rabbitmq_stream/src/rabbit_stream.erl.
//! Listens on :5552, handles the Stream binary protocol.
//! Streams are backed by `rabbit_stream::StreamRaft` (per-stream raft group) —
//! shared across connections via a process-wide `StreamRegistry`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info, warn};

use bytes::Bytes;

use stream_codec::command;
use stream_codec::constants::{cmd, code};
use stream_codec::{Frame, PROTOCOL_HEADER};

use crate::auth_store::SharedUserStore;
use crate::broker::SharedBroker;
use crate::node_rpc::{StreamFactory, StreamGroups, StreamRegistry};

/// Global unique subscriber id (across connections) for single-active groups.
static NEXT_SUB_GLOBAL: AtomicU64 = AtomicU64::new(1);

pub const DEFAULT_STREAM_BIND: &str = "0.0.0.0:5552";

/// Per-subscriber prefetch window floor. `stream.read_ahead` config (default
/// 200); overridable via `RABBITMQ_RS_STREAM_READ_AHEAD` for tests. 对位:
/// RabbitMQ `stream.read_ahead`.
fn stream_read_ahead() -> usize {
    crate::config::Config::load()
        .raw
        .get("stream.read_ahead")
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| {
            std::env::var("RABBITMQ_RS_STREAM_READ_AHEAD")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(200)
        })
}

/// Start the Stream listener. `registry` is the process-wide map of stream
/// raft handles (shared across connections); `broker` is used for CREATE_STREAM
/// (metadata raft DeclareStream + stream raft seed/join).
pub async fn serve_stream(
    bind: &str,
    users: SharedUserStore,
    registry: StreamRegistry,
    broker: SharedBroker,
) {
    let listener = match TcpListener::bind(bind).await {
        Ok(l) => { info!(%bind, "Stream listener started"); l }
        Err(e) => { error!(%bind, error = ?e, "failed to bind Stream listener"); return; }
    };
    loop {
        match listener.accept().await {
            Ok((sock, _peer)) => {
                let _ = sock.set_nodelay(true);
                let users = users.clone();
                let reg = registry.clone();
                let brk = broker.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_connection(sock, users, reg, brk).await {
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

/// One subscriber entry.
struct Subscriber {
    stream: String,
    /// Last DELIVERED offset + 1 (advances only on deliver). 对位: subscriber
    /// cursor. Previously advanced past the whole scan window (a skip bug).
    offset: u64,
    filter: Option<String>,
    global_id: u64,
    /// consumer_name when single-active-consumer is enabled.
    group: Option<String>,
    /// How far the prefetch has scanned into the log. `offset ≤ next_scan_offset`.
    next_scan_offset: u64,
    /// Prefetched, filter-matching records ready for the next CREDIT. Read-ahead
    /// window: refilled when it drops below `read_ahead`. 对位: stream.read_ahead.
    prefetch: Vec<rabbit_stream::types::StreamRecord>,
}

/// Per-connection state: subscriber cursors + publisher mapping.
struct ConnState {
    subscribers: HashMap<u8, Subscriber>,
    publishers: HashMap<u8, String>,
    /// Authenticated user (set on SASL_AUTHENTICATE). Used for access checks.
    user: Option<String>,
    /// Per-subscriber prefetch window floor (`stream.read_ahead`, default 200).
    read_ahead: usize,
}

async fn handle_connection(
    sock: TcpStream,
    users: SharedUserStore,
    registry: StreamRegistry,
    broker: SharedBroker,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (mut reader, mut writer) = sock.into_split();
    let mut buf = vec![0u8; 65536];
    let mut accumulated: Vec<u8> = Vec::new();

    // Phase 1: RIQP handshake (4 bytes) — optional for rstream clients.
    let mut header = [0u8; 4];
    reader.read_exact(&mut header).await?;
    if header == *PROTOCOL_HEADER {
        writer.write_all(PROTOCOL_HEADER).await?;
        info!("Stream RIQP handshake done");
    } else {
        info!("Stream connection (direct frame mode, no RIQP)");
        accumulated.extend_from_slice(&header);
    }

    let mut state = ConnState {
        subscribers: HashMap::new(),
        publishers: HashMap::new(),
        user: None,
        read_ahead: stream_read_ahead(),
    };
    let groups = broker.read().unwrap().stream_groups.clone();
    let mut next_corr: u32 = 0;

    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 { break; }
        accumulated.extend_from_slice(&buf[..n]);
        while let Some((frame, consumed)) = Frame::decode(&accumulated) {
            accumulated.drain(..consumed);

            // Notification commands (PUBLISH, CREDIT, STORE_OFFSET, TUNE,
            // HEARTBEAT) carry NO correlation_id — don't extract one from them.
            const NO_CORR: &[u16] = &[
                cmd::PUBLISH, cmd::CREDIT, cmd::STORE_OFFSET, cmd::TUNE, cmd::HEARTBEAT,
            ];
            let (corr_id, post_corr_payload) = if frame.response || NO_CORR.contains(&frame.command_id) {
                (0u32, frame.payload.as_slice())
            } else {
                match command::read_correlation_id(&frame.payload) {
                    Some((c, rest)) => (c, rest),
                    None => (0, frame.payload.as_slice()),
                }
            };
            let corr = if corr_id > 0 { corr_id } else { next_corr.wrapping_add(1) };
            next_corr = next_corr.max(corr);

            let responses = process(
                &frame, corr, post_corr_payload,
                &users, &registry, &broker, &groups, &mut state,
            ).await;

            for resp in responses {
                let encoded = resp.encode();
                writer.write_all(&encoded).await?;
            }
        }
    }
    // Cleanup: remove this connection's subscribers from single-active groups.
    for sub in state.subscribers.values() {
        if let Some(ref name) = sub.group {
            let key = (sub.stream.clone(), name.clone());
            if let Some(q) = groups.lock().unwrap().get_mut(&key) {
                q.retain(|&id| id != sub.global_id);
            }
        }
    }
    info!("Stream connection closed");
    Ok(())
}

/// Ensure a stream raft group exists in the registry (CREATE_STREAM or
/// reconciliation). Mirrors the quorum seed/join-by-min-voter pattern.
pub async fn ensure_stream(name: &str, broker: &SharedBroker, registry: &StreamRegistry) {
    if registry.read().await.contains_key(name) {
        return;
    }
    let node_id = std::env::var("RABBITMQ_RS_NODE_ID")
        .ok().and_then(|s| s.parse::<u64>().ok()).unwrap_or(1);
    let addr = std::env::var("RABBITMQ_RS_RAFT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:0".into());
    // Extract everything from the broker guard, then drop it BEFORE any await
    // (std::sync::RwLockReadGuard is not Send, so it can't cross an await).
    let (dir, meta_raft) = {
        let b = broker.read().unwrap();
        (b.data_dir().map(|d| d.stream_dir(name)), b.raft.clone())
    };
    let factory = StreamFactory { stream: name.to_string() };
    let raft_result = match &meta_raft {
        Some(mr) => {
            let members: std::collections::BTreeMap<u64, rabbit_stream::storage::Node> =
                mr.metrics().borrow()
                    .membership_config.membership().nodes()
                    .map(|(id, n)| (*id, n.clone())).collect();
            let min_voter = mr.metrics().borrow()
                .membership_config.membership().voter_ids().min();
            if min_voter == Some(node_id) {
                rabbit_stream::StreamRaft::bootstrap_group_with(node_id, members, factory, dir).await
            } else {
                rabbit_stream::StreamRaft::join_group_with(node_id, factory, dir).await
            }
        }
        None => {
            rabbit_stream::StreamRaft::bootstrap_single_with(node_id, addr, dir).await
        }
    };
    match raft_result {
        Ok(raft) => {
            if !raft.store().configured().await {
                let _ = raft.submit(rabbit_stream::StreamCommand::UpdateConfig {
                    config: rabbit_stream::StreamConfig::default(),
                }).await;
            }
            registry.write().await.insert(name.to_string(), raft);
            info!(stream = %name, "Stream raft group created");
        }
        Err(e) => error!(stream = %name, error = %e, "failed to create stream raft group"),
    }
}

/// Access check for stream operations. Streams live in the default vhost "/".
/// Unauthenticated (user=None) → deny. 对位: rabbit_access_control on stream ops.
fn stream_allowed(broker: &SharedBroker, user: &Option<String>, op: crate::access::Op, resource: &str) -> bool {
    match user {
        Some(u) => crate::access::check(&broker.read().unwrap().permissions, u, "/", op, resource),
        None => false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn process(
    frame: &Frame,
    corr: u32,
    payload: &[u8],
    users: &SharedUserStore,
    registry: &StreamRegistry,
    broker: &SharedBroker,
    groups: &StreamGroups,
    state: &mut ConnState,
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
            let user = if mechanism == "PLAIN" { auth_plain(&response, users) } else { None };
            let auth_ok = user.is_some();
            let auth_frame = Frame::response(cmd::SASL_AUTHENTICATE, command::encode_sasl_authenticate_response(corr, auth_ok));
            if auth_ok {
                state.user = user;
                vec![auth_frame, Frame::notification(cmd::TUNE, command::encode_tune(1048576, 60))]
            } else { vec![auth_frame] }
        }
        cmd::TUNE => { vec![] }
        cmd::OPEN => { vec![Frame::response(cmd::OPEN, command::encode_open_response(corr))] }
        cmd::CREATE_STREAM => {
            let name = command::decode_stream_name(payload);
            if !stream_allowed(broker, &state.user, crate::access::Op::Configure, &name) {
                return vec![Frame::response(cmd::CREATE_STREAM, command::encode_simple_response(corr, code::ACCESS_REFUSED))];
            }
            ensure_stream(&name, broker, registry).await;
            // Also replicate via metadata raft (so other nodes spawn a replica).
            let meta_raft = broker.read().unwrap().raft.clone();
            if let Some(raft) = &meta_raft {
                let _ = raft.client_write(rabbit_cluster::KhepriOp::DeclareStream {
                    name: name.clone(), max_length_bytes: None, max_age_ms: None,
                }).await;
            }
            vec![Frame::response(cmd::CREATE_STREAM, command::encode_simple_response(corr, code::OK))]
        }
        cmd::DELETE_STREAM => {
            let name = command::decode_stream_name(payload);
            registry.write().await.remove(&name);
            let meta_raft = broker.read().unwrap().raft.clone();
            if let Some(raft) = &meta_raft {
                let _ = raft.client_write(rabbit_cluster::KhepriOp::DeleteStream { name }).await;
            }
            vec![Frame::response(cmd::DELETE_STREAM, command::encode_simple_response(corr, code::OK))]
        }
        cmd::DECLARE_PUBLISHER => {
            let (pid, _ref, stream) = command::decode_declare_publisher(payload);
            state.publishers.insert(pid, stream);
            vec![Frame::response(cmd::DECLARE_PUBLISHER, command::encode_simple_response(corr, code::OK))]
        }
        cmd::DELETE_PUBLISHER => {
            let pid = payload.first().copied().unwrap_or(0);
            state.publishers.remove(&pid);
            vec![Frame::response(cmd::DELETE_PUBLISHER, command::encode_simple_response(corr, code::OK))]
        }
        cmd::QUERY_PUBLISHER_SEQUENCE => {
            vec![Frame::response(cmd::QUERY_PUBLISHER_SEQUENCE, command::encode_query_publisher_sequence_response(corr, 0))]
        }
        cmd::PUBLISH => {
            let (pid, messages) = command::decode_publish(payload);
            let stream_name = state.publishers.get(&pid).cloned().unwrap_or_default();
            if !stream_name.is_empty()
                && stream_allowed(broker, &state.user, crate::access::Op::Write, &stream_name)
            {
                if let Some(raft) = registry.read().await.get(&stream_name).cloned() {
                    let ids: Vec<u64> = messages.iter().map(|(id, _)| *id).collect();
                    for (id, body) in &messages {
                        let _ = raft.submit(rabbit_stream::StreamCommand::Append {
                            publisher: pid as u64,
                            publishing_id: *id,
                            body: Bytes::copy_from_slice(body),
                            properties: Bytes::new(),
                            filter_values: std::collections::HashMap::new(),
                        }).await;
                    }
                    debug!(stream = %stream_name, count = messages.len(), "Published");
                    vec![Frame::notification(cmd::PUBLISH_CONFIRM, command::encode_publish_confirm(pid, &ids))]
                } else { vec![] }
            } else { vec![] }
        }
        cmd::SUBSCRIBE => {
            let (sub_id, stream, _off_type, _off, _credit, props) = command::decode_subscribe(payload);
            if !stream_allowed(broker, &state.user, crate::access::Op::Read, &stream) {
                return vec![Frame::response(cmd::SUBSCRIBE, command::encode_simple_response(corr, code::ACCESS_REFUSED))];
            }
            let filter = props.iter().find(|(k, _)| k == "filter").map(|(_, v)| v.clone());
            let group = if props.iter().any(|(k, v)| k == "single active consumer" && v == "true") {
                props.iter().find(|(k, _)| k == "name").map(|(_, v)| v.clone())
            } else { None };
            // MVP: start from first_offset (the retention window start).
            let start = if let Some(raft) = registry.read().await.get(&stream).cloned() {
                raft.store().first_offset().await
            } else { 0 };
            let global_id = NEXT_SUB_GLOBAL.fetch_add(1, Ordering::Relaxed);
            if let Some(ref name) = group {
                groups
                    .lock()
                    .unwrap()
                    .entry((stream.clone(), name.clone()))
                    .or_default()
                    .push_back(global_id);
            }
            state.subscribers.insert(sub_id, Subscriber {
                stream, offset: start, filter, global_id, group,
                next_scan_offset: start,
                prefetch: Vec::new(),
            });
            vec![Frame::response(cmd::SUBSCRIBE, command::encode_simple_response(corr, code::OK))]
        }
        cmd::UNSUBSCRIBE => {
            let sub_id = payload.first().copied().unwrap_or(0);
            state.subscribers.remove(&sub_id);
            vec![Frame::response(cmd::UNSUBSCRIBE, command::encode_simple_response(corr, code::OK))]
        }
        cmd::CREDIT => {
            let (sub_id, credit) = command::decode_credit(payload);
            let read_ahead = state.read_ahead;
            if let Some(sub) = state.subscribers.get_mut(&sub_id) {
                // Single-active-consumer: only the front of the group delivers.
                if let Some(ref name) = sub.group {
                    let key = (sub.stream.clone(), name.clone());
                    let is_active = groups
                        .lock()
                        .unwrap()
                        .get(&key)
                        .map(|q| q.front() == Some(&sub.global_id))
                        .unwrap_or(false);
                    if !is_active {
                        return vec![];
                    }
                }
                let stream = sub.stream.clone();
                let filter_str = sub.filter.clone();
                // Try parsing the filter as a SQL expression (property
                // filtering); fall back to body-contains for non-SQL filters.
                let sql_expr = filter_str
                    .as_ref()
                    .and_then(|f| rabbit_stream::filter::FilterExpr::parse(f));

                if let Some(raft) = registry.read().await.get(&stream).cloned() {
                    let next_offset = raft.store().next_offset().await;

                    // ── Prefetch refill: read ahead so CREDIT serves from the
                    //    buffer. Filter is applied at refill so `prefetch` holds
                    //    only matching records. `next_scan_offset` tracks how far
                    //    we've scanned; `offset` tracks last DELIVERED. §3.3.
                    while sub.prefetch.len() < read_ahead && sub.next_scan_offset < next_offset {
                        let want = read_ahead.max(credit as usize * 4);
                        let window = raft.store().read_from(sub.next_scan_offset, want).await;
                        if window.is_empty() {
                            break;
                        }
                        // Bloom pre-check: skip an entire batch whose filter
                        // values are definitely absent.
                        if let Some(ref expr) = sql_expr {
                            let mut bloom = rabbit_stream::filter::BloomFilter::new();
                            for rec in &window {
                                for (k, v) in &rec.filter_values {
                                    bloom.insert(k, v);
                                }
                            }
                            if !bloom.might_contain_all(expr) {
                                sub.next_scan_offset = window.last().unwrap().offset + 1;
                                continue;
                            }
                        }
                        for rec in &window {
                            let matches = match (&sql_expr, &filter_str) {
                                (Some(expr), _) => expr.matches(&rec.filter_values),
                                (None, Some(f)) => rec.body.windows(f.len()).any(|w| w == f.as_bytes()),
                                (None, None) => true,
                            };
                            if matches {
                                sub.prefetch.push(rec.clone());
                            }
                        }
                        sub.next_scan_offset = window.last().unwrap().offset + 1;
                    }

                    // ── Drain up to `credit` matching records FROM the prefetch
                    //    buffer. `offset` advances to the last DELIVERED record
                    //    (fixes the prior skip bug where it jumped past the whole
                    //    scan window).
                    let take = (credit as usize).min(sub.prefetch.len());
                    let delivered: Vec<_> = sub.prefetch.drain(..take).collect();
                    if let Some(last) = delivered.last() {
                        sub.offset = last.offset + 1;
                        let bodies: Vec<Vec<u8>> = delivered.iter().map(|r| r.body.to_vec()).collect();
                        let first_off = delivered.first().unwrap().offset;
                        return vec![Frame::notification(
                            cmd::DELIVER,
                            command::encode_deliver(sub_id, first_off, &bodies),
                        )];
                    }
                }
            }
            vec![]
        }
        cmd::STORE_OFFSET => {
            let (reference, stream, offset) = command::decode_store_offset(payload);
            if let Some(raft) = registry.read().await.get(&stream).cloned() {
                let _ = raft.submit(rabbit_stream::StreamCommand::StoreOffset {
                    name: reference, stream, offset,
                }).await;
            }
            vec![]
        }
        cmd::QUERY_OFFSET => {
            let (reference, stream) = command::decode_query_offset(payload);
            let offset = if let Some(raft) = registry.read().await.get(&stream).cloned() {
                match raft.submit(rabbit_stream::StreamCommand::QueryOffset { name: reference, stream }).await {
                    Ok(rabbit_stream::ApplyOutcome::Offset { offset }) => offset,
                    _ => 0,
                }
            } else { 0 };
            vec![Frame::response(cmd::QUERY_OFFSET, command::encode_query_offset_response(corr, offset))]
        }
        cmd::HEARTBEAT => { vec![Frame::notification(cmd::HEARTBEAT, vec![])] }
        cmd::CLOSE => { vec![Frame::response(cmd::CLOSE, command::encode_close_response(corr))] }
        cmd::METADATA => {
            let names = command::decode_metadata_streams(payload);
            vec![Frame::response(cmd::METADATA, command::encode_metadata_response(corr, "127.0.0.1", 5552, &names))]
        }
        other => { warn!(cmd = other, "unhandled Stream command"); vec![] }
    }
}

fn auth_plain(response: &[u8], users: &SharedUserStore) -> Option<String> {
    if response.is_empty() || response[0] != 0 { return None; }
    let rest = &response[1..];
    let nul = rest.iter().position(|&b| b == 0)?;
    let user = std::str::from_utf8(&rest[..nul]).ok()?.to_string();
    let pass = std::str::from_utf8(&rest[nul + 1..]).ok()?;
    let store = users.read().unwrap();
    let u = store.get(&user)?;
    if crate::auth_store::verify_password(pass, &u.password) {
        Some(user)
    } else {
        None
    }
}
