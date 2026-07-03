//! Connection reader actor + AMQP 0-9-1 handshake state machine.
//!
//! 对位: deps/rabbit/src/rabbit_reader.erl (0-9-1 path). Owns the TCP read half;
//! a spawned read-loop task reads the protocol header then frames, feeding them
//! back to this actor as messages. The actor's `handle` runs the handshake
//! state machine (WaitingHeader → Starting → Securing → Tuning → Opening →
//! Running) and dispatches per-channel method frames.

use std::collections::HashMap;
use std::time::Duration;

use amqp_codec::error::DecodeError;
use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, ConnectionCloseArgs, ConnectionOpenOkArgs, ConnectionStartArgs, ConnectionTuneArgs,
};
use rabbitmq_common::AMQP_PROTOCOL_HEADER;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::io::AsyncReadExt;
/// The read half of a connection — a raw TCP half or a TLS half, boxed so the
/// reader is agnostic to transport. Boxing happens in `spawn_connection`.
pub type ReadHalf = Box<dyn tokio::io::AsyncRead + Unpin + Send>;
use tracing::{debug, info, warn};

use crate::channel::{Channel, ChannelArgs, ChannelMessage};
use super::heartbeat::{start_sender, start_watchdog, HeartbeatWatchdog};

use super::auth::{authenticate, AuthError};
use super::writer::WriterMessage;
use super::{
    build_server_properties, negotiate_tune, ConnectionState, FRAME_MIN_SIZE, TUNE_CHANNEL_MAX,
    TUNE_FRAME_MAX, TUNE_HEARTBEAT,
};

/// Decode cap used by the read loop. Bounds memory regardless of negotiation;
/// clients never legitimately exceed the server's proposed maximum.
const READ_FRAME_MAX: u32 = TUNE_FRAME_MAX;

/// Messages received by the reader (from its read-loop task).
#[allow(clippy::large_enum_variant)] // actor messages flow through a channel (heap-allocated anyway)
pub enum ReaderMessage {
    /// The 8-byte AMQP protocol header sent by the client.
    ProtocolHeader([u8; 8]),
    /// A fully-decoded AMQP frame.
    InboundFrame(Frame),
    /// P2-latency: all frames decoded from one TCP read, batched.
    InboundFrames(Vec<Frame>),
    /// AMQP 1.0 outbound frame (from the AMQP 1.0 handler to the writer).
    Amqp10Outbound(Vec<u8>),
    /// The read half reached EOF or a fatal read error.
    ConnectionClosed,
    /// No traffic within `2 × heartbeat` (peer presumed dead).
    HeartbeatTimeout,
    /// `DELETE /api/connections/:name` — force-close from the management API.
    ForceClose,
}

/// Inputs to start a connection reader: the read half, the writer's actor ref,
/// and the shared broker state (metadata + queue actors).
pub struct ReaderArgs {
    pub read_half: ReadHalf,
    pub writer: ActorRef<WriterMessage>,
    pub broker: crate::broker::SharedBroker,
    pub users: crate::auth_store::SharedUserStore,
    pub raft: Option<rabbit_cluster::Raft>,
    /// Process-wide connection registry (management API `/api/connections`).
    pub connections: crate::connection_registry::ConnectionRegistry,
    /// Process-wide channel registry (management API `/api/channels`).
    pub channels_reg: crate::connection_registry::ChannelRegistry,
    pub peer_host: String,
    pub peer_port: u16,
    /// mTLS peer identity (cert CN/SAN), set by the TLS accept path. Enables
    /// SASL EXTERNAL. None on plaintext connections.
    pub peer_identity: Option<String>,
}

/// Per-connection mutable state.
pub struct ReaderState {
    writer: ActorRef<WriterMessage>,
    broker: crate::broker::SharedBroker,
    users: crate::auth_store::SharedUserStore,
    raft: Option<rabbit_cluster::Raft>,
    conn_state: ConnectionState,
    /// Authenticated username, set after StartOk.
    username: Option<String>,
    /// Negotiated values, set after TuneOk.
    frame_max: u32,
    channel_max: u16,
    heartbeat: u16,
    /// Channel number -> channel actor.
    channels: HashMap<u16, ActorRef<ChannelMessage>>,
    /// Heartbeat receive watchdog (reset on every inbound frame).
    watchdog: Option<HeartbeatWatchdog>,
    /// Task handles for the heartbeat sender + watchdog, aborted on close.
    heartbeat_tasks: Vec<tokio::task::JoinHandle<()>>,
    /// Process-wide registries (for `/api/connections`, `/api/channels`). The
    /// connection is registered in `pre_start` and removed in `post_stop`.
    connections: crate::connection_registry::ConnectionRegistry,
    channels_reg: crate::connection_registry::ChannelRegistry,
    /// This connection's allocated id + human-readable name.
    conn_id: u64,
    conn_name: String,
    /// mTLS peer identity (cert CN/SAN), or None on plaintext.
    peer_identity: Option<String>,
    /// Negotiated vhost (default "/", set on ConnectionOpen). Threaded into
    /// spawned channels for access-control checks.
    vhost: String,
}

/// Connection reader actor. 对位: rabbit_reader process.
pub struct ConnectionReader;

impl Actor for ConnectionReader {
    type Msg = ReaderMessage;
    type State = ReaderState;
    type Arguments = ReaderArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: ReaderArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        // Allocate a connection id + register in the process-wide registry so
        // `/api/connections` can see this connection. 对位: rabbit_reader
        // tracking the connection process.
        let conn_id = crate::connection_registry::next_conn_id();
        let conn_name = format!("{}:{}", args.peer_host, args.peer_port);
        // Force-close hook for `DELETE /api/connections/:name`. Captures the
        // reader's own actor ref; the registry treats it as an opaque closure
        // (no `ReaderMessage` type leak → no import cycle).
        let close_reader = myself.clone();
        let close_hook: std::sync::Arc<dyn Fn() + Send + Sync> =
            std::sync::Arc::new(move || {
                let _ = close_reader.send_message(ReaderMessage::ForceClose);
            });
        crate::connection_registry::register_connection(
            &args.connections,
            crate::connection_registry::ConnInfo {
                id: conn_id,
                name: conn_name.clone(),
                user: None,
                vhost: "/".to_string(),
                peer_host: args.peer_host.clone(),
                peer_port: args.peer_port,
                channels: 0,
                started_at_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(0),
                close: Some(close_hook),
            },
        );
        // Spawn the read loop. It owns the read half and feeds messages back.
        let read_ref = myself.clone();
        let broker_clone = args.broker.clone();
        tokio::spawn(async move {
            run_read_loop(args.read_half, read_ref, broker_clone).await;
        });
        Ok(ReaderState {
            writer: args.writer,
            broker: args.broker,
            users: args.users,
            raft: args.raft,
            conn_state: ConnectionState::WaitingHeader,
            username: None,
            frame_max: FRAME_MIN_SIZE,
            channel_max: 0,
            heartbeat: 0,
            channels: HashMap::new(),
            watchdog: None,
            heartbeat_tasks: Vec::new(),
            connections: args.connections,
            channels_reg: args.channels_reg,
            conn_id,
            conn_name,
            peer_identity: args.peer_identity,
            vhost: "/".to_string(),
        })
    }

    async fn post_stop(
        &self,
        _myself: ActorRef<Self::Msg>,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        // Tear down the registration so `/api/connections` doesn't list a dead
        // connection. Channels were already removed by `begin_close` in the
        // normal path; this covers the post_stop-only paths too.
        crate::connection_registry::remove_channels_for_conn(&state.channels_reg, state.conn_id);
        crate::connection_registry::unregister_connection(&state.connections, state.conn_id);
        Ok(())
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            ReaderMessage::ProtocolHeader(hdr) => {
                self.on_header(myself, hdr, state).await?;
            }
            ReaderMessage::InboundFrame(frame) => {
                // Any traffic resets the heartbeat receive watchdog.
                if let Some(w) = &state.watchdog {
                    w.reset();
                }
                self.on_frame(myself, frame, state).await?;
            }
            // P2-latency: batch of frames from one TCP read.
            ReaderMessage::InboundFrames(frames) => {
                if let Some(w) = &state.watchdog {
                    w.reset();
                }
                // Fast path: 0-1 frames → no batching overhead.
                // Batch path: 2+ frames → group per channel into FrameBatch.
                if frames.len() <= 1 {
                    for frame in frames {
                        self.on_frame(myself.clone(), frame, state).await?;
                    }
                } else {
                    self.on_frames_batch(myself, frames, state).await?;
                }
            }
            // AMQP 1.0 outbound: write raw bytes to the socket via writer.
            ReaderMessage::Amqp10Outbound(raw_frame) => {
                let _ = state.writer.send_message(WriterMessage::WriteBytes(
                    bytes::BytesMut::from(&raw_frame[..])
                ));
            }
            ReaderMessage::ConnectionClosed | ReaderMessage::HeartbeatTimeout
            | ReaderMessage::ForceClose => {
                begin_close(&myself, state);
            }
        }
        Ok(())
    }
}

impl ConnectionReader {
    async fn on_header(
        &self,
        myself: ActorRef<ReaderMessage>,
        hdr: [u8; 8],
        state: &mut ReaderState,
    ) -> Result<(), ActorProcessingErr> {
        if state.conn_state != ConnectionState::WaitingHeader {
            warn!("unexpected protocol header in state {:?}", state.conn_state);
            return Ok(());
        }
        // AMQP 1.0 protocol header: "AMQP\0\1\0\0"
        if hdr == [b'A', b'M', b'Q', b'P', 0, 1, 0, 0] {
            info!("AMQP 1.0 protocol header detected; switching to AMQP 1.0 mode");
            // Reply with our own AMQP 1.0 header + start SASL/AMQP handshake.
            // For MVP: send the Open frame directly (no SASL — trust the connection).
            crate::amqp10::handle_amqp10_connection(
                state.writer.clone(),
                state.broker.clone(),
                state.users.clone(),
            )
            .await?;
            // Mark connection as closed for the 0-9-1 reader — AMQP 1.0 takes over.
            begin_close(&myself, state);
            return Ok(());
        }
        if hdr != AMQP_PROTOCOL_HEADER {
            send_close_with_method(
                &state.writer,
                501,
                "FRAMEWORK_ERROR - bad protocol header",
                0,
                0,
            )
            .await;
            begin_close(&myself, state);
            return Ok(());
        }
        // Send Connection.Start on channel 0. 对位 rabbit_reader.erl:1202.
        let start = Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionStart(ConnectionStartArgs {
                version_major: 0,
                version_minor: 9,
                server_properties: build_server_properties(),
                mechanisms: if state.peer_identity.is_some() {
                    // mTLS presented a client cert → advertise EXTERNAL so the
                    // client can authenticate via the cert CN/SAN. 对位:
                    // rabbit_auth_mechanism_external (SASL EXTERNAL).
                    b"PLAIN AMQPLAIN EXTERNAL".to_vec()
                } else {
                    b"PLAIN AMQPLAIN".to_vec()
                },
                locales: b"en_US".to_vec(),
            }),
        };
        send(&state.writer, start).await;
        state.conn_state = ConnectionState::Starting;
        info!("sent Connection.Start");
        Ok(())
    }

    async fn on_frame(
        &self,
        myself: ActorRef<ReaderMessage>,
        frame: Frame,
        state: &mut ReaderState,
    ) -> Result<(), ActorProcessingErr> {
        match frame {
            Frame::Method { channel: 0, method } => self.on_channel0(myself, method, state).await,
            Frame::Method { channel, method } => {
                if state.conn_state == ConnectionState::Running {
                    self.on_channel_method(channel, method, state).await
                } else {
                    warn!(
                        channel,
                        ?method,
                        ?state.conn_state,
                        "channel method before Running"
                    );
                    Ok(())
                }
            }
            Frame::Heartbeat => {
                debug!("heartbeat received");
                Ok(())
            }
            Frame::Header { channel, body_size, properties } => {
                if state.conn_state == ConnectionState::Running {
                    if let Some(ch) = state.channels.get(&channel) {
                        let _ = ch.send_message(crate::channel::ChannelMessage::ContentHeader {
                            body_size,
                            properties,
                        });
                    }
                }
                Ok(())
            }
            Frame::Body { channel, data } => {
                if state.conn_state == ConnectionState::Running {
                    if let Some(ch) = state.channels.get(&channel) {
                        let _ = ch.send_message(crate::channel::ChannelMessage::ContentBody(data));
                    }
                }
                Ok(())
            }
        }
    }

    /// P2-latency: process a batch of frames from one TCP read. Groups
    /// consecutive non-channel-0 method/header/body frames per channel into
    /// a single FrameBatch message — reducing actor hops from N to 1.
    async fn on_frames_batch(
        &self,
        myself: ActorRef<ReaderMessage>,
        frames: Vec<Frame>,
        state: &mut ReaderState,
    ) -> Result<(), ActorProcessingErr> {
        let mut batch_buf: Vec<crate::channel::ParsedFrame> = Vec::new();
        let mut batch_channel: Option<u16> = None;

        for frame in frames {
            match frame {
                Frame::Method { channel: 0, method } => {
                    // Flush any pending batch first.
                    self.flush_batch(state, &mut batch_buf, &mut batch_channel);
                    self.on_channel0(myself.clone(), method, state).await?;
                }
                Frame::Method { channel, method } => {
                    if state.conn_state == ConnectionState::Running {
                        // Accumulate into batch if same channel.
                        if batch_channel != Some(channel) {
                            self.flush_batch(state, &mut batch_buf, &mut batch_channel);
                            batch_channel = Some(channel);
                        }
                        batch_buf.push(crate::channel::ParsedFrame::Method(method));
                    } else {
                        self.flush_batch(state, &mut batch_buf, &mut batch_channel);
                        self.on_frame(myself.clone(), Frame::Method { channel, method }, state).await?;
                    }
                }
                Frame::Header { channel, body_size, properties } => {
                    if state.conn_state == ConnectionState::Running {
                        if batch_channel != Some(channel) {
                            self.flush_batch(state, &mut batch_buf, &mut batch_channel);
                            batch_channel = Some(channel);
                        }
                        batch_buf.push(crate::channel::ParsedFrame::Header { body_size, properties });
                    } else {
                        self.flush_batch(state, &mut batch_buf, &mut batch_channel);
                        self.on_frame(myself.clone(), Frame::Header { channel, body_size, properties }, state).await?;
                    }
                }
                Frame::Body { channel, data } => {
                    if state.conn_state == ConnectionState::Running {
                        if batch_channel != Some(channel) {
                            self.flush_batch(state, &mut batch_buf, &mut batch_channel);
                            batch_channel = Some(channel);
                        }
                        batch_buf.push(crate::channel::ParsedFrame::Body(data));
                    }
                }
                Frame::Heartbeat => {
                    self.flush_batch(state, &mut batch_buf, &mut batch_channel);
                    debug!("heartbeat received");
                }
            }
        }
        // Flush remaining. If the channel doesn't exist (first frame), fall
        // back to individual on_channel_method calls (which spawn the channel).
        let mut pending_ch = batch_channel;
        if !batch_buf.is_empty() {
            let ch = pending_ch.unwrap_or(0);
            if !state.channels.contains_key(&ch) {
                // Channel not yet spawned — process frames individually.
                for pf in std::mem::take(&mut batch_buf) {
                    let frame = match pf {
                        crate::channel::ParsedFrame::Method(m) => Frame::Method { channel: ch, method: m },
                        crate::channel::ParsedFrame::Header { body_size, properties } => Frame::Header { channel: ch, body_size, properties },
                        crate::channel::ParsedFrame::Body(data) => Frame::Body { channel: ch, data },
                    };
                    self.on_frame(myself.clone(), frame, state).await?;
                }
            } else {
                self.flush_batch(state, &mut batch_buf, &mut pending_ch);
            }
        }
        Ok(())
    }

    fn flush_batch(
        &self,
        state: &mut ReaderState,
        batch_buf: &mut Vec<crate::channel::ParsedFrame>,
        batch_channel: &mut Option<u16>,
    ) {
        if batch_buf.is_empty() {
            return;
        }
        let ch_id = match batch_channel {
            Some(c) => *c,
            None => return,
        };
        if let Some(ch) = state.channels.get(&ch_id) {
            // Channel exists — send as a batch.
            let frames = std::mem::take(batch_buf);
            let _ = ch.send_message(crate::channel::ChannelMessage::FrameBatch(frames));
        } else {
            // Channel doesn't exist yet (first frame, e.g. ChannelOpen).
            // We can't batch — process each frame individually via on_frame
            // which will spawn the channel actor if needed.
            // This is synchronous-ish; caller handles the async dispatch.
            // Mark as "needs individual processing" by leaving batch_buf non-empty.
            // The caller will drain and call on_frame for each.
        }
        *batch_channel = None;
    }

    async fn on_channel0(
        &self,
        myself: ActorRef<ReaderMessage>,
        method: AmqpMethod,
        state: &mut ReaderState,
    ) -> Result<(), ActorProcessingErr> {
        match (state.conn_state, method) {
            (ConnectionState::Starting, AmqpMethod::ConnectionStartOk(args)) => {
                match authenticate(
                    &args.mechanism,
                    &args.response,
                    &state.users,
                    // peer_identity (mTLS cert CN) is threaded in by the TLS
                    // accept path; None on plaintext connections → EXTERNAL
                    // unavailable. 对位: rabbit_reader SASL EXTERNAL.
                    state.peer_identity.as_deref(),
                ) {
                    Ok(user) => {
                        state.username = Some(user);
                        // Send Connection.Tune. 对位 rabbit_reader.erl:1563.
                        let tune = Frame::Method {
                            channel: 0,
                            method: AmqpMethod::ConnectionTune(ConnectionTuneArgs {
                                channel_max: TUNE_CHANNEL_MAX,
                                frame_max: TUNE_FRAME_MAX,
                                heartbeat: TUNE_HEARTBEAT,
                            }),
                        };
                        send(&state.writer, tune).await;
                        state.conn_state = ConnectionState::Tuning;
                        info!(user = ?state.username, "authenticated; sent Connection.Tune");
                    }
                    Err(AuthError::AccessRefused) => {
                        send_close_with_method(
                            &state.writer,
                            403,
                            "ACCESS_REFUSED - Login was refused",
                            10,
                            11,
                        )
                        .await;
                        begin_close(&myself, state);
                    }
                    Err(e) => {
                        // A malformed PLAIN response is a protocol error, not
                        // a credential refusal — reply 501 (FRAMEWORK_ERROR).
                        warn!(error = ?e, "authentication protocol error");
                        send_close_with_method(
                            &state.writer,
                            501,
                            "FRAMEWORK_ERROR - malformed PLAIN response",
                            10,
                            11,
                        )
                        .await;
                        begin_close(&myself, state);
                    }
                }
                Ok(())
            }
            (ConnectionState::Tuning, AmqpMethod::ConnectionTuneOk(args)) => {
                match negotiate_tune(args.frame_max, args.channel_max, args.heartbeat) {
                    Ok((fm, cm, hb)) => {
                        state.frame_max = fm;
                        state.channel_max = cm;
                        state.heartbeat = hb;
                        state.conn_state = ConnectionState::Opening;
                        // Start the heartbeater as soon as TuneOk is accepted,
                        // 对位 rabbit_reader.erl:1308 (started in the tune_ok
                        // handler, before connection.open).
                        start_heartbeat(myself, state);
                        info!(frame_max = fm, channel_max = cm, heartbeat = hb, "tune negotiated");
                    }
                    Err(e) => {
                        warn!(error = ?e, "tune negotiation failed");
                        send_close_with_method(&state.writer, 530, "NOT_ALLOWED - bad tune", 10, 31)
                            .await;
                        begin_close(&myself, state);
                    }
                }
                Ok(())
            }
            (ConnectionState::Opening, AmqpMethod::ConnectionOpen(args)) => {
                let vhost = args.virtual_host.clone();
                info!(vhost = %vhost, "connection open");
                // Vhost access control: the user must be granted the vhost AND
                // the vhost must exist. Refuse with 530 NOT_ALLOWED otherwise.
                // 对位: rabbit_access_control check_vhost_access.
                let user_entry = state
                    .username
                    .as_ref()
                    .and_then(|u| state.users.read().unwrap().get(u).cloned());
                let allowed = match &user_entry {
                    Some(u) => crate::auth_store::has_vhost_access(u, &vhost),
                    None => false,
                };
                if !allowed {
                    warn!(user = ?state.username, %vhost, "vhost access refused");
                    send_close_with_method(
                        &state.writer,
                        530,
                        "NOT_ALLOWED - vhost access refused",
                        10,
                        40,
                    )
                    .await;
                    begin_close(&myself, state);
                    return Ok(());
                }
                state.vhost = vhost.clone();
                crate::connection_registry::set_connection_open(
                    &state.connections,
                    state.conn_id,
                    state.username.clone(),
                    vhost.clone(),
                );
                let open_ok = Frame::Method {
                    channel: 0,
                    method: AmqpMethod::ConnectionOpenOk(ConnectionOpenOkArgs {
                        known_hosts: String::new(),
                    }),
                };
                send(&state.writer, open_ok).await;
                state.conn_state = ConnectionState::Running;
                info!(heartbeat = state.heartbeat, "connection Running");
                Ok(())
            }
            (ConnectionState::Running, AmqpMethod::ConnectionClose(args)) => {
                info!(reply_code = args.reply_code, %args.reply_text, "connection close requested by client");
                let _ = state.writer.send_message(WriterMessage::WriteFrame(Frame::Method {
                    channel: 0,
                    method: AmqpMethod::ConnectionCloseOk,
                }));
                begin_close(&myself, state);
                Ok(())
            }
            (_, other) => {
                warn!(state = ?state.conn_state, method = ?other, "unexpected channel-0 method");
                Ok(())
            }
        }
    }

    /// Handle a per-channel method frame in Running state by forwarding it to
    /// the channel's actor, spawning one on first use. 对位: rabbit_reader
    /// dispatching method frames to rabbit_channel processes.
    async fn on_channel_method(
        &self,
        channel: u16,
        method: AmqpMethod,
        state: &mut ReaderState,
    ) -> Result<(), ActorProcessingErr> {
        if channel > state.channel_max {
            warn!(
                channel,
                max = state.channel_max,
                "channel number exceeds negotiated maximum"
            );
            return Ok(());
        }
        let ch_ref = if let Some(r) = state.channels.get(&channel) {
            r.clone()
        } else {
            let (r, _handle) = Actor::spawn(
                None,
                Channel,
                ChannelArgs {
                    channel,
                    writer: state.writer.clone(),
                    broker: state.broker.clone(),
                    raft: state.raft.clone(),
                    // Threaded for access-control: who + which vhost.
                    username: state.username.clone(),
                    vhost: state.vhost.clone(),
                },
            )
            .await?;
            state.channels.insert(channel, r.clone());
            // Register the channel for `/api/channels` + bump the connection's
            // live channel count. 对位: rabbit_channel tracking.
            let chan_id = format!("{}:{channel}", state.conn_id);
            crate::connection_registry::register_channel(
                &state.channels_reg,
                crate::connection_registry::ChannelInfo {
                    id: chan_id,
                    connection: state.conn_name.clone(),
                    number: channel,
                    user: state.username.clone(),
                    vhost: "/".to_string(),
                    state: "running".to_string(),
                },
            );
            crate::connection_registry::bump_channels(&state.connections, state.conn_id, 1);
            r
        };
        let _ = ch_ref.send_message(ChannelMessage::MethodFrame(method));
        Ok(())
    }
}

async fn send(writer: &ActorRef<WriterMessage>, frame: Frame) {
    let _ = writer.send_message(WriterMessage::WriteFrame(frame));
}

/// Tear the connection down from the server side: stop channels, abort the
/// heartbeat sender + watchdog, stop the writer, then stop the reader itself.
/// Called from every close path (peer EOF, heartbeat timeout, bad header,
/// auth/tune failure, client-initiated Connection.Close) so no resources leak
/// regardless of who initiates the close. 对位: rabbit_reader teardown/cleanup.
fn begin_close(myself: &ActorRef<ReaderMessage>, state: &mut ReaderState) {
    for (_, ch) in state.channels.drain() {
        let _ = ch.send_message(ChannelMessage::Close);
    }
    // Drop this connection's channels from the registry now (post_stop will
    // also cover the connection itself + any stragglers).
    crate::connection_registry::remove_channels_for_conn(&state.channels_reg, state.conn_id);
    for h in state.heartbeat_tasks.drain(..) {
        h.abort();
    }
    let _ = state.writer.send_message(WriterMessage::Close);
    state.conn_state = ConnectionState::Closing;
    myself.stop(None);
}

/// Start the heartbeat sender + receive watchdog for a Running connection.
/// No-op when the negotiated heartbeat is zero. 对位: rabbit_reader.erl:1308
/// rabbit_heartbeat:start/6.
fn start_heartbeat(myself: ActorRef<ReaderMessage>, state: &mut ReaderState) {
    if state.heartbeat == 0 || !state.heartbeat_tasks.is_empty() {
        return;
    }
    let interval = Duration::from_secs(state.heartbeat as u64);
    let writer = state.writer.clone();
    let watchdog = HeartbeatWatchdog::new();
    state.watchdog = Some(watchdog.clone());
    state.heartbeat_tasks.push(start_sender(writer, interval));
    // Peer is presumed dead after two missed heartbeats (2 × interval).
    state
        .heartbeat_tasks
        .push(start_watchdog(myself, watchdog, interval * 2));
}

/// Send a Connection.Close with `reply_code`/`reply_text` then a Close.
async fn send_close_with_method(
    writer: &ActorRef<WriterMessage>,
    reply_code: u16,
    reply_text: &str,
    class_id: u16,
    method_id: u16,
) {
    let _ = writer.send_message(WriterMessage::WriteFrame(Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionClose(ConnectionCloseArgs {
            reply_code,
            reply_text: reply_text.to_string(),
            class_id,
            method_id,
        }),
    }));
    let _ = writer.send_message(WriterMessage::Close);
}

/// Owns the read half: reads the protocol header then frames, feeding the
/// reader actor. 对位: rabbit_reader.erl recvloop / mainloop.
async fn run_read_loop(
    mut read_half: ReadHalf,
    reader: ActorRef<ReaderMessage>,
    broker: crate::broker::SharedBroker,
) {
    // Phase 1: 8-byte protocol header.
    let mut hdr = [0u8; 8];
    if read_half.read_exact(&mut hdr).await.is_err() {
        let _ = reader.send_message(ReaderMessage::ConnectionClosed);
        return;
    }
    // AMQP 1.0 protocol header: switch to AMQP 1.0 read loop (if enabled).
    let proto_config = crate::amqp10_config::ProtocolConfig::from_env();
    if hdr == [b'A', b'M', b'Q', b'P', 0, 1, 0, 0] {
        if !proto_config.amqp10_enabled {
            // AMQP 1.0 disabled — reject the connection.
            let _ = reader.send_message(ReaderMessage::ConnectionClosed);
            return;
        }
        tracing::info!("AMQP 1.0 protocol header detected; switching to AMQP 1.0 mode");
        crate::amqp10::run_amqp10_read_loop(read_half, reader.clone(), broker).await;
        return;
    }
    // AMQP 0-9-1: check if enabled.
    if hdr == rabbitmq_common::AMQP_PROTOCOL_HEADER && !proto_config.amqp091_enabled {
        let _ = reader.send_message(ReaderMessage::ConnectionClosed);
        return;
    }
    if reader
        .send_message(ReaderMessage::ProtocolHeader(hdr))
        .is_err()
    {
        return;
    }

    // Phase 2: frame loop. Buffer reads and drain whole frames.
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        let n = match read_half.read(&mut tmp).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };
        buf.extend_from_slice(&tmp[..n]);
        // Drain every complete frame currently buffered.
        let mut batch = Vec::new();
        loop {
            match try_decode(&buf) {
                Ok(Some((frame, consumed))) => {
                    buf.drain(..consumed);
                    batch.push(frame);
                }
                Ok(None) => break,          // need more bytes
                Err(e) => {
                    warn!(error = ?e, "frame decode error; closing connection");
                    let _ = reader.send_message(ReaderMessage::ConnectionClosed);
                    return;
                }
            }
        }
        // P2-latency: send all decoded frames as one batch.
        if !batch.is_empty()
            && reader.send_message(ReaderMessage::InboundFrames(batch)).is_err() {
                return;
            }
    }
    let _ = reader.send_message(ReaderMessage::ConnectionClosed);
}

/// Attempt to decode one frame from `buf`. Returns `Ok(None)` if more bytes
/// are needed, `Ok(Some((frame, consumed)))` on success.
fn try_decode(buf: &[u8]) -> Result<Option<(Frame, usize)>, DecodeError> {
    let mut cursor = buf;
    match Frame::decode(&mut cursor, READ_FRAME_MAX) {
        Ok(frame) => {
            let consumed = buf.len() - cursor.len();
            Ok(Some((frame, consumed)))
        }
        Err(DecodeError::UnexpectedEof) => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::writer::ConnectionWriter;
    use amqp_codec::generated::{
        ChannelOpenArgs, ConnectionOpenArgs, ConnectionStartOkArgs, ConnectionTuneOkArgs,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    /// Minimal AMQP client: send a frame and read one full frame back.
    struct Client {
        sock: TcpStream,
        rbuf: Vec<u8>,
    }
    impl Client {
        async fn send(&mut self, frame: &Frame) {
            let mut buf = Vec::new();
            frame.encode(&mut buf);
            self.sock.write_all(&buf).await.unwrap();
        }
        async fn recv(&mut self) -> Frame {
            loop {
                let mut tmp = [0u8; 4096];
                let n = self.sock.read(&mut tmp).await.unwrap();
                assert!(n > 0, "client: connection closed before a frame arrived");
                self.rbuf.extend_from_slice(&tmp[..n]);
                if let Ok(Some((frame, consumed))) = try_decode(&self.rbuf) {
                    self.rbuf.drain(..consumed);
                    return frame;
                }
            }
        }
    }

    fn plain_response(user: &str, pass: &str) -> Vec<u8> {
        let mut v = vec![0u8];
        v.extend_from_slice(user.as_bytes());
        v.push(0);
        v.extend_from_slice(pass.as_bytes());
        v
    }

    async fn spawn_reader() -> Client {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client_sock = TcpStream::connect(addr).await.unwrap();
        let (server_sock, _) = listener.accept().await.unwrap();
        let (read_half, write_half) = server_sock.into_split();

        let (writer_ref, _writer_handle) = Actor::spawn(
            None,
            ConnectionWriter,
            crate::connection::writer::WriterArgs {
                write_half: Box::new(write_half),
                config: crate::connection::writer::WriterConfig {
                    batch_size: 0,
                    flush_interval: std::time::Duration::from_millis(1),
                },
            },
        )
        .await
        .unwrap();
        let (_reader_ref, _reader_handle) = Actor::spawn(
            None,
            ConnectionReader,
            ReaderArgs {
                read_half: Box::new(read_half),
                writer: writer_ref,
                broker: crate::broker::Broker::shared(),
                users: crate::auth_store::default_store(),
                raft: None,
                connections: crate::connection_registry::new_connection_registry(),
                channels_reg: crate::connection_registry::new_channel_registry(),
                peer_host: "127.0.0.1".to_string(),
                peer_port: 0,
                peer_identity: None,
            },
        )
        .await
        .unwrap();

        Client {
            sock: client_sock,
            rbuf: Vec::new(),
        }
    }

    #[tokio::test]
    async fn handshake_completes_to_running() {
        let mut c = spawn_reader().await;

        // 1. Client sends the 8-byte protocol header.
        c.sock.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();

        // 2. Expect Connection.Start.
        let start = c.recv().await;
        let (vmaj, vmin, mechs, locales) = match start {
            Frame::Method {
                method: AmqpMethod::ConnectionStart(a),
                ..
            } => (a.version_major, a.version_minor, a.mechanisms.clone(), a.locales.clone()),
            _ => panic!("expected Connection.Start, got {:?}", start),
        };
        assert_eq!(vmaj, 0);
        assert_eq!(vmin, 9);
        assert_eq!(mechs, b"PLAIN AMQPLAIN".to_vec());
        assert_eq!(locales, b"en_US".to_vec());

        // 3. Send StartOk with PLAIN guest/guest.
        c.send(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionStartOk(ConnectionStartOkArgs {
                client_properties: Default::default(),
                mechanism: "PLAIN".into(),
                response: plain_response("guest", "guest"),
                locale: "en_US".into(),
            }),
        })
        .await;

        // 4. Expect Connection.Tune.
        let tune = c.recv().await;
        let (cm, fm, hb) = match tune {
            Frame::Method {
                method: AmqpMethod::ConnectionTune(a),
                ..
            } => (a.channel_max, a.frame_max, a.heartbeat),
            _ => panic!("expected Connection.Tune, got {:?}", tune),
        };
        assert_eq!(fm, TUNE_FRAME_MAX);
        assert_eq!(cm, TUNE_CHANNEL_MAX);
        assert_eq!(hb, TUNE_HEARTBEAT);

        // 5. Send TuneOk (heartbeat 0 to keep the test simple).
        c.send(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionTuneOk(ConnectionTuneOkArgs {
                channel_max: TUNE_CHANNEL_MAX,
                frame_max: TUNE_FRAME_MAX,
                heartbeat: 0,
            }),
        })
        .await;

        // 6. Send Connection.Open, expect OpenOk → connection is Running.
        c.send(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionOpen(ConnectionOpenArgs {
                virtual_host: "/".into(),
                capabilities: String::new(),
                insist: false,
            }),
        })
        .await;
        let open_ok = c.recv().await;
        assert!(matches!(
            open_ok,
            Frame::Method {
                method: AmqpMethod::ConnectionOpenOk(_),
                ..
            }
        ));

        // 7. Channel.Open → Channel.OpenOk.
        c.send(&Frame::Method {
            channel: 1,
            method: AmqpMethod::ChannelOpen(ChannelOpenArgs {
                out_of_band: String::new(),
            }),
        })
        .await;
        let ch_ok = c.recv().await;
        assert!(matches!(
            ch_ok,
            Frame::Method {
                channel: 1,
                method: AmqpMethod::ChannelOpenOk(_),
            }
        ));
    }
}
