//! Connection writer actor.
//!
//! 对位: deps/rabbit/src/rabbit_amqp_writer.erl. Owns the TCP write half and
//! serializes all outbound frames through a single actor so concurrent writers
//! never interleave on the socket.
//!
//! **P-perf: configurable batch coalescing.** Multiple WriteFrame messages are
//! accumulated in an internal buffer and flushed in a single `write_all` call
//! when either `batch_size` frames are queued or `flush_interval` elapses.
//! This reduces TCP syscalls dramatically under high throughput.

use std::io;
use std::time::Duration;

use amqp_codec::frame::Frame;
use bytes::BytesMut;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::io::AsyncWriteExt;

/// The write half of a connection — a raw TCP half or a TLS half, boxed so the
/// writer is agnostic to transport. Set by `spawn_connection`.
pub type WriteHalf = Box<dyn tokio::io::AsyncWrite + Unpin + Send>;

/// Messages accepted by the connection writer.
#[allow(clippy::large_enum_variant)] // actor messages flow through a channel (heap-allocated anyway)
pub enum WriterMessage {
    /// Encode and accumulate one AMQP frame.
    WriteFrame(Frame),
    /// Write pre-encoded bytes directly (P1-latency: coalesced deliver+header+body).
    WriteBytes(bytes::BytesMut),
    /// Flush the accumulated buffer to the socket immediately.
    Flush,
    /// Shut the write half down and stop the actor.
    Close,
}

/// Configuration for writer batch coalescing.
#[derive(Debug, Clone)]
pub struct WriterConfig {
    /// Maximum frames to accumulate before flushing (0 = flush on every frame).
    pub batch_size: usize,
    /// Maximum time to wait before flushing even if batch isn't full.
    pub flush_interval: Duration,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            batch_size: 0,
            flush_interval: Duration::from_millis(1),
        }
    }
}

impl WriterConfig {
    /// Parse from environment variables.
    /// - `RABBITMQ_RS_WRITER_BATCH_SIZE`: frames per batch (default 32).
    /// - `RABBITMQ_RS_WRITER_FLUSH_MS`: flush interval in ms (default 1).
    pub fn from_env() -> Self {
        let batch_size = std::env::var("RABBITMQ_RS_WRITER_BATCH_SIZE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(32);
        let flush_ms = std::env::var("RABBITMQ_RS_WRITER_FLUSH_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1);
        Self {
            batch_size,
            flush_interval: Duration::from_millis(flush_ms),
        }
    }
}

/// Connection writer actor. 对位: rabbit_amqp_writer process.
pub struct ConnectionWriter;

/// Inputs to start a writer.
pub struct WriterArgs {
    pub write_half: WriteHalf,
    pub config: WriterConfig,
}

/// Per-connection writer state.
pub struct WriterState {
    write_half: WriteHalf,
    config: WriterConfig,
    /// Accumulated frame buffer.
    buf: BytesMut,
    /// Frames currently in the buffer.
    pending: usize,
}

impl WriterState {
    async fn flush(&mut self) -> Result<(), ActorProcessingErr> {
        if self.pending == 0 {
            return Ok(());
        }
        self.write_half.write_all(&self.buf).await.map_err(map_io)?;
        self.buf.clear();
        self.pending = 0;
        Ok(())
    }
}

impl Actor for ConnectionWriter {
    type Msg = WriterMessage;
    type State = WriterState;
    type Arguments = WriterArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: WriterArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        // Spawn a periodic flush timer.
        if args.config.batch_size > 0 {
            let flush_ref = myself.clone();
            let interval = args.config.flush_interval;
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.tick().await; // skip immediate
                loop {
                    ticker.tick().await;
                    if flush_ref.send_message(WriterMessage::Flush).is_err() {
                        break;
                    }
                }
            });
        }
        Ok(WriterState {
            write_half: args.write_half,
            config: args.config,
            buf: BytesMut::with_capacity(8192),
            pending: 0,
        })
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            WriterMessage::WriteFrame(frame) => {
                frame.encode(&mut state.buf);
                state.pending += 1;
                if state.config.batch_size == 0 || state.pending >= state.config.batch_size {
                    state.flush().await?;
                }
            }
            WriterMessage::WriteBytes(pre_encoded) => {
                // P1-latency: pre-encoded bytes from a coalesced deliver; write immediately.
                state.buf.extend_from_slice(&pre_encoded);
                state.pending += 1;
                if state.config.batch_size == 0 || state.pending >= state.config.batch_size {
                    state.flush().await?;
                }
            }
            WriterMessage::Flush => {
                state.flush().await?;
            }
            WriterMessage::Close => {
                let _ = state.flush().await;
                let _ = state.write_half.shutdown().await;
                myself.stop(None);
            }
        }
        Ok(())
    }
}

fn map_io(e: io::Error) -> ActorProcessingErr {
    e.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn writer_serializes_frame_to_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server_sock, _) = listener.accept().await.unwrap();
        let (_, server_write) = server_sock.into_split();

        let (writer_ref, handle) = Actor::spawn(
            None,
            ConnectionWriter,
            WriterArgs {
                write_half: Box::new(server_write),
                config: WriterConfig { batch_size: 0, flush_interval: Duration::from_millis(1) },
            },
        )
        .await
        .unwrap();

        writer_ref
            .send_message(WriterMessage::WriteFrame(Frame::Heartbeat))
            .unwrap();

        let mut buf = [0u8; 8];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf, [8, 0, 0, 0, 0, 0, 0, 0xCE]);

        writer_ref.send_message(WriterMessage::Close).unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn writer_batches_multiple_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server_sock, _) = listener.accept().await.unwrap();
        let (_, server_write) = server_sock.into_split();

        let (writer_ref, handle) = Actor::spawn(
            None,
            ConnectionWriter,
            WriterArgs {
                write_half: Box::new(server_write),
                config: WriterConfig { batch_size: 10, flush_interval: Duration::from_millis(50) },
            },
        )
        .await
        .unwrap();

        // Send 5 heartbeats (below batch threshold).
        for _ in 0..5 {
            writer_ref
                .send_message(WriterMessage::WriteFrame(Frame::Heartbeat))
                .unwrap();
        }

        // They should be flushed by the timer within 100ms.
        let mut buf = vec![0u8; 40]; // 5 × 8 bytes
        tokio::time::timeout(Duration::from_millis(200), client.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        for chunk in buf.chunks_exact(8) {
            assert_eq!(chunk, [8, 0, 0, 0, 0, 0, 0, 0xCE]);
        }

        writer_ref.send_message(WriterMessage::Close).unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn writer_flushes_on_batch_threshold() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server_sock, _) = listener.accept().await.unwrap();
        let (_, server_write) = server_sock.into_split();

        let (writer_ref, handle) = Actor::spawn(
            None,
            ConnectionWriter,
            WriterArgs {
                write_half: Box::new(server_write),
                // Flush every 3 frames.
                config: WriterConfig { batch_size: 3, flush_interval: Duration::from_secs(60) },
            },
        )
        .await
        .unwrap();

        // Send 3 heartbeats — should trigger immediate flush (batch_size=3).
        for _ in 0..3 {
            writer_ref
                .send_message(WriterMessage::WriteFrame(Frame::Heartbeat))
                .unwrap();
        }

        let mut buf = [0u8; 24]; // 3 × 8 bytes
        tokio::time::timeout(Duration::from_millis(500), client.read_exact(&mut buf))
            .await
            .unwrap()
            .unwrap();
        for chunk in buf.chunks_exact(8) {
            assert_eq!(chunk, [8, 0, 0, 0, 0, 0, 0, 0xCE]);
        }

        writer_ref.send_message(WriterMessage::Close).unwrap();
        handle.await.unwrap();
    }
}
