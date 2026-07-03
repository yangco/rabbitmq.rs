//! Heartbeat sender + receive watchdog.
//!
//! 对位: deps/rabbit/src/rabbit_heartbeat.erl. AMQP 0-9-1: when the negotiated
//! heartbeat is non-zero, a peer SHOULD send a heartbeat frame at least every
//! `heartbeat` seconds when idle, and MUST treat the peer as dead after two
//! missed heartbeats (no traffic in `2 × heartbeat` seconds).

use std::sync::Arc;
use std::time::Duration;

use amqp_codec::frame::Frame;
use ractor::ActorRef;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::debug;

use super::reader::ReaderMessage;
use super::writer::WriterMessage;

/// Shared reset signal for the receive watchdog. The reader calls
/// [`HeartbeatWatchdog::reset`] on every inbound frame.
#[derive(Clone)]
pub struct HeartbeatWatchdog {
    notify: Arc<Notify>,
}

impl Default for HeartbeatWatchdog {
    fn default() -> Self {
        Self::new()
    }
}

impl HeartbeatWatchdog {
    pub fn new() -> Self {
        HeartbeatWatchdog {
            notify: Arc::new(Notify::new()),
        }
    }
    /// Reset the watchdog's deadline (call on any inbound frame).
    pub fn reset(&self) {
        self.notify.notify_one();
    }
}

/// Start the heartbeat sender. Returns a task handle to be aborted on close.
///
/// Sends a heartbeat frame every `interval` until the writer becomes
/// unreachable. (RabbitMQ sends only when idle; sending unconditionally is
/// spec-permitted and keeps the MVP simple.)
pub fn start_sender(writer: ActorRef<WriterMessage>, interval: Duration) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        // The first tick completes immediately; skip it so we don't fire at t=0.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            if writer
                .send_message(WriterMessage::WriteFrame(Frame::Heartbeat))
                .is_err()
            {
                debug!("heartbeat sender stopping (writer gone)");
                break;
            }
        }
    })
}

/// Start the receive watchdog. If no frame resets the deadline within
/// `2 × heartbeat`, it notifies the reader of a timeout.
pub fn start_watchdog(
    reader: ActorRef<ReaderMessage>,
    watchdog: HeartbeatWatchdog,
    timeout: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(timeout) => {
                    let _ = reader.send_message(ReaderMessage::HeartbeatTimeout);
                    break;
                }
                _ = watchdog.notify.notified() => {
                    // frame arrived within the window; restart the deadline
                    continue;
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection::writer::{ConnectionWriter, WriterMessage};
    use ractor::Actor;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn sender_emits_heartbeat_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server_sock, _) = listener.accept().await.unwrap();
        let (_, write_half) = server_sock.into_split();

        let (writer, handle) = Actor::spawn(
            None,
            ConnectionWriter,
            crate::connection::writer::WriterArgs {
                write_half: Box::new(write_half),
                config: crate::connection::writer::WriterConfig {
                    batch_size: 0, // flush immediately in tests
                    flush_interval: std::time::Duration::from_millis(1),
                },
            },
        )
        .await
        .unwrap();

        let sender = start_sender(writer.clone(), Duration::from_millis(40));
        // Expect at least one heartbeat frame (8 bytes) within a short window.
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(500), client.read_exact(&mut buf))
            .await
            .expect("no heartbeat within window")
            .unwrap();
        assert_eq!(buf, [8, 0, 0, 0, 0, 0, 0, 0xCE]);

        sender.abort();
        let _ = writer.send_message(WriterMessage::Close);
        let _ = handle.await;
    }
}
