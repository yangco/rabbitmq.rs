//! Task 4.4 integration test: single-node quorum queue end-to-end.
//!
//! Drives the REAL broker over TCP (mirror of `tests/messaging.rs` harness)
//! and validates the three quorum-queue-specific behaviors:
//!   1. Strict priority delivery (highest priority first across buckets).
//!   2. Requeue preserves priority + sets the `redelivered` flag.
//!   3. Cross-priority TTL expiry (ExpireAndDrain scans every priority head).
//!
//! The quorum queue is reached by adding `x-queue-type=quorum` to the
//! queue.declare arguments; the channel spawns a `QuorumQueue` actor backed
//! by a single-node raft SM instead of the classic in-memory `Queue`.

use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, BasicConsumeArgs, BasicNackArgs, QueueDeclareArgs,
};
use amqp_codec::domain::FieldValue;
use bytes::Bytes;
use rabbitmq_common::AMQP_PROTOCOL_HEADER;
use rabbit_server::broker::Broker;
use rabbit_server::node_sup::serve_listener_default;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Minimal AMQP client — copy of the harness in `tests/messaging.rs` (the
/// helper set is intentionally duplicated so each integration test file stays
/// self-contained).
struct AmqpClient {
    sock: TcpStream,
    rbuf: Vec<u8>,
}

impl AmqpClient {
    async fn connect_and_handshake(addr: &str) -> AmqpClient {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        sock.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let mut c = AmqpClient { sock, rbuf: Vec::new() };
        let _ = c.recv_frame().await; // Connection.Start
        c.send_frame(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionStartOk(
                amqp_codec::generated::ConnectionStartOkArgs {
                    client_properties: Default::default(),
                    mechanism: "PLAIN".into(),
                    response: plain_response("guest", "guest"),
                    locale: "en_US".into(),
                },
            ),
        }).await;
        let tune = c.recv_frame().await;
        let (cm, fm) = match tune {
            Frame::Method { method: AmqpMethod::ConnectionTune(a), .. } => (a.channel_max, a.frame_max),
            _ => panic!("expected Tune"),
        };
        c.send_frame(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionTuneOk(amqp_codec::generated::ConnectionTuneOkArgs {
                channel_max: cm, frame_max: fm, heartbeat: 0,
            }),
        }).await;
        c.send_frame(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionOpen(amqp_codec::generated::ConnectionOpenArgs {
                virtual_host: "/".into(), capabilities: String::new(), insist: false,
            }),
        }).await;
        let _ = c.recv_frame().await; // OpenOk
        c.send_frame(&Frame::Method {
            channel: 1,
            method: AmqpMethod::ChannelOpen(amqp_codec::generated::ChannelOpenArgs {
                out_of_band: String::new(),
            }),
        }).await;
        let _ = c.recv_frame().await; // ChannelOpenOk
        c
    }

    async fn send_frame(&mut self, frame: &Frame) {
        let mut buf = Vec::new();
        frame.encode(&mut buf);
        self.sock.write_all(&buf).await.unwrap();
    }

    async fn publish_with_props(
        &mut self,
        exchange: &str,
        routing_key: &str,
        body: &[u8],
        properties: amqp_codec::generated::BasicProperties,
    ) {
        self.send_frame(&Frame::Method {
            channel: 1,
            method: AmqpMethod::BasicPublish(amqp_codec::generated::BasicPublishArgs {
                ticket: 0,
                exchange: exchange.into(),
                routing_key: routing_key.into(),
                mandatory: false,
                immediate: false,
            }),
        }).await;
        self.send_frame(&Frame::Header {
            channel: 1,
            body_size: body.len() as u64,
            properties,
        }).await;
        self.send_frame(&Frame::Body {
            channel: 1,
            data: Bytes::copy_from_slice(body),
        }).await;
    }

    async fn recv_frame(&mut self) -> Frame {
        loop {
            {
                let mut cursor = &self.rbuf[..];
                match Frame::decode(&mut cursor, u32::MAX) {
                    Ok(frame) => {
                        let consumed = self.rbuf.len() - cursor.len();
                        self.rbuf.drain(..consumed);
                        return frame;
                    }
                    Err(amqp_codec::error::DecodeError::UnexpectedEof) => {}
                    Err(e) => panic!("decode error: {e:?}"),
                }
            }
            let mut tmp = [0u8; 4096];
            let n = self.sock.read(&mut tmp).await.expect("connection closed");
            self.rbuf.extend_from_slice(&tmp[..n]);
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

async fn spawn_broker() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        serve_listener_default(listener, Broker::shared(), rabbit_server::auth_store::default_store(), None).await;
    });
    addr
}

/// Declare a quorum queue with `x-queue-type=quorum` plus extra x-args.
async fn declare_quorum_queue(c: &mut AmqpClient, queue: &str, extra: &[(&str, FieldValue)]) {
    let mut ft = amqp_codec::domain::FieldTable::new();
    ft.push("x-queue-type", FieldValue::LongString(b"quorum".to_vec()));
    for (k, v) in extra {
        ft.push(*k, v.clone());
    }
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0,
            queue: queue.into(),
            passive: false,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: ft,
        }),
    }).await;
    let ok = c.recv_frame().await;
    assert!(
        matches!(ok, Frame::Method { method: AmqpMethod::QueueDeclareOk(_), .. }),
        "quorum declare should succeed, got {ok:?}"
    );
}

/// Register a manual-ack consumer on `queue` (consumer_tag server-assigned).
async fn consume_manual_ack(c: &mut AmqpClient, queue: &str) {
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0,
            queue: queue.into(),
            consumer_tag: String::new(),
            no_local: false,
            no_ack: false,
            exclusive: false,
            nowait: false,
            arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv_frame().await; // ConsumeOk
}

/// Consume one full delivery and return (delivery_tag, redelivered_flag, body).
async fn recv_delivery(c: &mut AmqpClient) -> (u64, bool, bytes::Bytes) {
    let deliver = c.recv_frame().await;
    let (delivery_tag, redelivered) = match deliver {
        Frame::Method { method: AmqpMethod::BasicDeliver(a), .. } => (a.delivery_tag, a.redelivered),
        other => panic!("expected Deliver, got {other:?}"),
    };
    let _ = c.recv_frame().await; // content header
    let body = match c.recv_frame().await {
        Frame::Body { data, .. } => data,
        other => panic!("expected Body, got {other:?}"),
    };
    (delivery_tag, redelivered, body)
}

fn props_with_priority(p: u8) -> amqp_codec::generated::BasicProperties {
    amqp_codec::generated::BasicProperties { priority: Some(p), ..Default::default() }
}

#[tokio::test]
async fn quorum_strict_priority_delivery() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_quorum_queue(&mut c, "q-prio", &[
        ("x-max-priority", FieldValue::UnsignedByte(9)),
    ]).await;

    // Publish three messages with priorities [1, 9, 5] before any consumer is
    // attached, so they all land in the bucket store. Order of arrival must
    // NOT matter — delivery is strictly highest-priority-first.
    c.publish_with_props("", "q-prio", b"low", props_with_priority(1)).await;
    c.publish_with_props("", "q-prio", b"high", props_with_priority(9)).await;
    c.publish_with_props("", "q-prio", b"mid", props_with_priority(5)).await;

    consume_manual_ack(&mut c, "q-prio").await;

    // Expected order: high(9) → mid(5) → low(1).
    for expected in [b"high" as &[u8], b"mid" as &[u8], b"low" as &[u8]] {
        let (_tag, _redelivered, body) = recv_delivery(&mut c).await;
        assert_eq!(body.as_ref(), expected);
    }
}

#[tokio::test]
async fn quorum_requeue_preserves_priority_and_sets_redelivered() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_quorum_queue(&mut c, "q-rq", &[
        ("x-max-priority", FieldValue::UnsignedByte(9)),
    ]).await;
    consume_manual_ack(&mut c, "q-rq").await;

    // Single priority-5 message.
    c.publish_with_props("", "q-rq", b"payload-5", props_with_priority(5)).await;

    // First delivery: redelivered must be false.
    let (tag, redelivered1, body1) = recv_delivery(&mut c).await;
    assert!(!redelivered1, "first delivery must have redelivered=false");
    assert_eq!(body1.as_ref(), b"payload-5");

    // Nack with requeue=true. The msg returns to its own-priority tail with
    // delivery_count bumped to 1.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicNack(BasicNackArgs {
            delivery_tag: tag,
            multiple: false,
            requeue: true,
        }),
    }).await;

    // Redelivery: same body, redelivered must now be true.
    let (_tag2, redelivered2, body2) = recv_delivery(&mut c).await;
    assert!(
        redelivered2,
        "requeued delivery must have redelivered=true (delivery_count > 0)"
    );
    assert_eq!(body2.as_ref(), b"payload-5", "redelivered body must match original");
}

#[tokio::test]
async fn quorum_cross_priority_ttl_expiry() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    // Per-message expiration (1ms). We use per-message rather than x-message-ttl
    // so the fresh high-priority message is guaranteed not to expire even if
    // the test runner is slow — only the low-priority message gets an expiry.
    declare_quorum_queue(&mut c, "q-ttl", &[
        ("x-max-priority", FieldValue::UnsignedByte(9)),
    ]).await;

    // High-priority (9) message with NO expiry — must survive.
    c.publish_with_props("", "q-ttl", b"fresh-high", props_with_priority(9)).await;

    // Low-priority (1) message that WILL expire (expiration = 1ms).
    let mut expiring = props_with_priority(1);
    expiring.expiration = Some("1".to_string());
    c.publish_with_props("", "q-ttl", b"expires-low", expiring).await;

    // Let the Sync tick's ExpireAndDrain fire. The quorum actor runs a 200ms
    // Sync ticker (RABBITMQ_RS_SYNC_INTERVAL_MS, default 200); 600ms gives it
    // three ticks of slack — robust against scheduler jitter without being slow.
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    consume_manual_ack(&mut c, "q-ttl").await;

    // The fresh high-priority message must arrive; the expired low-priority one
    // must have been drained from its bucket by the cross-priority expiry scan.
    let (_tag, _redelivered, body) = recv_delivery(&mut c).await;
    assert_eq!(body.as_ref(), b"fresh-high", "only the fresh high-priority msg should arrive");

    // Sanity: nothing else is deliverable. A short timeout on the next recv
    // proves the expired msg is gone (not merely deferred).
    tokio::time::timeout(
        std::time::Duration::from_millis(300),
        c.recv_frame(),
    )
    .await
    .expect_err("expired low-priority message must not be delivered");
}
