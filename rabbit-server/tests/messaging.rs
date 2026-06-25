//! P2 integration tests: AMQP messaging end-to-end against the real broker.
//!
//! Drives declare/bind/publish/consume/get/ack via a minimal in-process AMQP
//! client over the NodeSup accept loop. Deterministic — no pika dependency.
//! `tests/pika_messaging.py` covers the real-client case.

use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, BasicAckArgs, BasicConsumeArgs, ExchangeDeclareArgs, QueueBindArgs,
    QueueDeclareArgs,
};
use rabbitmq_common::ExchangeType;
use bytes::Bytes;
use rabbitmq_common::AMQP_PROTOCOL_HEADER;
use rabbit_server::broker::Broker;
use rabbit_server::node_sup::serve_listener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A minimal AMQP client that completes the handshake and offers helpers for
/// messaging (declare/bind/publish/consume/get/recv).
struct AmqpClient {
    sock: TcpStream,
    rbuf: Vec<u8>,
}

impl AmqpClient {
    async fn connect_and_handshake(addr: &str) -> AmqpClient {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        sock.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
        let mut c = AmqpClient {
            sock,
            rbuf: Vec::new(),
        };
        // Connection.Start
        let _ = c.recv_frame().await;
        // StartOk (PLAIN guest/guest)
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
        })
        .await;
        // Tune
        let tune = c.recv_frame().await;
        let (cm, fm) = match tune {
            Frame::Method {
                method: AmqpMethod::ConnectionTune(a),
                ..
            } => (a.channel_max, a.frame_max),
            _ => panic!("expected Tune"),
        };
        // TuneOk (no heartbeat)
        c.send_frame(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionTuneOk(
                amqp_codec::generated::ConnectionTuneOkArgs {
                    channel_max: cm,
                    frame_max: fm,
                    heartbeat: 0,
                },
            ),
        })
        .await;
        // Open
        c.send_frame(&Frame::Method {
            channel: 0,
            method: AmqpMethod::ConnectionOpen(amqp_codec::generated::ConnectionOpenArgs {
                virtual_host: "/".into(),
                capabilities: String::new(),
                insist: false,
            }),
        })
        .await;
        let _ = c.recv_frame().await; // OpenOk
        // Channel.Open(1)
        c.send_frame(&Frame::Method {
            channel: 1,
            method: AmqpMethod::ChannelOpen(amqp_codec::generated::ChannelOpenArgs {
                out_of_band: String::new(),
            }),
        })
        .await;
        let _ = c.recv_frame().await; // ChannelOpenOk
        c
    }

    async fn send_frame(&mut self, frame: &Frame) {
        let mut buf = Vec::new();
        frame.encode(&mut buf);
        self.sock.write_all(&buf).await.unwrap();
    }

    /// Publish a message body to `exchange`/`routing_key` on channel 1.
    async fn publish(&mut self, exchange: &str, routing_key: &str, body: &[u8]) {
        self.send_frame(&Frame::Method {
            channel: 1,
            method: AmqpMethod::BasicPublish(amqp_codec::generated::BasicPublishArgs {
                ticket: 0,
                exchange: exchange.into(),
                routing_key: routing_key.into(),
                mandatory: false,
                immediate: false,
            }),
        })
        .await;
        // content header
        self.send_frame(&Frame::Header {
            channel: 1,
            body_size: body.len() as u64,
            properties: amqp_codec::generated::BasicProperties::default(),
        })
        .await;
        // content body
        self.send_frame(&Frame::Body {
            channel: 1,
            data: Bytes::copy_from_slice(body),
        })
        .await;
    }

    async fn recv_frame(&mut self) -> Frame {
        loop {
            // Try to decode a frame already buffered before reading more, so a
            // TCP-coalesced burst of frames doesn't deadlock the next recv.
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
        serve_listener(listener, Broker::shared()).await;
    });
    addr
}

async fn declare_queue(c: &mut AmqpClient, queue: &str) {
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
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv_frame().await; // QueueDeclareOk
}

async fn declare_exchange(c: &mut AmqpClient, name: &str, et: ExchangeType) {
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ExchangeDeclare(ExchangeDeclareArgs {
            ticket: 0,
            exchange: name.into(),
            type_: et.as_str().into(),
            passive: false,
            durable: false,
            auto_delete: false,
            internal: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv_frame().await; // ExchangeDeclareOk
}

async fn bind(c: &mut AmqpClient, queue: &str, exchange: &str, key: &str) {
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueBind(QueueBindArgs {
            ticket: 0,
            queue: queue.into(),
            exchange: exchange.into(),
            routing_key: key.into(),
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv_frame().await; // QueueBindOk
}

#[tokio::test]
async fn direct_publish_consume_ack() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;

    declare_exchange(&mut c, "dx", ExchangeType::Direct).await;
    declare_queue(&mut c, "q1").await;
    bind(&mut c, "q1", "dx", "rk").await;

    // Consume (manual ack).
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0,
            queue: "q1".into(),
            consumer_tag: String::new(),
            no_local: false,
            no_ack: false,
            exclusive: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv_frame().await; // ConsumeOk

    // Publish a message.
    c.publish("dx", "rk", b"hello").await;

    // Expect basic.deliver + content header + content body.
    let deliver = c.recv_frame().await;
    let delivery_tag = match deliver {
        Frame::Method {
            method: AmqpMethod::BasicDeliver(a),
            ..
        } => a.delivery_tag,
        other => panic!("expected Deliver, got {other:?}"),
    };
    let _header = c.recv_frame().await; // content header
    let body = c.recv_frame().await; // content body
    let received = match body {
        Frame::Body { data, .. } => data,
        other => panic!("expected Body, got {other:?}"),
    };
    assert_eq!(received.as_ref(), b"hello");

    // Ack the delivery.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicAck(BasicAckArgs {
            delivery_tag,
            multiple: false,
        }),
    })
    .await;
}

#[tokio::test]
async fn fanout_delivers_to_all_bound_queues() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_exchange(&mut c, "fx", ExchangeType::Fanout).await;
    declare_queue(&mut c, "qa").await;
    declare_queue(&mut c, "qb").await;
    bind(&mut c, "qa", "fx", "").await;
    bind(&mut c, "qb", "fx", "").await;

    // Register consumers BEFORE publishing so each queue has a live consumer
    // when the publish arrives (no ConsumeOk/deliver interleaving).
    for q in ["qa", "qb"] {
        c.send_frame(&Frame::Method {
            channel: 1,
            method: AmqpMethod::BasicConsume(BasicConsumeArgs {
                ticket: 0,
                queue: q.into(),
                consumer_tag: String::new(),
                no_local: false,
                no_ack: true,
                exclusive: false,
                nowait: false,
                arguments: Default::default(),
            }),
        })
        .await;
        let _ = c.recv_frame().await; // ConsumeOk
    }
    c.publish("fx", "ignored", b"hi").await;

    // Receive two deliveries (one per queue): deliver + header + body.
    for _ in 0..2 {
        let deliver = c.recv_frame().await;
        assert!(matches!(
            deliver,
            Frame::Method {
                method: AmqpMethod::BasicDeliver(_),
                ..
            }
        ));
        let _ = c.recv_frame().await; // header
        let body = c.recv_frame().await; // body
        assert!(matches!(body, Frame::Body { .. }));
    }
}

#[tokio::test]
async fn default_exchange_routes_by_queue_name() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue(&mut c, "dq").await;
    // Consume on dq with no_ack so no ack needed.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0,
            queue: "dq".into(),
            consumer_tag: String::new(),
            no_local: false,
            no_ack: true,
            exclusive: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv_frame().await; // ConsumeOk

    // Publish to default exchange "" with routing_key = queue name.
    c.publish("", "dq", b"via-default").await;
    let _ = c.recv_frame().await; // deliver
    let _ = c.recv_frame().await; // header
    let body = c.recv_frame().await;
    let received = match body {
        Frame::Body { data, .. } => data,
        other => panic!("expected Body, got {other:?}"),
    };
    assert_eq!(received.as_ref(), b"via-default");
}

#[tokio::test]
async fn basic_get_pulls_and_then_empty() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue(&mut c, "gq").await;
    c.publish("", "gq", b"one").await;

    // basic.get -> get-ok + content.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0,
            queue: "gq".into(),
            no_ack: true,
        }),
    })
    .await;
    let ok = c.recv_frame().await;
    assert!(matches!(
        ok,
        Frame::Method {
            method: AmqpMethod::BasicGetOk(_),
            ..
        }
    ));
    let _ = c.recv_frame().await; // header
    let body = c.recv_frame().await;
    assert!(matches!(body, Frame::Body { .. }));

    // basic.get again -> get-empty.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0,
            queue: "gq".into(),
            no_ack: true,
        }),
    })
    .await;
    let empty = c.recv_frame().await;
    assert!(matches!(
        empty,
        Frame::Method {
            method: AmqpMethod::BasicGetEmpty(_),
            ..
        }
    ));
}
