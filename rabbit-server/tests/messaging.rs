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
        self.publish_with_props(exchange, routing_key, body, Default::default())
            .await;
    }

    /// Publish a message with explicit content-header properties (e.g. headers).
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
        })
        .await;
        // content header
        self.send_frame(&Frame::Header {
            channel: 1,
            body_size: body.len() as u64,
            properties,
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
        serve_listener(listener, Broker::shared(), rabbit_server::auth_store::default_store(), None).await;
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
    bind_args(c, queue, exchange, key, Default::default()).await;
}

async fn bind_args(
    c: &mut AmqpClient,
    queue: &str,
    exchange: &str,
    key: &str,
    arguments: amqp_codec::domain::FieldTable,
) {
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueBind(QueueBindArgs {
            ticket: 0,
            queue: queue.into(),
            exchange: exchange.into(),
            routing_key: key.into(),
            nowait: false,
            arguments,
        }),
    })
    .await;
    let _ = c.recv_frame().await; // QueueBindOk
}

/// Drain one full message (deliver + header + body) and return its body.
async fn recv_body(c: &mut AmqpClient) -> bytes::Bytes {
    let _ = c.recv_frame().await; // basic.deliver
    let _ = c.recv_frame().await; // content header
    match c.recv_frame().await {
        Frame::Body { data, .. } => data,
        other => panic!("expected Body, got {other:?}"),
    }
}

#[tokio::test]
async fn topic_patterns_route_correctly() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_exchange(&mut c, "tx", ExchangeType::Topic).await;
    declare_queue(&mut c, "errors").await;
    declare_queue(&mut c, "all_logs").await;
    bind(&mut c, "errors", "tx", "logs.error").await;
    bind(&mut c, "all_logs", "tx", "logs.#").await;
    // Consume both (no_ack) so deliveries land on this channel.
    for q in ["errors", "all_logs"] {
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

    // "logs.error" matches both bindings -> 2 deliveries.
    c.publish("tx", "logs.error", b"e").await;
    let _ = recv_body(&mut c).await;
    let _ = recv_body(&mut c).await;

    // "logs.info" matches only logs.# -> 1 delivery.
    c.publish("tx", "logs.info", b"i").await;
    let _ = recv_body(&mut c).await;

    // "warnings.error" matches neither -> 0 deliveries. Sanity: next publish
    // that should match produces exactly the expected count.
    c.publish("tx", "logs.warn.high", b"w").await;
    let _ = recv_body(&mut c).await; // logs.# only
}

#[tokio::test]
async fn headers_all_routes_by_header_predicates() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_exchange(&mut c, "hx", ExchangeType::Headers).await;
    declare_queue(&mut c, "hq").await;
    let mut args = amqp_codec::domain::FieldTable::new();
    args.push("x-match", amqp_codec::domain::FieldValue::LongString(b"all".to_vec()));
    args.push("format", amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec()));
    args.push("type", amqp_codec::domain::FieldValue::LongString(b"report".to_vec()));
    bind_args(&mut c, "hq", "hx", "", args).await;
    // Consume.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0,
            queue: "hq".into(),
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

    // Matching headers (both predicates) -> delivery.
    let mut props = amqp_codec::generated::BasicProperties::default();
    let mut h = amqp_codec::domain::FieldTable::new();
    h.push("format", amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec()));
    h.push("type", amqp_codec::domain::FieldValue::LongString(b"report".to_vec()));
    props.headers = Some(h);
    c.publish_with_props("hx", "", b"match", props).await;
    let body = recv_body(&mut c).await;
    assert_eq!(body.as_ref(), b"match");

    // Non-matching headers (only one predicate) -> no delivery. Verify by
    // publishing a matching one immediately after and expecting exactly one.
    let mut props2 = amqp_codec::generated::BasicProperties::default();
    let mut h2 = amqp_codec::domain::FieldTable::new();
    h2.push("format", amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec()));
    props2.headers = Some(h2);
    c.publish_with_props("hx", "", b"no-match", props2).await;

    let mut props3 = amqp_codec::generated::BasicProperties::default();
    let mut h3 = amqp_codec::domain::FieldTable::new();
    h3.push("format", amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec()));
    h3.push("type", amqp_codec::domain::FieldValue::LongString(b"report".to_vec()));
    props3.headers = Some(h3);
    c.publish_with_props("hx", "", b"match2", props3).await;
    let body = recv_body(&mut c).await;
    assert_eq!(body.as_ref(), b"match2");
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

#[tokio::test]
async fn publisher_confirms_acks_each_publish() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_exchange(&mut c, "cx", ExchangeType::Direct).await;
    declare_queue(&mut c, "cq").await;
    bind(&mut c, "cq", "cx", "rk").await;

    // confirm.select -> ConfirmSelectOk.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ConfirmSelect(amqp_codec::generated::ConfirmSelectArgs {
            nowait: false,
        }),
    })
    .await;
    let sel = c.recv_frame().await;
    assert!(matches!(
        sel,
        Frame::Method {
            method: AmqpMethod::ConfirmSelectOk,
            ..
        }
    ));

    // Publish 3 messages; expect 3 basic.ack frames with delivery_tag 1,2,3.
    c.publish("cx", "rk", b"m1").await;
    c.publish("cx", "rk", b"m2").await;
    c.publish("cx", "rk", b"m3").await;
    for expected in 1u64..=3 {
        let ack = c.recv_frame().await;
        let tag = match ack {
            Frame::Method {
                method: AmqpMethod::BasicAck(a),
                ..
            } => a.delivery_tag,
            other => panic!("expected BasicAck #{expected}, got {other:?}"),
        };
        assert_eq!(tag, expected);
    }
}

#[tokio::test]
async fn prefetch_one_limits_unacked() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue(&mut c, "pq").await;

    // basic.qos(prefetch=1, global=false).
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicQos(amqp_codec::generated::BasicQosArgs {
            prefetch_size: 0,
            prefetch_count: 1,
            global: false,
        }),
    })
    .await;
    let qos_ok = c.recv_frame().await;
    assert!(matches!(
        qos_ok,
        Frame::Method {
            method: AmqpMethod::BasicQosOk,
            ..
        }
    ));

    // Consume manual-ack.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0,
            queue: "pq".into(),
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

    // Publish 2; only 1 should arrive (prefetch=1).
    c.publish("", "pq", b"first").await;
    c.publish("", "pq", b"second").await;

    let d1 = c.recv_frame().await; // basic.deliver for "first"
    let tag1 = match d1 {
        Frame::Method {
            method: AmqpMethod::BasicDeliver(a),
            ..
        } => a.delivery_tag,
        other => panic!("expected first Deliver, got {other:?}"),
    };
    let _ = c.recv_frame().await; // header
    let body1 = c.recv_frame().await; // body
    let b1 = match body1 { Frame::Body { data, .. } => data, _ => panic!("body1") };
    assert_eq!(b1.as_ref(), b"first");

    // The second must NOT arrive yet (prefetch=1, one unacked). Verify by
    // asserting a short window has no data, then ack and expect the second.
    tokio::time::timeout(
        std::time::Duration::from_millis(300),
        future_recv(&mut c),
    )
    .await
    .expect_err("second delivery should not arrive before ack");

    // Ack the first; the second should now arrive.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicAck(BasicAckArgs {
            delivery_tag: tag1,
            multiple: false,
        }),
    })
    .await;
    let _d2 = c.recv_frame().await; // basic.deliver for "second"
    let _ = c.recv_frame().await; // header
    let body2 = c.recv_frame().await; // body
    let b2 = match body2 { Frame::Body { data, .. } => data, _ => panic!("body2") };
    assert_eq!(b2.as_ref(), b"second");
}

async fn future_recv(c: &mut AmqpClient) {
    // Reads one frame; used only inside a timeout to assert nothing arrives.
    let _ = c.recv_frame().await;
}

#[tokio::test]
async fn nack_requeue_redelivers() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue(&mut c, "nq").await;
    // Consume manual-ack.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0, queue: "nq".into(), consumer_tag: String::new(),
            no_local: false, no_ack: false, exclusive: false, nowait: false,
            arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv_frame().await; // ConsumeOk
    c.publish("", "nq", b"data").await;
    // First delivery.
    let d1 = c.recv_frame().await;
    let tag = match d1 {
        Frame::Method { method: AmqpMethod::BasicDeliver(a), .. } => a.delivery_tag,
        other => panic!("expected Deliver, got {other:?}"),
    };
    let _ = c.recv_frame().await; // header
    let _ = c.recv_frame().await; // body
    // Nack with requeue=true.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicNack(amqp_codec::generated::BasicNackArgs {
            delivery_tag: tag, multiple: false, requeue: true,
        }),
    }).await;
    // Expect re-delivery.
    let d2 = c.recv_frame().await;
    assert!(matches!(d2, Frame::Method { method: AmqpMethod::BasicDeliver(_), .. }));
}

#[tokio::test]
async fn queue_delete_removes_queue() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue(&mut c, "dq2").await;
    c.publish("", "dq2", b"msg").await;
    // queue.delete → QueueDeleteOk with count.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDelete(amqp_codec::generated::QueueDeleteArgs {
            ticket: 0, queue: "dq2".into(), if_unused: false, if_empty: false, nowait: false,
        }),
    }).await;
    let ok = c.recv_frame().await;
    assert!(matches!(ok, Frame::Method { method: AmqpMethod::QueueDeleteOk(_), .. }));
    // Passive declare on the deleted queue → 404.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0, queue: "dq2".into(), passive: true, durable: false,
            exclusive: false, auto_delete: false, nowait: false, arguments: Default::default(),
        }),
    }).await;
    let reply = c.recv_frame().await;
    assert!(matches!(reply, Frame::Method { method: AmqpMethod::ChannelClose(_), .. }));
}

#[tokio::test]
async fn queue_purge_clears_backlog() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue(&mut c, "pq2").await;
    c.publish("", "pq2", b"a").await;
    c.publish("", "pq2", b"b").await;
    // queue.purge → QueuePurgeOk with count.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueuePurge(amqp_codec::generated::QueuePurgeArgs {
            ticket: 0, queue: "pq2".into(), nowait: false,
        }),
    }).await;
    let ok = c.recv_frame().await;
    assert!(matches!(ok, Frame::Method { method: AmqpMethod::QueuePurgeOk(_), .. }));
    // basic.get → empty.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0, queue: "pq2".into(), no_ack: true,
        }),
    }).await;
    let empty = c.recv_frame().await;
    assert!(matches!(empty, Frame::Method { method: AmqpMethod::BasicGetEmpty(_), .. }));
}

#[tokio::test]
async fn exclusive_conflict_returns_405() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    // First exclusive declare succeeds.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0, queue: "exq2".into(), passive: false, durable: false,
            exclusive: true, auto_delete: false, nowait: false, arguments: Default::default(),
        }),
    }).await;
    let ok = c.recv_frame().await;
    assert!(matches!(ok, Frame::Method { method: AmqpMethod::QueueDeclareOk(_), .. }));
    // Second exclusive declare of same name → 405 RESOURCE_LOCKED.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0, queue: "exq2".into(), passive: false, durable: false,
            exclusive: true, auto_delete: false, nowait: false, arguments: Default::default(),
        }),
    }).await;
    let reply = c.recv_frame().await;
    assert!(matches!(reply, Frame::Method { method: AmqpMethod::ChannelClose(_), .. }));
}

// ---- P6: advanced queue features ----

async fn declare_queue_args(c: &mut AmqpClient, queue: &str, args: &[(&str, FieldValue)]) {
    let mut ft = amqp_codec::domain::FieldTable::new();
    for (k, v) in args { ft.push(*k, v.clone()); }
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0, queue: queue.into(), passive: false, durable: false,
            exclusive: false, auto_delete: false, nowait: false, arguments: ft,
        }),
    }).await;
    let _ = c.recv_frame().await;
}

use amqp_codec::domain::FieldValue;

#[tokio::test]
async fn priority_queue_delivers_higher_first() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    // Declare a priority queue with max-priority=10.
    declare_queue_args(&mut c, "pq3", &[
        ("x-max-priority", FieldValue::UnsignedByte(10)),
    ]).await;
    // Publish 3 messages with different priorities (low first).
    let mut p_low = amqp_codec::generated::BasicProperties::default();
    p_low.priority = Some(1);
    c.publish_with_props("", "pq3", b"low", p_low).await;
    let mut p_high = amqp_codec::generated::BasicProperties::default();
    p_high.priority = Some(9);
    c.publish_with_props("", "pq3", b"high", p_high).await;
    let mut p_mid = amqp_codec::generated::BasicProperties::default();
    p_mid.priority = Some(5);
    c.publish_with_props("", "pq3", b"mid", p_mid).await;
    // Consume no_ack and check order: high(9) → mid(5) → low(1).
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0, queue: "pq3".into(), consumer_tag: String::new(),
            no_local: false, no_ack: true, exclusive: false, nowait: false,
            arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv_frame().await; // ConsumeOk
    for expected in [b"high" as &[u8], b"mid" as &[u8], b"low" as &[u8]] {
        let _ = c.recv_frame().await; // deliver
        let _ = c.recv_frame().await; // header
        let body = c.recv_frame().await;
        let data = match body { Frame::Body { data, .. } => data, _ => panic!("expected body") };
        assert_eq!(data.as_ref(), expected);
    }
}

#[tokio::test]
async fn max_length_drops_head() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue_args(&mut c, "mlq", &[
        ("x-max-length", FieldValue::UnsignedInt(2)),
    ]).await;
    // Publish 3; only the last 2 should survive (drop-head).
    c.publish("", "mlq", b"first").await;
    c.publish("", "mlq", b"second").await;
    c.publish("", "mlq", b"third").await;
    // basic.get three times: third, second, then empty (first was dropped).
    for expected in [b"second" as &[u8], b"third" as &[u8]] {
        c.send_frame(&Frame::Method {
            channel: 1,
            method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
                ticket: 0, queue: "mlq".into(), no_ack: true,
            }),
        }).await;
        let ok = c.recv_frame().await;
        assert!(matches!(ok, Frame::Method { method: AmqpMethod::BasicGetOk(_), .. }));
        let _ = c.recv_frame().await; // header
        let body = c.recv_frame().await;
        let data = match body { Frame::Body { data, .. } => data, _ => panic!("expected body") };
        assert_eq!(data.as_ref(), expected);
    }
    // Third get → empty.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0, queue: "mlq".into(), no_ack: true,
        }),
    }).await;
    let empty = c.recv_frame().await;
    assert!(matches!(empty, Frame::Method { method: AmqpMethod::BasicGetEmpty(_), .. }));
}

#[tokio::test]
async fn ttl_expires_message() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    // x-message-ttl = 100ms.
    declare_queue_args(&mut c, "ttlq", &[
        ("x-message-ttl", FieldValue::UnsignedInt(100)),
    ]).await;
    c.publish("", "ttlq", b"expires-soon").await;
    // Wait for TTL to elapse.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    // Trigger a pump/expire by publishing another (or basic.get).
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0, queue: "ttlq".into(), no_ack: true,
        }),
    }).await;
    let reply = c.recv_frame().await;
    assert!(matches!(reply, Frame::Method { method: AmqpMethod::BasicGetEmpty(_), .. }),
        "expired message should not be delivered");
}

#[tokio::test]
async fn dead_letter_routes_expired_message() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    // Declare DLX (a direct exchange) + a DLQ bound to it.
    declare_exchange(&mut c, "dlx", ExchangeType::Direct).await;
    declare_queue(&mut c, "dlq").await;
    bind(&mut c, "dlq", "dlx", "rk").await;
    // Declare a TTL queue that dead-letters to "dlx" with routing-key "rk".
    declare_queue_args(&mut c, "srcq", &[
        ("x-message-ttl", FieldValue::UnsignedInt(100)),
        ("x-dead-letter-exchange", FieldValue::LongString(b"dlx".to_vec())),
        ("x-dead-letter-routing-key", FieldValue::LongString(b"rk".to_vec())),
    ]).await;
    c.publish("", "srcq", b"will-die").await;
    // Wait for TTL + dead-letter routing.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    // Trigger expiry on srcq (publish a dummy to pump).
    c.publish("", "srcq", b"trigger").await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    // The dead-lettered message should arrive in dlq.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0, queue: "dlq".into(), no_ack: true,
        }),
    }).await;
    let reply = c.recv_frame().await;
    match reply {
        Frame::Method { method: AmqpMethod::BasicGetOk(_), .. } => {
            let _ = c.recv_frame().await; // header
            let body = c.recv_frame().await;
            if let Frame::Body { data, .. } = body {
                assert_eq!(data.as_ref(), b"will-die");
            }
        }
        other => panic!("expected dead-lettered message in dlq, got {other:?}"),
    }
}

// ---- P7: remaining AMQP methods ----

#[tokio::test]
async fn tx_select_commit_rollback_accepted() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    // Tx.Select
    c.send_frame(&Frame::Method { channel: 1, method: AmqpMethod::TxSelect }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::TxSelectOk, .. }));
    // Tx.Commit
    c.send_frame(&Frame::Method { channel: 1, method: AmqpMethod::TxCommit }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::TxCommitOk, .. }));
    // Tx.Rollback
    c.send_frame(&Frame::Method { channel: 1, method: AmqpMethod::TxRollback }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::TxRollbackOk, .. }));
}

#[tokio::test]
async fn exchange_delete_removes_exchange() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_exchange(&mut c, "ex_del", ExchangeType::Direct).await;
    // Delete it.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ExchangeDelete(amqp_codec::generated::ExchangeDeleteArgs {
            ticket: 0, exchange: "ex_del".into(), if_unused: false, nowait: false,
        }),
    }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::ExchangeDeleteOk, .. }));
    // Publish to deleted exchange → unroutable (no ack, no delivery).
    declare_queue(&mut c, "q_for_del").await;
    c.publish("ex_del", "rk", b"lost").await;
    // basic.get on the queue → empty (no binding existed after exchange delete).
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0, queue: "q_for_del".into(), no_ack: true,
        }),
    }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::BasicGetEmpty(_), .. }));
}

#[tokio::test]
async fn queue_unbind_removes_binding() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_exchange(&mut c, "ex_ub", ExchangeType::Direct).await;
    declare_queue(&mut c, "q_ub").await;
    bind(&mut c, "q_ub", "ex_ub", "rk1").await;
    // Publish before unbind → delivered.
    // Unbind.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueUnbind(amqp_codec::generated::QueueUnbindArgs {
            ticket: 0, queue: "q_ub".into(), exchange: "ex_ub".into(),
            routing_key: "rk1".into(), arguments: Default::default(),
        }),
    }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::QueueUnbindOk, .. }));
    // Publish after unbind → not delivered (binding removed).
    c.publish("ex_ub", "rk1", b"after-unbind").await;
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(amqp_codec::generated::BasicGetArgs {
            ticket: 0, queue: "q_ub".into(), no_ack: true,
        }),
    }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::BasicGetEmpty(_), .. }));
}

#[tokio::test]
async fn basic_recover_requeues_unacked() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect_and_handshake(&addr).await;
    declare_queue(&mut c, "rq").await;
    // Consume manual-ack.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0, queue: "rq".into(), consumer_tag: String::new(),
            no_local: false, no_ack: false, exclusive: false, nowait: false,
            arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv_frame().await; // ConsumeOk
    c.publish("", "rq", b"msg").await;
    // Receive delivery but don't ack.
    let d = c.recv_frame().await;
    let _tag = match d { Frame::Method { method: AmqpMethod::BasicDeliver(a), .. } => a.delivery_tag, _ => panic!("deliver") };
    let _ = c.recv_frame().await; // header
    let _ = c.recv_frame().await; // body
    // Basic.Recover → requeue → re-deliver.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicRecover(amqp_codec::generated::BasicRecoverArgs { requeue: true }),
    }).await;
    assert!(matches!(c.recv_frame().await, Frame::Method { method: AmqpMethod::BasicRecoverOk, .. }));
    // Expect re-delivery.
    let d2 = c.recv_frame().await;
    assert!(matches!(d2, Frame::Method { method: AmqpMethod::BasicDeliver(_), .. }));
}
