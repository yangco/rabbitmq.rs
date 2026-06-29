//! Rust native AMQP client performance test.
//!
//! Measures pure broker throughput using `amqp-codec` directly (no pika
//! overhead). Runs against the real broker via `serve_listener`.

use std::time::Instant;

use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, BasicConsumeArgs, BasicGetArgs, BasicPublishArgs, ChannelOpenArgs,
    ConnectionOpenArgs, ConnectionStartOkArgs, ConnectionTuneOkArgs, ExchangeDeclareArgs,
    QueueBindArgs, QueueDeclareArgs,
};
use bytes::Bytes;
use rabbit_server::broker::Broker;
use rabbit_server::node_sup::serve_listener;
use rabbit_server::auth_store;
use rabbitmq_common::AMQP_PROTOCOL_HEADER;
use rabbitmq_common::ExchangeType;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Client {
    sock: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    async fn send(&mut self, frame: &Frame) {
        let mut b = Vec::new();
        frame.encode(&mut b);
        self.sock.write_all(&b).await.unwrap();
    }
    async fn send_raw(&mut self, bytes: &[u8]) {
        self.sock.write_all(bytes).await.unwrap();
    }
    async fn recv(&mut self) -> Frame {
        loop {
            let mut c = &self.buf[..];
            if let Ok(frame) = Frame::decode(&mut c, u32::MAX) {
                let consumed = self.buf.len() - c.len();
                self.buf.drain(..consumed);
                return frame;
            }
            let mut tmp = [0u8; 8192];
            let n = self.sock.read(&mut tmp).await.unwrap();
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }
}

async fn connect_and_handshake(addr: &str) -> Client {
    let mut sock = TcpStream::connect(addr).await.unwrap();
    sock.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
    let mut c = Client { sock, buf: Vec::new() };
    let _ = c.recv().await; // Start
    c.send(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionStartOk(ConnectionStartOkArgs {
            client_properties: Default::default(),
            mechanism: "PLAIN".into(),
            response: { let mut v = vec![0u8]; v.extend_from_slice(b"guest"); v.push(0); v.extend_from_slice(b"guest"); v },
            locale: "en_US".into(),
        }),
    }).await;
    let tune = c.recv().await;
    let (cm, fm) = match tune {
        Frame::Method { method: AmqpMethod::ConnectionTune(a), .. } => (a.channel_max, a.frame_max),
        _ => panic!("Tune"),
    };
    c.send(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionTuneOk(ConnectionTuneOkArgs { channel_max: cm, frame_max: fm, heartbeat: 0 }),
    }).await;
    c.send(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionOpen(ConnectionOpenArgs { virtual_host: "/".into(), capabilities: String::new(), insist: false }),
    }).await;
    let _ = c.recv().await; // OpenOk
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ChannelOpen(ChannelOpenArgs { out_of_band: String::new() }),
    }).await;
    let _ = c.recv().await; // ChannelOpenOk
    c
}

async fn spawn_broker() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        serve_listener(listener, Broker::shared(), auth_store::default_store(), None).await;
    });
    addr
}

fn publish_frame(body: &[u8]) -> Vec<Frame> {
    vec![
        Frame::Method {
            channel: 1,
            method: AmqpMethod::BasicPublish(BasicPublishArgs {
                ticket: 0, exchange: "".into(), routing_key: "pq".into(),
                mandatory: false, immediate: false,
            }),
        },
        Frame::Header {
            channel: 1, body_size: body.len() as u64,
            properties: Default::default(),
        },
        Frame::Body { channel: 1, data: Bytes::copy_from_slice(body) },
    ]
}

#[tokio::test]
async fn perf_publish_throughput() {
    let addr = spawn_broker().await;
    let mut c = connect_and_handshake(&addr).await;

    // Declare queue.
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0, queue: "pq".into(), passive: false, durable: false,
            exclusive: false, auto_delete: false, nowait: false, arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv().await; // DeclareOk

    let body = b"hello";
    let count = 10_000;
    let frames = publish_frame(body);

    // Benchmark: encode all frames into one buffer, write in batches.
    let mut batch_buf = Vec::with_capacity(64 * count);
    for _ in 0..count {
        for f in &frames {
            f.encode(&mut batch_buf);
        }
    }

    let start = Instant::now();
    // Write in 64KB chunks.
    for chunk in batch_buf.chunks(65536) {
        c.sock.write_all(chunk).await.unwrap();
    }
    // Wait a bit for broker to process all.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let elapsed = start.elapsed();

    let rate = count as f64 / elapsed.as_secs_f64();
    println!("\n=== Rust Native Client Publish Throughput ===");
    println!("  {count} messages, {elapsed:.2?}");
    println!("  Rate: {rate:.0} msg/s");
    println!("  Data: {:.1} MB/s", (count * body.len()) as f64 / elapsed.as_secs_f64() / 1_048_576.0);
    assert!(rate > 1000.0, "throughput should be >1K msg/s");
}

#[tokio::test]
async fn perf_consume_throughput() {
    let addr = spawn_broker().await;
    let mut c = connect_and_handshake(&addr).await;

    // Declare queue.
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0, queue: "cq".into(), passive: false, durable: false,
            exclusive: false, auto_delete: false, nowait: false, arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv().await;

    // Publish 5000 messages first (batch write).
    let body = b"x";
    let count = 5000;
    let mut batch = Vec::new();
    for _ in 0..count {
        for f in &publish_frame(body) { f.encode(&mut batch); }
    }
    c.sock.write_all(&batch).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Consume with auto-ack.
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(BasicConsumeArgs {
            ticket: 0, queue: "cq".into(), consumer_tag: "ct".into(),
            no_local: false, no_ack: true, exclusive: false, nowait: false, arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv().await; // ConsumeOk

    // Small delay for pump to deliver.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // Receive deliveries (3 frames each: deliver + header + body).
    // Use a deadline + per-frame timeout.
    let start = Instant::now();
    let mut received = 0u32;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    while received < count && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(std::time::Duration::from_millis(500), async { c.recv().await }).await {
            Ok(Frame::Method { method: AmqpMethod::BasicDeliver(_), .. }) => {
                let _ = c.recv().await; // header
                let _ = c.recv().await; // body
                received += 1;
            }
            Ok(_) => {} // other frames — skip
            Err(_) => { if received > 0 { break; } }
        }
    }
    let elapsed = start.elapsed();
    let rate = if received > 0 && elapsed.as_secs_f64() > 0.0 {
        received as f64 / elapsed.as_secs_f64()
    } else { 0.0 };

    println!("\n=== Rust Native Client Consume Throughput ===");
    println!("  {received}/{count} messages, {elapsed:.2?}");
    println!("  Rate: {rate:.0} msg/s");
}

#[tokio::test]
async fn perf_direct_exchange_throughput() {
    let addr = spawn_broker().await;
    let mut c = connect_and_handshake(&addr).await;

    // Declare direct exchange + queue + bind.
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ExchangeDeclare(ExchangeDeclareArgs {
            ticket: 0, exchange: "dx".into(), type_: "direct".into(),
            passive: false, durable: false, auto_delete: false, internal: false,
            nowait: false, arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv().await;
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0, queue: "dq".into(), passive: false, durable: false,
            exclusive: false, auto_delete: false, nowait: false, arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv().await;
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueBind(QueueBindArgs {
            ticket: 0, queue: "dq".into(), exchange: "dx".into(), routing_key: "rk".into(),
            nowait: false, arguments: Default::default(),
        }),
    }).await;
    let _ = c.recv().await;

    // Publish 5000 via direct exchange.
    let count = 5000;
    let body = b"msg";
    let mut batch = Vec::new();
    for _ in 0..count {
        Frame::Method {
            channel: 1,
            method: AmqpMethod::BasicPublish(BasicPublishArgs {
                ticket: 0, exchange: "dx".into(), routing_key: "rk".into(),
                mandatory: false, immediate: false,
            }),
        }.encode(&mut batch);
        Frame::Header { channel: 1, body_size: body.len() as u64, properties: Default::default() }.encode(&mut batch);
        Frame::Body { channel: 1, data: Bytes::copy_from_slice(body) }.encode(&mut batch);
    }

    let start = Instant::now();
    c.sock.write_all(&batch).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let elapsed = start.elapsed();
    let rate = count as f64 / elapsed.as_secs_f64();

    println!("\n=== Direct Exchange Publish Throughput ===");
    println!("  {count} messages via direct exchange, {elapsed:.2?}");
    println!("  Rate: {rate:.0} msg/s");

    // Verify all messages arrived (basic.get count).
    let mut got = 0;
    loop {
        c.send(&Frame::Method {
            channel: 1,
            method: AmqpMethod::BasicGet(BasicGetArgs { ticket: 0, queue: "dq".into(), no_ack: true }),
        }).await;
        let r = c.recv().await;
        match r {
            Frame::Method { method: AmqpMethod::BasicGetOk(_), .. } => {
                let _ = c.recv().await; // header
                let _ = c.recv().await; // body
                got += 1;
            }
            Frame::Method { method: AmqpMethod::BasicGetEmpty(_), .. } => break,
            _ => break,
        }
    }
    println!("  Verified: {got}/{count} messages delivered");
    assert_eq!(got, count, "all messages should be delivered");
}
