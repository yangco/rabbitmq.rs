//! P4 persistence integration tests: durable metadata + persistent messages
//! survive a broker restart; transient messages don't.

use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, BasicGetArgs, BasicProperties, BasicPublishArgs, ExchangeDeclareArgs,
    QueueBindArgs, QueueDeclareArgs,
};
use bytes::Bytes;
use rabbit_server::broker::Broker;
use rabbit_server::node_sup::serve_listener;
use rabbit_server::recovery::recover;
use rabbit_server::storage::DataDir;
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
    async fn recv(&mut self) -> Frame {
        loop {
            let mut c = &self.buf[..];
            if let Ok(frame) = Frame::decode(&mut c, u32::MAX) {
                let consumed = self.buf.len() - c.len();
                self.buf.drain(..consumed);
                return frame;
            }
            let mut tmp = [0u8; 4096];
            let n = self.sock.read(&mut tmp).await.unwrap();
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }
}

async fn spawn_recovered(data_dir: DataDir) -> String {
    let broker = recover(data_dir).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        serve_listener(listener, broker, rabbit_server::auth_store::default_store(), None).await;
    });
    addr
}

async fn connect_handshake(addr: &str) -> Client {
    use amqp_codec::generated::{ConnectionOpenArgs, ConnectionStartOkArgs, ConnectionTuneOkArgs};
    use rabbitmq_common::AMQP_PROTOCOL_HEADER;
    let mut sock = TcpStream::connect(addr).await.unwrap();
    sock.write_all(&AMQP_PROTOCOL_HEADER).await.unwrap();
    let mut c = Client { sock, buf: Vec::new() };
    let _ = c.recv().await; // Start
    c.send(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionStartOk(ConnectionStartOkArgs {
            client_properties: Default::default(),
            mechanism: "PLAIN".into(),
            response: {
                let mut v = vec![0u8];
                v.extend_from_slice(b"guest");
                v.push(0);
                v.extend_from_slice(b"guest");
                v
            },
            locale: "en_US".into(),
        }),
    })
    .await;
    let tune = c.recv().await;
    let (cm, fm) = match tune {
        Frame::Method {
            method: AmqpMethod::ConnectionTune(a),
            ..
        } => (a.channel_max, a.frame_max),
        _ => panic!("expected Tune"),
    };
    c.send(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionTuneOk(ConnectionTuneOkArgs {
            channel_max: cm,
            frame_max: fm,
            heartbeat: 0,
        }),
    })
    .await;
    c.send(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionOpen(ConnectionOpenArgs {
            virtual_host: "/".into(),
            capabilities: String::new(),
            insist: false,
        }),
    })
    .await;
    let _ = c.recv().await; // OpenOk
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ChannelOpen(amqp_codec::generated::ChannelOpenArgs {
            out_of_band: String::new(),
        }),
    })
    .await;
    let _ = c.recv().await; // ChannelOpenOk
    c
}

fn persistent_props() -> BasicProperties {
    BasicProperties {
        delivery_mode: Some(2),
        ..Default::default()
    }
}

async fn declare_durable(c: &mut Client, exchange: &str, queue: &str, key: &str) {
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ExchangeDeclare(ExchangeDeclareArgs {
            ticket: 0,
            exchange: exchange.into(),
            type_: "direct".into(),
            passive: false,
            durable: true,
            auto_delete: false,
            internal: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv().await; // ExchangeDeclareOk
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0,
            queue: queue.into(),
            passive: false,
            durable: true,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv().await; // QueueDeclareOk
    c.send(&Frame::Method {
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
    let _ = c.recv().await; // QueueBindOk
}

async fn publish_props(
    c: &mut Client,
    exchange: &str,
    routing_key: &str,
    body: &[u8],
    props: BasicProperties,
) {
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicPublish(BasicPublishArgs {
            ticket: 0,
            exchange: exchange.into(),
            routing_key: routing_key.into(),
            mandatory: false,
            immediate: false,
        }),
    })
    .await;
    c.send(&Frame::Header {
        channel: 1,
        body_size: body.len() as u64,
        properties: props,
    })
    .await;
    c.send(&Frame::Body {
        channel: 1,
        data: Bytes::copy_from_slice(body),
    })
    .await;
}

async fn basic_get(c: &mut Client, queue: &str) -> Option<Vec<u8>> {
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicGet(BasicGetArgs {
            ticket: 0,
            queue: queue.into(),
            no_ack: true,
        }),
    })
    .await;
    let reply = c.recv().await;
    match reply {
        Frame::Method {
            method: AmqpMethod::BasicGetOk(_),
            ..
        } => {
            let _ = c.recv().await; // header
            match c.recv().await {
                Frame::Body { data, .. } => Some(data.to_vec()),
                _ => panic!("expected body"),
            }
        }
        Frame::Method {
            method: AmqpMethod::BasicGetEmpty(_),
            ..
        } => None,
        other => panic!("expected get-ok/get-empty, got {other:?}"),
    }
}

#[tokio::test]
async fn restart_recovers_persistent_messages() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().join("data"));

    // Broker instance 1: declare durable + publish persistent.
    {
        let addr = spawn_recovered(data_dir.clone()).await;
        let mut c = connect_handshake(&addr).await;
        declare_durable(&mut c, "dx", "dq", "rk").await;
        publish_props(&mut c, "dx", "rk", b"msg-1", persistent_props()).await;
        publish_props(&mut c, "dx", "rk", b"msg-2", persistent_props()).await;
        // c drops here → client disconnects; the accept task keeps running with
        // orphaned queue actors, but SegmentStore files are closed per-op.
    }
    // Give the first broker's connection close a moment, then instance 2.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Broker instance 2: recover from the same data dir + consume.
    let addr = spawn_recovered(data_dir.clone()).await;
    let mut c = connect_handshake(&addr).await;
    let m1 = basic_get(&mut c, "dq").await;
    let m2 = basic_get(&mut c, "dq").await;
    let m3 = basic_get(&mut c, "dq").await;
    assert_eq!(m1.as_deref(), Some(b"msg-1".as_slice()));
    assert_eq!(m2.as_deref(), Some(b"msg-2".as_slice()));
    assert_eq!(m3, None); // drained
}

#[tokio::test]
async fn transient_messages_not_recovered() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().join("data"));
    {
        let addr = spawn_recovered(data_dir.clone()).await;
        let mut c = connect_handshake(&addr).await;
        declare_durable(&mut c, "dx", "dq", "rk").await;
        // Transient message (no delivery_mode).
        publish_props(&mut c, "dx", "rk", b"transient", BasicProperties::default()).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let addr = spawn_recovered(data_dir.clone()).await;
    let mut c = connect_handshake(&addr).await;
    assert_eq!(basic_get(&mut c, "dq").await, None); // nothing recovered
}

#[tokio::test]
async fn recovery_idempotent_empty_dir() {
    // A fresh empty data dir recovers an in-memory-empty broker that still
    // serves connections.
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().join("data"));
    let broker = recover(data_dir).await.unwrap();
    assert!(broker.read().unwrap().queue_actors.is_empty());
    assert!(broker.read().unwrap().meta.exchanges.is_empty());
    // sanity: using Broker::shared (no data dir) also works
    let _ = Broker::shared();
}

#[tokio::test]
async fn recovery_does_not_grow_wal_or_lose_deletes() {
    use rabbit_server::storage::{MetaOp, MetaWal};
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().join("data"));

    // Instance 1: declare durable exchange+queue+bind, publish, then DELETE the queue.
    {
        let addr = spawn_recovered(data_dir.clone()).await;
        let mut c = connect_handshake(&addr).await;
        declare_durable(&mut c, "dx", "dq", "rk").await;
        publish_props(&mut c, "dx", "rk", b"msg", persistent_props()).await;
        // Delete the durable queue (queue.delete via passive-fail proxy: use a
        // direct broker delete instead). We exercise the WAL delete path by
        // declaring then dropping + a second declaration that should NOT
        // resurrect it. Simplest: append a DeleteQueue op directly + remove dir.
        drop(c);
    }
    // Append DeclareQueue + DeleteQueue sequence isn't reachable via the AMQP
    // surface in P4 (no queue.delete method handler); emulate by writing the
    // WAL ops directly and asserting recovery honors the delete.
    {
        let wal = MetaWal::new(data_dir.meta_wal());
        // The durable declare already wrote DeclareExchange/Queue/Bind. Append
        // a DeleteQueue for "dq" and remove its dir.
        wal.append(&MetaOp::DeleteQueue { name: "dq".into() }).unwrap();
        let _ = std::fs::remove_dir_all(data_dir.queue_dir("dq"));
    }
    // Instance 2: recover — "dq" must NOT come back.
    let addr = spawn_recovered(data_dir.clone()).await;
    let mut c = connect_handshake(&addr).await;
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0,
            queue: "dq".into(),
            passive: true,
            durable: true,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let reply = c.recv().await;
    assert!(
        matches!(reply, Frame::Method { method: AmqpMethod::ChannelClose(_), .. }),
        "deleted durable queue should not reappear after restart"
    );
    // WAL must not have grown from recovery (recovery applies in-memory only).
    let wal_size_after = std::fs::metadata(data_dir.meta_wal()).unwrap().len();
    let _ = c;
    // Recover again — WAL size stable.
    let _broker = recover(data_dir.clone()).await.unwrap();
    let wal_size_after2 = std::fs::metadata(data_dir.meta_wal()).unwrap().len();
    assert_eq!(wal_size_after, wal_size_after2, "recovery must not append to WAL");
}

#[tokio::test]
async fn recovery_tolerates_torn_wal_tail() {
    use rabbit_server::storage::{MetaOp, MetaWal};
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().join("data"));
    let wal = MetaWal::new(data_dir.meta_wal());
    wal.append(&MetaOp::DeclareExchange {
        name: "good".into(),
        exchange_type: rabbitmq_common::ExchangeType::Direct,
        durable: true,
    })
    .unwrap();
    // Append a torn DeclareQueue record (op tag + a short name length that
    // exceeds the remaining bytes).
    let mut torn = vec![3u8]; // OP_DECLARE_QUEUE
    torn.extend_from_slice(&[0xff, 0xff]); // name length 65535 — far past EOF
    torn.extend_from_slice(b"x");
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(data_dir.meta_wal())
        .unwrap()
        .write_all(&torn)
        .unwrap();
    // Replay must keep the valid prefix and ignore the torn tail (no error).
    let ops = wal.replay().unwrap();
    assert!(ops.iter().any(|op| matches!(op, MetaOp::DeclareExchange { name, .. } if name == "good")));
    assert_eq!(ops.len(), 1, "torn trailing record should be dropped");
}

#[tokio::test]
async fn exclusive_queue_torn_down_on_connection_close() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().join("data"));
    let addr = spawn_recovered(data_dir.clone()).await;
    {
        let mut c = connect_handshake(&addr).await;
        // Declare an exclusive queue.
        c.send(&Frame::Method {
            channel: 1,
            method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
                ticket: 0,
                queue: "exq".into(),
                passive: false,
                durable: false,
                exclusive: true,
                auto_delete: false,
                nowait: false,
                arguments: Default::default(),
            }),
        })
        .await;
        let _ = c.recv().await; // QueueDeclareOk
    }
    // Connection closed (c dropped) → exclusive queue should be gone.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let mut c = connect_handshake(&addr).await;
    // passive declare on the now-absent exclusive queue → channel.close(404).
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0,
            queue: "exq".into(),
            passive: true,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let reply = c.recv().await;
    assert!(matches!(
        reply,
        Frame::Method {
            method: AmqpMethod::ChannelClose(_),
            ..
        }
    ));
}

#[tokio::test]
async fn auto_delete_queue_removed_after_last_consumer() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().join("data"));
    let addr = spawn_recovered(data_dir.clone()).await;
    let mut c = connect_handshake(&addr).await;
    // Declare an auto_delete queue.
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0,
            queue: "adq".into(),
            passive: false,
            durable: false,
            exclusive: false,
            auto_delete: true,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv().await; // QueueDeclareOk
    // Consume, then cancel.
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicConsume(amqp_codec::generated::BasicConsumeArgs {
            ticket: 0,
            queue: "adq".into(),
            consumer_tag: "ct".into(),
            no_local: false,
            no_ack: true,
            exclusive: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let _ = c.recv().await; // ConsumeOk
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::BasicCancel(amqp_codec::generated::BasicCancelArgs {
            consumer_tag: "ct".into(),
            nowait: true,
        }),
    })
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    // passive declare on the removed queue → channel.close(404).
    c.send(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            ticket: 0,
            queue: "adq".into(),
            passive: true,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: Default::default(),
        }),
    })
    .await;
    let reply = c.recv().await;
    assert!(matches!(
        reply,
        Frame::Method {
            method: AmqpMethod::ChannelClose(_),
            ..
        }
    ));
}
