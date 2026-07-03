//! Access-control enforcement test: a user with a restrictive permission
//! grant (configure=`^$`) is refused when it tries to declare a queue — the
//! channel emits `channel.close(403 ACCESS_REFUSED)`. Also covers the positive
//! path (guest, full grant, declares succeed). 对位: rabbit_access_control.

use std::time::Duration;

use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, ChannelOpenArgs, ConnectionOpenArgs, ConnectionStartOkArgs, ConnectionTuneOkArgs,
    QueueDeclareArgs,
};
use rabbitmq_common::AMQP_PROTOCOL_HEADER;
use rabbit_server::auth_store::{
    default_store, upsert_permission, upsert_user, Permission,
};
use rabbit_server::broker::Broker;
use rabbit_server::node_sup::serve_listener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct AmqpClient {
    sock: TcpStream,
    rbuf: Vec<u8>,
}
impl AmqpClient {
    async fn connect(addr: &str) -> Self {
        AmqpClient { sock: TcpStream::connect(addr).await.unwrap(), rbuf: Vec::new() }
    }
    async fn send_raw(&mut self, b: &[u8]) { self.sock.write_all(b).await.unwrap(); }
    async fn send_frame(&mut self, f: &Frame) {
        let mut buf = Vec::new();
        f.encode(&mut buf);
        self.sock.write_all(&buf).await.unwrap();
    }
    async fn recv_frame(&mut self) -> Frame {
        loop {
            let mut cursor = &self.rbuf[..];
            match Frame::decode(&mut cursor, u32::MAX) {
                Ok(frame) => {
                    let consumed = self.rbuf.len() - cursor.len();
                    self.rbuf.drain(..consumed);
                    return frame;
                }
                Err(amqp_codec::error::DecodeError::UnexpectedEof) => {}
                Err(e) => panic!("decode: {e:?}"),
            }
            let mut tmp = [0u8; 4096];
            let n = self.sock.read(&mut tmp).await.expect("closed");
            self.rbuf.extend_from_slice(&tmp[..n]);
        }
    }
}

fn plain(user: &str, pass: &str) -> Vec<u8> {
    let mut v = vec![0u8];
    v.extend_from_slice(user.as_bytes());
    v.push(0);
    v.extend_from_slice(pass.as_bytes());
    v
}

/// Complete the AMQP handshake as `user`/`pass`, open a channel, return the client.
async fn handshake(addr: &str, user: &str, pass: &str) -> AmqpClient {
    let mut c = AmqpClient::connect(addr).await;
    c.send_raw(&AMQP_PROTOCOL_HEADER).await;
    let _ = c.recv_frame().await; // Connection.Start
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionStartOk(ConnectionStartOkArgs {
            client_properties: Default::default(),
            mechanism: "PLAIN".into(),
            response: plain(user, pass),
            locale: "en_US".into(),
        }),
    })
    .await;
    let tune = c.recv_frame().await;
    let (cm, fm) = match tune {
        Frame::Method { method: AmqpMethod::ConnectionTune(a), .. } => (a.channel_max, a.frame_max),
        _ => panic!("expected tune"),
    };
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionTuneOk(ConnectionTuneOkArgs {
            channel_max: cm, frame_max: fm, heartbeat: 0,
        }),
    })
    .await;
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionOpen(ConnectionOpenArgs { virtual_host: "/".into(), ..Default::default() }),
    })
    .await;
    let _ = c.recv_frame().await; // OpenOk
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ChannelOpen(ChannelOpenArgs { ..Default::default() }),
    })
    .await;
    let _ = c.recv_frame().await; // ChannelOpenOk
    c
}

fn spawn_broker() -> (std::net::SocketAddr, rabbit_server::broker::SharedBroker) {
    // Build a user store with guest (full) + readonly (configure=^$, read=^allow\.).
    let users = default_store();
    upsert_user(&users, "readonly", "ro", vec!["management".into()]);
    let broker = Broker::shared();
    // Permissions: guest already has full perms from default_permissions(); add readonly.
    upsert_permission(
        &broker.read().unwrap().permissions,
        "/",
        "readonly",
        Permission { configure: "^$".into(), write: "^$".into(), read: "^allow\\..*".into() },
    );
    // Bind on an ephemeral port.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let tokio_listener = TcpListener::from_std(listener).unwrap();
    let broker_clone = broker.clone();
    let users_clone = users.clone();
    tokio::spawn(async move {
        serve_listener(
            tokio_listener,
            broker_clone,
            users_clone,
            None,
            rabbit_server::connection_registry::new_connection_registry(),
            rabbit_server::connection_registry::new_channel_registry(),
            None,
        )
        .await;
    });
    (addr, broker)
}

#[tokio::test]
async fn readonly_user_is_refused_queue_declare() {
    let (addr, _broker) = spawn_broker();
    let mut c = handshake(&addr.to_string(), "readonly", "ro").await;

    // queue.declare("blocked") — readonly has configure=^$ → expect channel.close(403).
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            queue: "blocked".into(),
            passive: false,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: Default::default(),
            ..Default::default()
        }),
    })
    .await;

    // Expect a ChannelClose with reply_code 403 (within 2s).
    let frame = tokio::time::timeout(Duration::from_secs(2), c.recv_frame())
        .await
        .expect("timed out waiting for channel.close");
    match frame {
        Frame::Method { method: AmqpMethod::ChannelClose(args), .. } => {
            assert_eq!(args.reply_code, 403, "expected 403, got {}: {}", args.reply_code, args.reply_text);
        }
        other => panic!("expected ChannelClose(403), got {other:?}"),
    }
}

#[tokio::test]
async fn guest_can_declare_queue() {
    // Positive control: guest (full grant) declares successfully.
    let (addr, _broker) = spawn_broker();
    let mut c = handshake(&addr.to_string(), "guest", "guest").await;

    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::QueueDeclare(QueueDeclareArgs {
            queue: "guest-q".into(),
            passive: false,
            durable: false,
            exclusive: false,
            auto_delete: false,
            nowait: false,
            arguments: Default::default(),
            ..Default::default()
        }),
    })
    .await;
    let frame = tokio::time::timeout(Duration::from_secs(2), c.recv_frame())
        .await
        .expect("timed out");
    assert!(matches!(frame, Frame::Method { method: AmqpMethod::QueueDeclareOk(_), .. }),
        "expected QueueDeclareOk, got {frame:?}");
}
