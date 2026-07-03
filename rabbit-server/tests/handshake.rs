//! P1 integration test: a minimal AMQP 0-9-1 client drives the full handshake
//! against the real broker (NodeSup accept loop → ConnectionReader/Writer
//! actors), then opens and closes a channel.
//!
//! Deterministic — no pika dependency. `tests/pika_smoke.py` covers the real
//! client case separately.

use std::time::Duration;

use amqp_codec::frame::Frame;
use amqp_codec::generated::{
    AmqpMethod, ChannelOpenArgs, ChannelCloseArgs, ConnectionCloseArgs, ConnectionOpenArgs,
    ConnectionStartOkArgs, ConnectionTuneOkArgs,
};
use rabbitmq_common::AMQP_PROTOCOL_HEADER;
use rabbit_server::node_sup::serve_listener_default;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Minimal AMQP 0-9-1 client over a single TCP connection.
struct AmqpClient {
    sock: TcpStream,
    rbuf: Vec<u8>,
}

impl AmqpClient {
    async fn connect(addr: &str) -> Self {
        let sock = TcpStream::connect(addr).await.unwrap();
        AmqpClient {
            sock,
            rbuf: Vec::new(),
        }
    }

    async fn send_raw(&mut self, bytes: &[u8]) {
        self.sock.write_all(bytes).await.unwrap();
    }

    async fn send_frame(&mut self, frame: &Frame) {
        let mut buf = Vec::new();
        frame.encode(&mut buf);
        self.sock.write_all(&buf).await.unwrap();
    }

    /// Read one complete frame from the socket (buffering as needed).
    async fn recv_frame(&mut self) -> Frame {
        loop {
            // Decode any frame already buffered before reading more, so a
            // TCP-coalesced burst of frames doesn't deadlock the next recv.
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

/// Bind a broker on an ephemeral port and return the address.
async fn spawn_broker() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        serve_listener_default(listener, rabbit_server::broker::Broker::shared(), rabbit_server::auth_store::default_store(), None).await;
    });
    addr
}

#[tokio::test]
async fn full_handshake_and_channel_lifecycle() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect(&addr.to_string()).await;

    // 1. Protocol header.
    c.send_raw(&AMQP_PROTOCOL_HEADER).await;

    // 2. Connection.Start.
    let start = c.recv_frame().await;
    let (vmaj, vmin, mechs, locales) = match start {
        Frame::Method {
            method: AmqpMethod::ConnectionStart(a),
            ..
        } => (a.version_major, a.version_minor, a.mechanisms.clone(), a.locales.clone()),
        other => panic!("expected Connection.Start, got {other:?}"),
    };
    assert_eq!(vmaj, 0);
    assert_eq!(vmin, 9);
    assert_eq!(mechs, b"PLAIN AMQPLAIN".to_vec());
    assert_eq!(locales, b"en_US".to_vec());

    // 3. StartOk (PLAIN guest/guest).
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionStartOk(ConnectionStartOkArgs {
            client_properties: Default::default(),
            mechanism: "PLAIN".into(),
            response: plain_response("guest", "guest"),
            locale: "en_US".into(),
        }),
    })
    .await;

    // 4. Connection.Tune.
    let tune = c.recv_frame().await;
    let (cm, fm, hb) = match tune {
        Frame::Method {
            method: AmqpMethod::ConnectionTune(a),
            ..
        } => (a.channel_max, a.frame_max, a.heartbeat),
        other => panic!("expected Connection.Tune, got {other:?}"),
    };
    assert!(fm >= 4096);
    assert!(cm >= 1);
    let _ = (hb,);

    // 5. TuneOk (heartbeat 0 keeps the test free of timers).
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionTuneOk(ConnectionTuneOkArgs {
            channel_max: cm,
            frame_max: fm,
            heartbeat: 0,
        }),
    })
    .await;

    // 6. Connection.Open(/) → OpenOk.
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionOpen(ConnectionOpenArgs {
            virtual_host: "/".into(),
            capabilities: String::new(),
            insist: false,
        }),
    })
    .await;
    let open_ok = c.recv_frame().await;
    assert!(matches!(
        open_ok,
        Frame::Method {
            method: AmqpMethod::ConnectionOpenOk(_),
            ..
        }
    ));

    // 7. Channel.Open(1) → OpenOk.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ChannelOpen(ChannelOpenArgs {
            out_of_band: String::new(),
        }),
    })
    .await;
    let ch_ok = c.recv_frame().await;
    assert!(matches!(
        ch_ok,
        Frame::Method {
            channel: 1,
            method: AmqpMethod::ChannelOpenOk(_),
        }
    ));

    // 8. Channel.Close(1) → CloseOk.
    c.send_frame(&Frame::Method {
        channel: 1,
        method: AmqpMethod::ChannelClose(ChannelCloseArgs {
            reply_code: 200,
            reply_text: "goodbye".into(),
            class_id: 0,
            method_id: 0,
        }),
    })
    .await;
    let ch_close_ok = c.recv_frame().await;
    assert!(matches!(
        ch_close_ok,
        Frame::Method {
            channel: 1,
            method: AmqpMethod::ChannelCloseOk,
        }
    ));

    // 9. Connection.Close → CloseOk, then the server closes the socket.
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionClose(ConnectionCloseArgs {
            reply_code: 200,
            reply_text: "bye".into(),
            class_id: 0,
            method_id: 0,
        }),
    })
    .await;
    let close_ok = c.recv_frame().await;
    assert!(matches!(
        close_ok,
        Frame::Method {
            method: AmqpMethod::ConnectionCloseOk,
            ..
        }
    ));
}

#[tokio::test]
async fn bad_credentials_get_connection_close() {
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect(&addr.to_string()).await;
    c.send_raw(&AMQP_PROTOCOL_HEADER).await;
    let _ = c.recv_frame().await; // Connection.Start

    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionStartOk(ConnectionStartOkArgs {
            client_properties: Default::default(),
            mechanism: "PLAIN".into(),
            response: plain_response("guest", "wrong"),
            locale: "en_US".into(),
        }),
    })
    .await;

    // Server must reject with a Connection.Close (reply_code 403).
    let close = c.recv_frame().await;
    let code = match close {
        Frame::Method {
            method: AmqpMethod::ConnectionClose(a),
            ..
        } => a.reply_code,
        other => panic!("expected Connection.Close, got {other:?}"),
    };
    assert_eq!(code, 403);
}

#[tokio::test]
async fn idle_connection_is_accepted() {
    // A connection that completes the handshake but sends nothing should stay
    // open (no spurious close) for at least a short window.
    let addr = spawn_broker().await;
    let mut c = AmqpClient::connect(&addr.to_string()).await;
    c.send_raw(&AMQP_PROTOCOL_HEADER).await;
    let _ = c.recv_frame().await;
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionStartOk(ConnectionStartOkArgs {
            client_properties: Default::default(),
            mechanism: "PLAIN".into(),
            response: plain_response("guest", "guest"),
            locale: "en_US".into(),
        }),
    })
    .await;
    let _ = c.recv_frame().await; // Tune
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionTuneOk(ConnectionTuneOkArgs {
            channel_max: 100,
            frame_max: 131_072,
            heartbeat: 0,
        }),
    })
    .await;
    c.send_frame(&Frame::Method {
        channel: 0,
        method: AmqpMethod::ConnectionOpen(ConnectionOpenArgs {
            virtual_host: "/".into(),
            capabilities: String::new(),
            insist: false,
        }),
    })
    .await;
    let _ = c.recv_frame().await; // OpenOk

    // No data should arrive within the quiet window.
    tokio::time::timeout(Duration::from_millis(300), future_no_data(&mut c))
        .await
        .expect_err("expected no data on an idle connection");
}

async fn future_no_data(c: &mut AmqpClient) {
    let mut tmp = [0u8; 1];
    // Returns Ok(0) only on clean close; otherwise blocks until data.
    let _ = c.sock.read(&mut tmp).await;
}
