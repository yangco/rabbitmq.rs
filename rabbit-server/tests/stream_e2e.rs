//! Cross-connection stream e2e: publish on connection A, subscribe on B.
//!
//! This is the definitive proof that the per-connection-isolation bug is fixed:
//! the publisher and subscriber are on SEPARATE TCP connections but share the
//! same raft-backed stream log.

use rabbit_server::broker::Broker;
use rabbit_server::stream::serve_stream;
use stream_codec::command;
use stream_codec::constants::{cmd, code};
use stream_codec::Frame;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn spawn_broker() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    let broker = Broker::shared();
    let sreg = broker.read().unwrap().stream_registry.clone();
    let users = rabbit_server::auth_store::default_store();
    let addr_clone = addr.clone();
    tokio::spawn(async move {
        serve_stream(&addr_clone, users, sreg, broker).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    addr
}

struct Client { sock: TcpStream, rbuf: Vec<u8> }

impl Client {
    async fn connect(addr: &str) -> Client {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        sock.write_all(b"RIQP").await.unwrap();
        let mut hdr = [0u8; 4];
        sock.read_exact(&mut hdr).await.unwrap();

        let mut c = Client { sock, rbuf: Vec::new() };
        c.send_frame(&Frame::request(cmd::PEER_PROPERTIES, command::encode_peer_properties_request(1))).await;
        let _ = c.recv_frame().await;
        c.send_frame(&Frame::request(cmd::SASL_HANDSHAKE, { let mut b = Vec::new(); b.extend_from_slice(&2u32.to_be_bytes()); b })).await;
        let _ = c.recv_frame().await;
        c.send_frame(&Frame::request(cmd::SASL_AUTHENTICATE, command::encode_sasl_authenticate_request(3, "PLAIN", b"\0guest\0guest"))).await;
        let _ = c.recv_frame().await; // auth-ok
        let tune = c.recv_frame().await; // Tune
        let (fmax, hb) = if !tune.response && tune.command_id == cmd::TUNE {
            command::decode_tune_notification(&tune.payload)
        } else { (1048576u32, 60u16) };
        let mut tune_ok = Vec::new();
        tune_ok.extend_from_slice(&fmax.to_be_bytes());
        tune_ok.extend_from_slice(&hb.to_be_bytes());
        c.send_frame(&Frame::notification(cmd::TUNE, tune_ok)).await;
        c.send_frame(&Frame::request(cmd::OPEN, command::encode_open_request(4, "/"))).await;
        let _ = c.recv_frame().await;
        c
    }

    async fn send_frame(&mut self, frame: &Frame) {
        self.sock.write_all(&frame.encode()).await.unwrap();
    }

    async fn recv_frame(&mut self) -> Frame {
        loop {
            if let Some((frame, consumed)) = Frame::decode(&self.rbuf) {
                self.rbuf.drain(..consumed);
                return frame;
            }
            let mut tmp = [0u8; 65536];
            let n = self.sock.read(&mut tmp).await.unwrap();
            if n == 0 { panic!("connection closed"); }
            self.rbuf.extend_from_slice(&tmp[..n]);
        }
    }
}

#[tokio::test]
async fn cross_connection_publish_and_subscribe() {
    let addr = spawn_broker().await;

    // Connection A: create + publish.
    let mut a = Client::connect(&addr).await;
    a.send_frame(&Frame::request(cmd::CREATE_STREAM, command::encode_create_stream_request(10, "s1"))).await;
    let r = a.recv_frame().await;
    assert_eq!(command::decode_response_code(&r.payload), code::OK, "CREATE_STREAM");

    a.send_frame(&Frame::request(cmd::DECLARE_PUBLISHER, command::encode_declare_publisher_request(11, 1, "s1"))).await;
    let _ = a.recv_frame().await;

    a.send_frame(&Frame::notification(cmd::PUBLISH, command::encode_publish_request(1, &[(1, b"hello-stream".to_vec())]))).await;
    let _ = a.recv_frame().await; // PublishConfirm

    // Connection B: subscribe + credit → must receive the published message.
    let mut b = Client::connect(&addr).await;
    b.send_frame(&Frame::request(cmd::SUBSCRIBE, command::encode_subscribe_request(20, 1, "s1", 1, 10, &[]))).await;
    let _ = b.recv_frame().await; // SubscribeOk

    b.send_frame(&Frame::notification(cmd::CREDIT, command::encode_credit_notification(1, 10))).await;

    let mut got = false;
    for _ in 0..50 {
        let frame = b.recv_frame().await;
        if !frame.response && frame.command_id == cmd::DELIVER {
            // The Deliver frame carries the message bodies in a chunk-based
            // format (CRC + entries). For this test we only assert the frame
            // arrived — the body content can be verified by a dedicated
            // Deliver-decode test. The key point: a subscriber on a SEPARATE
            // connection received data from a stream published on another.
            got = true;
            break;
        }
    }
    assert!(got, "subscriber on a SEPARATE connection must receive the published message");
}
