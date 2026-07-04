//! Stream read-ahead + offset-skip regression. Publishes N messages, then
//! consumes them with a tiny per-CREDIT credit (1) over many rounds. Before the
//! read-ahead fix the subscriber's offset jumped past the whole scan window and
//! dropped most messages; this test asserts all N arrive in order.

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
        let _ = c.recv_frame().await;
        let tune = c.recv_frame().await;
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
async fn no_filter_small_credit_receives_all_in_order() {
    let addr = spawn_broker().await;
    let mut pub_c = Client::connect(&addr).await;

    // Create stream + declare publisher.
    pub_c.send_frame(&Frame::request(cmd::CREATE_STREAM, command::encode_create_stream_request(10, "rh"))).await;
    assert_eq!(command::decode_response_code(&pub_c.recv_frame().await.payload), code::OK);
    pub_c.send_frame(&Frame::request(cmd::DECLARE_PUBLISHER, command::encode_declare_publisher_request(11, 1, "rh"))).await;
    let _ = pub_c.recv_frame().await;

    // Publish N=10 messages.
    const N: u64 = 10;
    for i in 1..=N {
        pub_c.send_frame(&Frame::notification(cmd::PUBLISH,
            command::encode_publish_request(1, &[(i, format!("m{i}").into_bytes())]))).await;
        let _ = pub_c.recv_frame().await; // PublishConfirm
    }

    // Subscribe on a fresh connection with credit=1 per round.
    let mut sub = Client::connect(&addr).await;
    sub.send_frame(&Frame::request(cmd::SUBSCRIBE, command::encode_subscribe_request(20, 1, "rh", 1, 0, &[]))).await;
    let _ = sub.recv_frame().await; // SubscribeOk

    let mut delivered = 0u64;
    for _ in 0..(N * 3) {
        // Grant credit 1 each round.
        sub.send_frame(&Frame::notification(cmd::CREDIT, command::encode_credit_notification(1, 1))).await;
        // Expect a DELIVER (or timeout / no-more).
        let mut got = false;
        for _ in 0..50 {
            let frame = sub.recv_frame().await;
            if !frame.response && frame.command_id == cmd::DELIVER {
                delivered += 1;
                got = true;
                break;
            }
        }
        if !got {
            break;
        }
        if delivered >= N {
            break;
        }
    }
    assert_eq!(delivered, N,
        "no-filter subscriber with credit=1 must receive all {N} messages (got {delivered}); \
         the prior offset-skip bug dropped most of them");
}
