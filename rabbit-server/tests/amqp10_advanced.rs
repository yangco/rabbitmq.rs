//! AMQP 1.0 advanced integration: publish a message with full message sections
//! (Header + Properties + ApplicationProperties + Data body) over AMQP 1.0,
//! then verify via the management API that it landed in the queue + the body
//! survived the section→Content mapping. Exercises §3.1 (sections), §3.2
//! (credit/delivery-map by draining the Disposition reply), §3.4 (frame parse).

use std::sync::Arc;
use std::time::Duration;

use amqp10_codec::frame::{decode_header, extract_body};
use amqp10_codec::message;
use amqp10_codec::performative::{self, desc};
use amqp10_codec::types::{decode, Value};
use rabbit_server::auth_store::default_permissions;
use rabbit_server::broker::Broker;
use rabbit_server::connection_registry::{new_channel_registry, new_connection_registry};
use rabbit_server::management::{serve_management_on, MgmtCtx};
use rabbit_server::node_sup::serve_listener;
use rabbit_server::vhost::default_vhosts;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn http(method: &str, host: &str, path: &str, body: Option<&str>) -> (u16, String) {
    let mut sock = loop {
        match TcpStream::connect(host).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    let b = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n\
         Content-Length: {len}\r\nAuthorization: Basic Z3Vlc3Q6Z3Vlc3Q=\r\nConnection: close\r\n\r\n{b}",
        len = b.len()
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    sock.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).to_string();
    let (status_line, rest) = text.split_once("\r\n").unwrap_or(("HTTP/1.1 500", ""));
    let status = status_line.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(500);
    let body = rest.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, body)
}

struct BrokerAddrs { amqp: String, mgmt: String }

async fn spawn() -> BrokerAddrs {
    let broker = Broker::shared();
    let users = rabbit_server::auth_store::default_store();
    let ctx = Arc::new(MgmtCtx {
        broker: broker.clone(), users, permissions: default_permissions(),
        vhosts: default_vhosts(), connections: new_connection_registry(),
        channels: new_channel_registry(),
    });
    let amqp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let amqp = amqp_listener.local_addr().unwrap().to_string();
    let mgmt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mgmt = mgmt_listener.local_addr().unwrap().to_string();
    let broker_c = broker.clone();
    let (users_c, conns_c, chans_c) = (ctx.users.clone(), ctx.connections.clone(), ctx.channels.clone());
    tokio::spawn(async move {
        serve_listener(amqp_listener, broker_c, users_c, None, conns_c, chans_c, None).await;
    });
    let ctx_m = ctx.clone();
    tokio::spawn(async move { serve_management_on(mgmt_listener, ctx_m).await; });
    tokio::time::sleep(Duration::from_millis(150)).await;
    BrokerAddrs { amqp, mgmt }
}

fn perf_frame(channel: u16, descriptor: u64, fields: &[Value]) -> Vec<u8> {
    let mut body = Vec::new();
    performative::encode_performative(descriptor, fields, &mut body);
    let mut frame = Vec::new();
    amqp10_codec::frame::encode_frame(amqp10_codec::frame::TYPE_AMQP, channel, &body, &mut frame);
    frame
}

#[tokio::test]
async fn amqp10_publish_with_sections_lands_in_queue() {
    let b = spawn().await;

    // 1. AMQP 1.0 connect.
    let mut sock = TcpStream::connect(&b.amqp).await.unwrap();
    let mut rbuf = Vec::new();
    sock.write_all(b"AMQP\x00\x01\x00\x00").await.unwrap();
    // Read + discard the server's 8-byte AMQP 1.0 protocol header (it's not a
    // frame; the Open frame follows it).
    {
        let mut hdr = [0u8; 8];
        sock.read_exact(&mut hdr).await.unwrap();
        assert_eq!(&hdr, b"AMQP\x00\x01\x00\x00");
    }

    // Helper to await one inbound frame by descriptor.
    // Read frames until we see `want`; coalesced-safe.
    async fn expect(sock: &mut TcpStream, rbuf: &mut Vec<u8>, want: u64) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if rbuf.len() >= 8 {
                if let Ok(hdr) = decode_header(rbuf) {
                    let size = hdr.size as usize;
                    if rbuf.len() >= size {
                        let frame_data: Vec<u8> = rbuf.drain(..size).collect();
                        if let Ok(body) = extract_body(&hdr, &frame_data) {
                            let mut cursor = &body[..];
                            if let Ok(v) = decode(&mut cursor) {
                                if let Some((d, _)) = v.as_described() {
                                    if d.as_ulong() == Some(want) {
                                        return;
                                    }
                                }
                            }
                        }
                        continue;
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("timed out waiting for 0x{:x}", want);
            }
            let mut tmp = [0u8; 4096];
            let n = sock.read(&mut tmp).await.expect("read");
            rbuf.extend_from_slice(&tmp[..n]);
        }
    }

    expect(&mut sock, &mut rbuf, desc::OPEN).await; // server Open

    sock.write_all(&perf_frame(0, desc::OPEN, &[
        Value::Str("client".into()),
        Value::Str("localhost".into()),
        Value::Uint(65536),
        Value::Uint(1000),
    ])).await.unwrap();

    sock.write_all(&perf_frame(1, desc::BEGIN, &[
        Value::Null, Value::Uint(1), Value::Uint(65535), Value::Uint(65536),
    ])).await.unwrap();
    expect(&mut sock, &mut rbuf, desc::BEGIN).await;

    // Attach a sender link to queue "q1".
    let target = Value::Described(
        Box::new(Value::Ulong(0x29)),
        Box::new(Value::List(vec![Value::Str("q1".into())])),
    );
    sock.write_all(&perf_frame(1, desc::ATTACH, &[
        Value::Str("sender-1".into()),
        Value::Uint(0),
        Value::Bool(false), // role = sender
        Value::Null, Value::Null,
        Value::Null,
        target,
    ])).await.unwrap();
    expect(&mut sock, &mut rbuf, desc::ATTACH).await;

    // 2. Transfer a message with Header + Properties + ApplicationProperties + Data.
    let msg = message::AmqpMessage {
        header: Some(message::AmqpHeader { durable: true, priority: 5, ttl: None, ..Default::default() }),
        properties: Some(message::AmqpProperties {
            content_type: Some("text/plain".into()),
            subject: Some("hello".into()),
            ..Default::default()
        }),
        application_properties: Some(vec![("pri".into(), Value::Int(5))]),
        body: message::AmqpBody::Data(b"section-body".to_vec()),
        ..Default::default()
    };
    let mut payload = Vec::new();
    message::encode_message(&msg, &mut payload);
    sock.write_all(&performative::encode_transfer_frame(
        1, 0, 1, &[1u8], &payload, true, 0, false,
    )).await.unwrap();
    expect(&mut sock, &mut rbuf, desc::DISPOSITION).await;

    // 3. Verify the body survived via management basic.get (cross-protocol:
    //    AMQP 1.0 publish → 0-9-1 ContentMessage → API get).
    let mut got_body = String::new();
    for _ in 0..50 {
        let (_s, body) = http("POST", &b.mgmt, "/api/queues/%2F/q1/get", Some(r#"{"count":1}"#)).await;
        if body.contains("section-body") {
            got_body = body;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(got_body.contains("section-body"),
        "AMQP 1.0 published body should survive section→Content mapping; got: {got_body}");
}
