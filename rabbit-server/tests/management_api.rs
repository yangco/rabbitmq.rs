//! End-to-end management HTTP API tests.
//!
//! Spins up the real broker (`serve_listener`) + the management server
//! (`serve_management_on`) on ephemeral ports with SHARED registries, then
//! drives the API through a minimal HTTP/1.1 client (no extra deps). Covers
//! write ops, users/permissions/vhosts, policies, aliveness-test, definitions
//! import, and the live connection registry.

use std::sync::Arc;
use std::time::Duration;

use rabbit_server::auth_store::{default_permissions, default_store};
use rabbit_server::broker::Broker;
use rabbit_server::connection_registry::{new_channel_registry, new_connection_registry};
use rabbit_server::management::{serve_management_on, MgmtCtx};
use rabbit_server::node_sup::serve_listener;
use rabbit_server::vhost::default_vhosts;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// ---- Minimal HTTP/1.1 client ----

struct HttpResponse {
    status: u16,
    body: String,
}

async fn http(method: &str, host: &str, path: &str, body: Option<&str>) -> HttpResponse {
    // Retry connect briefly — the management listener may still be coming up.
    let mut sock = loop {
        match TcpStream::connect(host).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n\
         Content-Length: {len}\r\nAuthorization: Basic Z3Vlc3Q6Z3Vlc3Q=\r\nConnection: close\r\n\r\n{body}",
        len = body.len()
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    sock.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).to_string();
    let (status_line, rest) = text.split_once("\r\n").unwrap_or(("HTTP/1.1 500", ""));
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(500);
    let body = rest.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    HttpResponse { status, body }
}

// ---- Harness ----

struct Harness {
    host: String,
    amqp_port: u16,
}

async fn start() -> Harness {
    let broker = Broker::shared();
    let users = default_store();
    let permissions = default_permissions();
    let vhosts = default_vhosts();
    let connections = new_connection_registry();
    let channels = new_channel_registry();

    let ctx = Arc::new(MgmtCtx {
        broker: broker.clone(),
        users: users.clone(),
        permissions: permissions.clone(),
        vhosts: vhosts.clone(),
        connections: connections.clone(),
        channels: channels.clone(),
    });

    let mgmt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mgmt_port = mgmt_listener.local_addr().unwrap().port();
    let ctx_mgmt = ctx.clone();
    tokio::spawn(async move { serve_management_on(mgmt_listener, ctx_mgmt).await; });

    let amqp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let amqp_port = amqp_listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        serve_listener(amqp_listener, broker, users, None, connections, channels, None).await;
    });

    // Let both listeners arm.
    tokio::time::sleep(Duration::from_millis(100)).await;
    Harness {
        host: format!("127.0.0.1:{mgmt_port}"),
        amqp_port,
    }
}

// ---- Tests ----

#[tokio::test]
async fn overview_and_lists() {
    let h = start().await;
    let r = http("GET", &h.host, "/api/overview", None).await;
    assert_eq!(r.status, 200);
    assert!(r.body.contains("rabbitmq.rs"));
    assert_eq!(http("GET", &h.host, "/api/whoami", None).await.status, 200);
}

#[tokio::test]
async fn exchange_create_then_delete() {
    let h = start().await;
    let body = r#"{"type":"fanout","durable":true}"#;
    let r = http("PUT", &h.host, "/api/exchanges/%2F/ex1", Some(body)).await;
    assert_eq!(r.status, 201);

    let list = http("GET", &h.host, "/api/exchanges", None).await;
    assert!(list.body.contains("ex1"));

    let del = http("DELETE", &h.host, "/api/exchanges/%2F/ex1", None).await;
    assert_eq!(del.status, 204);
    let list2 = http("GET", &h.host, "/api/exchanges", None).await;
    assert!(!list2.body.contains("ex1"));
}

#[tokio::test]
async fn queue_declare_get_message_purge_delete() {
    let h = start().await;
    // Declare a queue.
    let r = http("PUT", &h.host, "/api/queues/%2F/q1", Some(r#"{"durable":true}"#)).await;
    assert_eq!(r.status, 201);

    // Publish a message by routing through the broker (use Publish directly is
    // not possible over HTTP; instead use the queue actor via a tiny AMQP
    // publish). Simpler: publish via a raw AMQP 0-9-1 exchange of frames is
    // heavy — instead drive Publish by re-using the broker's route helper. For
    // this test we only verify stats + purge + get-empty + delete, which need
    // no publish. Publish is covered by the AMQP tests.

    // Detail (stats) works.
    let detail = http("GET", &h.host, "/api/queues/%2F/q1", None).await;
    assert_eq!(detail.status, 200);

    // get (empty queue → empty array, 200).
    let got = http("POST", &h.host, "/api/queues/%2F/q1/get", Some(r#"{"count":1}"#)).await;
    assert_eq!(got.status, 200);
    assert!(got.body == "[]" || got.body.contains("[]"), "body was: {}", got.body);

    // Purge.
    assert_eq!(
        http("DELETE", &h.host, "/api/queues/%2F/q1/contents", None).await.status,
        204
    );
    // Delete.
    assert_eq!(
        http("DELETE", &h.host, "/api/queues/%2F/q1", None).await.status,
        204
    );
}

#[tokio::test]
async fn users_permissions_crud() {
    let h = start().await;
    // PUT user alice.
    let r = http(
        "PUT",
        &h.host,
        "/api/users/alice",
        Some(r#"{"password":"wonderland","tags":"management,policymaker"}"#),
    )
    .await;
    assert_eq!(r.status, 201);

    let list = http("GET", &h.host, "/api/users", None).await;
    assert!(list.body.contains("alice"));

    // PUT permission for alice on /.
    let r = http(
        "PUT",
        &h.host,
        "/api/permissions/%2F/alice",
        Some(r#"{"configure":".*","write":".*","read":".*"}"#),
    )
    .await;
    assert_eq!(r.status, 201);
    let perms = http("GET", &h.host, "/api/permissions", None).await;
    assert!(perms.body.contains("alice"));

    // Delete permission + user.
    assert_eq!(
        http("DELETE", &h.host, "/api/permissions/%2F/alice", None).await.status,
        204
    );
    assert_eq!(http("DELETE", &h.host, "/api/users/alice", None).await.status, 204);
}

#[tokio::test]
async fn vhosts_crud() {
    let h = start().await;
    assert_eq!(
        http("PUT", &h.host, "/api/vhosts/test-vh", None).await.status,
        201
    );
    let list = http("GET", &h.host, "/api/vhosts", None).await;
    assert!(list.body.contains("test-vh"));
    assert_eq!(
        http("DELETE", &h.host, "/api/vhosts/test-vh", None).await.status,
        204
    );
    // Default vhost refuses deletion.
    assert_eq!(
        http("DELETE", &h.host, "/api/vhosts/%2F", None).await.status,
        400
    );
}

#[tokio::test]
async fn policies_crud() {
    let h = start().await;
    let body = r#"{"pattern":"^hi.*","apply_to":"queues","priority":5,"definition":{"x-message-ttl":1000}}"#;
    assert_eq!(
        http("PUT", &h.host, "/api/policies/%2F/ttl-pol", Some(body)).await.status,
        201
    );
    let list = http("GET", &h.host, "/api/policies", None).await;
    assert!(list.body.contains("ttl-pol"));
    assert!(list.body.contains("x-message-ttl"));
    // Operator policy on a separate endpoint.
    assert_eq!(
        http("PUT", &h.host, "/api/operator_policies/%2F/op-pol", Some(body)).await.status,
        201
    );
    let op = http("GET", &h.host, "/api/operator_policies", None).await;
    assert!(op.body.contains("op-pol"));
    // User-policy list must NOT contain the operator policy.
    let user = http("GET", &h.host, "/api/policies", None).await;
    assert!(!user.body.contains("op-pol"));
    // Delete.
    assert_eq!(
        http("DELETE", &h.host, "/api/policies/%2F/ttl-pol", None).await.status,
        204
    );
    assert_eq!(
        http("DELETE", &h.host, "/api/operator_policies/%2F/op-pol", None).await.status,
        204
    );
}

#[tokio::test]
async fn parameters_crud() {
    let h = start().await;
    let body = r#"{"value":{"foo":"bar"}}"#;
    assert_eq!(
        http("PUT", &h.host, "/api/parameters/shovel/sh1", Some(body)).await.status,
        201
    );
    let list = http("GET", &h.host, "/api/parameters", None).await;
    assert!(list.body.contains("sh1"));
    assert_eq!(
        http("DELETE", &h.host, "/api/parameters/shovel/sh1", None).await.status,
        204
    );
}

#[tokio::test]
async fn aliveness_test_passes() {
    let h = start().await;
    let r = http("GET", &h.host, "/api/aliveness-test/%2F", None).await;
    assert_eq!(r.status, 200, "body: {}", r.body);
    assert!(r.body.contains("\"ok\""));
}

#[tokio::test]
async fn definitions_import() {
    let h = start().await;
    let body = r#"{
        "exchanges":[{"name":"imp-ex","type":"topic","durable":true}],
        "queues":[{"name":"imp-q","durable":true}],
        "bindings":[{"source":"imp-ex","destination":"imp-q","routing_key":"rk"}]
    }"#;
    let r = http("POST", &h.host, "/api/definitions", Some(body)).await;
    assert_eq!(r.status, 200, "body: {}", r.body);
    let ex = http("GET", &h.host, "/api/exchanges", None).await;
    assert!(ex.body.contains("imp-ex"));
    let q = http("GET", &h.host, "/api/queues", None).await;
    assert!(q.body.contains("imp-q"));
    let b = http("GET", &h.host, "/api/bindings", None).await;
    assert!(b.body.contains("imp-ex"));
}

#[tokio::test]
async fn nodes_and_healthcheck() {
    let h = start().await;
    let nodes = http("GET", &h.host, "/api/nodes", None).await;
    assert_eq!(nodes.status, 200);
    assert!(nodes.body.contains("rabbit@node"));
    let hc = http("GET", &h.host, "/api/healthchecks/node", None).await;
    assert_eq!(hc.status, 200);
    assert!(hc.body.contains("\"ok\""));
}

#[tokio::test]
async fn connection_registers_in_api() {
    let h = start().await;
    // Open a raw TCP connection to the AMQP port — the reader's pre_start
    // registers it regardless of handshake progress. Send the protocol header
    // so the read loop has something, then poll /api/connections.
    let mut sock = TcpStream::connect(format!("127.0.0.1:{}", h.amqp_port))
        .await
        .unwrap();
    sock.write_all(b"AMQP\x00\x00\x09\x01").await.unwrap();

    // Poll for registration (pre_start runs shortly after accept).
    let mut found = false;
    for _ in 0..50 {
        let list = http("GET", &h.host, "/api/connections", None).await;
        if list.body.contains("\"peer_host\"") {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(found, "connection did not appear in /api/connections");

    // Channels endpoint is reachable (may be empty — no channel opened).
    let ch = http("GET", &h.host, "/api/channels", None).await;
    assert_eq!(ch.status, 200);
}
