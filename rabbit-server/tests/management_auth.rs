//! Management API auth + CORS tests: the API rejects unauthenticated requests
//! with 401, accepts valid Basic auth, and answers CORS preflight (OPTIONS)
//! with permissive headers. 对位: rabbitmq_management HTTP basic auth + CORS.

use std::sync::Arc;
use std::time::Duration;

use rabbit_server::auth_store::default_permissions;
use rabbit_server::broker::Broker;
use rabbit_server::connection_registry::{new_channel_registry, new_connection_registry};
use rabbit_server::management::{serve_management_on, MgmtCtx};
use rabbit_server::vhost::default_vhosts;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn http(method: &str, host: &str, path: &str, auth: Option<&str>) -> (u16, String) {
    let mut sock = loop {
        match tokio::net::TcpStream::connect(host).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    let auth_line = auth
        .map(|a| format!("Authorization: Basic {a}\r\n"))
        .unwrap_or_default();
    let req = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\n{auth_line}Connection: close\r\n\r\n");
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    sock.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).to_string();
    let (status_line, rest) = text.split_once("\r\n").unwrap_or(("HTTP/1.1 500", ""));
    let status = status_line.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(500);
    let headers_body = rest.split_once("\r\n\r\n").map(|(h, b)| (h.to_string(), b.to_string())).unwrap_or_default();
    let _ = headers_body;
    // Re-extract headers (incl. CORS) for assertions.
    let headers = rest.split_once("\r\n\r\n").map(|(h, _)| h.to_string()).unwrap_or_default();
    (status, headers)
}

async fn start() -> String {
    let broker = Broker::shared();
    let ctx = Arc::new(MgmtCtx {
        broker: broker.clone(),
        users: rabbit_server::auth_store::default_store(),
        permissions: default_permissions(),
        vhosts: default_vhosts(),
        connections: new_connection_registry(),
        channels: new_channel_registry(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let ctx_mgmt = ctx.clone();
    tokio::spawn(async move { serve_management_on(listener, ctx_mgmt).await; });
    tokio::time::sleep(Duration::from_millis(100)).await;
    format!("127.0.0.1:{port}")
}

#[tokio::test]
async fn rejects_unauthenticated_request() {
    let host = start().await;
    let (status, _) = http("GET", &host, "/api/queues", None).await;
    assert_eq!(status, 401);
}

#[tokio::test]
async fn accepts_basic_auth_guest() {
    let host = start().await;
    // base64("guest:guest") = Z3Vlc3Q6Z3Vlc3Q=
    let (status, _) = http("GET", &host, "/api/queues", Some("Z3Vlc3Q6Z3Vlc3Q=")).await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn rejects_wrong_password() {
    let host = start().await;
    // base64("guest:wrong") = Z3Vlc3Q6d3Jvbmc=
    let (status, _) = http("GET", &host, "/api/queues", Some("Z3Vlc3Q6d3Jvbmc=")).await;
    assert_eq!(status, 401);
}

#[tokio::test]
async fn cors_preflight_returned() {
    let host = start().await;
    // OPTIONS preflight with an Origin header.
    let mut sock = tokio::net::TcpStream::connect(&host).await.unwrap();
    let req = "OPTIONS /api/queues HTTP/1.1\r\nHost: localhost\r\nOrigin: http://app.example.com\r\nAccess-Control-Request-Method: GET\r\nConnection: close\r\n\r\n";
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    sock.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).to_string();
    let status_line = text.lines().next().unwrap();
    let status = status_line.split_whitespace().nth(1).unwrap();
    // CORS preflight should not be 401 (CorsLayer short-circuits OPTIONS) and
    // carries an access-control-allow-origin header.
    assert_ne!(status, "401", "preflight must not be auth-gated; got {status_line}");
    assert!(
        text.to_lowercase().contains("access-control-allow-origin"),
        "missing CORS header in:\n{text}"
    );
}
