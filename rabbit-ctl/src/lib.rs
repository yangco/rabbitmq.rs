//! rabbit-ctl library: cluster administration operations, exposed for reuse
//! and in-tree testing.
//!
//! 对位: deps/rabbit/src/rabbit_ctl.erl (the `rabbitmqctl` CLI). Currently
//! implements `join_cluster`: asks a running broker's management API to add a
//! node to the metadata Raft group.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// POST a `join-cluster` request to a running broker's management API.
///
/// `target` is the broker's management `host:port` (default 15672). The broker
/// adds `node_id` (at cluster address `addr`) to its metadata Raft group as a
/// learner and promotes it to a voter. Returns `Ok` on HTTP 200.
pub async fn join_cluster(target: &str, node_id: u64, addr: &str) -> Result<(), String> {
    let body = serde_json::json!({ "node_id": node_id, "addr": addr }).to_string();
    let code = http_post_json(target, "/api/cluster/join", &body).await?;
    if code == 200 {
        Ok(())
    } else {
        Err(format!("target {target} returned HTTP {code}"))
    }
}

/// GET a JSON endpoint, return the body string.
pub async fn http_get_json(target: &str, path: &str) -> Result<String, String> {
    let mut stream = TcpStream::connect(target)
        .await
        .map_err(|e| format!("connect to {target}: {e}"))?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {target}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.map_err(|e| format!("write: {e}"))?;
    stream.flush().await.map_err(|e| format!("flush: {e}"))?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.map_err(|e| format!("read: {e}"))?;
    let text = String::from_utf8_lossy(&buf).to_string();
    // Find the body (after \r\n\r\n).
    text.split("\r\n\r\n")
        .nth(1)
        .map(|body| body.to_string())
        .ok_or_else(|| "no response body".to_string())
}

/// Fetch cluster status from the management API.
pub async fn cluster_status(target: &str) -> Result<String, String> {
    http_get_json(target, "/api/cluster/status").await
}

/// Fetch list of queues from the management API.
pub async fn list_queues(target: &str) -> Result<String, String> {
    http_get_json(target, "/api/queues").await
}

/// Fetch list of exchanges from the management API.
pub async fn list_exchanges(target: &str) -> Result<String, String> {
    http_get_json(target, "/api/exchanges").await
}

/// Minimal HTTP/1.1 POST: send a JSON body, return the response status code.
///
/// Hand-rolled (no `reqwest`) since the request is one tiny fixed-shape JSON.
/// Sends `Connection: close` and reads just through the response status line.
async fn http_post_json(host_port: &str, path: &str, body: &str) -> Result<u16, String> {
    let mut stream = TcpStream::connect(host_port)
        .await
        .map_err(|e| format!("connect to {host_port}: {e}"))?;
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\nContent-Length: {cl}\r\nConnection: close\r\n\r\n{body}",
        cl = body.len()
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| format!("write: {e}"))?;
    stream.flush().await.map_err(|e| format!("flush: {e}"))?;

    // Read until the end of the response headers (or EOF).
    let mut buf = Vec::new();
    let mut chunk = [0u8; 256];
    loop {
        let n = stream.read(&mut chunk).await.map_err(|e| format!("read: {e}"))?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let status_line = text.lines().next().unwrap_or("");
    // "HTTP/1.1 200 OK" -> "200"
    status_line
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or_else(|| format!("bad status line: {status_line}"))
}

/// Encrypt `value` with the master key from `RABBITMQ_RS_MASTER_KEY_FILE` and
/// return `encrypted,<base64>` for pasting into rabbitmq.conf. 对位:
/// `rabbitmqctl encode`. The broker's config loader decrypts this at load.
pub fn encode_value(value: &str) -> Result<String, String> {
    use aes_gcm::aead::{Aead, KeyInit};
    use aes_gcm::{Aes256Gcm, Key, Nonce};
    use base64::Engine;
    use rand::RngCore;
    let key_path = std::env::var("RABBITMQ_RS_MASTER_KEY_FILE")
        .map_err(|_| "RABBITMQ_RS_MASTER_KEY_FILE is not set".to_string())?;
    let bytes = std::fs::read(&key_path)
        .map_err(|e| format!("failed to read master key file {key_path}: {e}"))?;
    let key = decode_key(&bytes).ok_or_else(|| "master key must be 32 bytes (raw or base64)".to_string())?;
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key));
    let mut nonce = [0u8; 12];
    rand::rngs::OsRng.fill_bytes(&mut nonce);
    let ct = cipher
        .encrypt(Nonce::from_slice(&nonce), value.as_bytes())
        .map_err(|e| format!("encrypt failed: {e}"))?;
    let mut bundle = Vec::with_capacity(12 + ct.len());
    bundle.extend_from_slice(&nonce);
    bundle.extend_from_slice(&ct);
    Ok(format!(
        "encrypted,{}",
        base64::engine::general_purpose::STANDARD.encode(&bundle)
    ))
}

fn decode_key(bytes: &[u8]) -> Option<[u8; 32]> {
    use base64::Engine;
    if bytes.len() == 32 {
        let mut k = [0u8; 32];
        k.copy_from_slice(bytes);
        return Some(k);
    }
    let trimmed = std::str::from_utf8(bytes).ok()?.trim();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(trimmed.as_bytes())
        .ok()?;
    (decoded.len() == 32).then(|| {
        let mut k = [0u8; 32];
        k.copy_from_slice(&decoded);
        k
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    /// Read one HTTP request fully (headers + Content-Length body).
    async fn read_request(sock: &mut TcpStream) -> String {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 512];
        loop {
            let n = sock.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let header_end = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let cl = header_str
            .lines()
            .find(|l| l.to_ascii_lowercase().contains("content-length:"))
            .and_then(|l| l.split(':').nth(1))
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(0);
        while buf.len() < header_end + cl {
            let n = sock.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        String::from_utf8_lossy(&buf).to_string()
    }

    /// One-shot HTTP server: capture the request, reply with `status`.
    async fn echo_server(status: u16) -> (String, tokio::sync::oneshot::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let req = read_request(&mut sock).await;
            let _ = tx.send(req);
            let resp = format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\n\r\n");
            sock.write_all(resp.as_bytes()).await.unwrap();
        });
        (addr, rx)
    }

    #[tokio::test]
    async fn join_cluster_posts_correct_request() {
        let (addr, rx) = echo_server(200).await;
        join_cluster(&addr, 7, "127.0.0.1:5673").await.unwrap();
        let req = rx.await.unwrap();
        assert!(req.starts_with("POST /api/cluster/join HTTP/1.1"), "got: {req}");
        assert!(req.contains("\"node_id\":7"), "got: {req}");
        assert!(req.contains("\"addr\":\"127.0.0.1:5673\""), "got: {req}");
    }

    #[tokio::test]
    async fn join_cluster_surfaces_non_200() {
        let (addr, _rx) = echo_server(500).await;
        let err = join_cluster(&addr, 7, "127.0.0.1:5673").await.unwrap_err();
        assert!(err.contains("500"), "got: {err}");
    }
}
