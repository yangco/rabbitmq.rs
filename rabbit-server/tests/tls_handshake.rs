//! TLS transport test: a rustls client connects to the TLS listener, sends the
//! AMQP 0-9-1 protocol header, and receives `Connection.Start` back — proving
//! the TLS handshake + the generalized boxed AsyncRead/AsyncWrite halves carry
//! AMQP frames end-to-end. Self-signed cert generated at test time via `rcgen`.

use std::sync::Arc;

use rabbit_server::auth_store::default_store;
use rabbit_server::broker::Broker;
use rabbit_server::connection_registry::{new_channel_registry, new_connection_registry};
use rabbit_server::node_sup::serve_listener;
use rabbit_server::tls::{build_server_config, SslOptions};
use rustls::client::danger::ServerCertVerifier;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::ClientConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A test cert verifier that accepts anything — the self-signed test cert
/// isn't chained to a trusted CA, so we skip verification in the test client.
#[derive(Debug)]
struct NoVerify;
impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer,
        _intermediates: &[CertificateDer],
        _server_name: &ServerName,
        _ocsp: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

#[tokio::test]
async fn tls_listener_handshake_then_amqp_start() {
    // 1. Generate a self-signed cert + key with rcgen.
    let cert_key =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).expect("rcgen cert");
    let cert_pem = cert_key.cert.pem();
    let key_pem = cert_key.key_pair.serialize_pem();

    let tmp = tempfile::tempdir().expect("tempdir");
    let cert_path = tmp.path().join("cert.pem");
    let key_path = tmp.path().join("key.pem");
    std::fs::write(&cert_path, cert_pem).unwrap();
    std::fs::write(&key_path, key_pem).unwrap();

    // 2. Build the server TLS config.
    let opts = SslOptions {
        certfile: cert_path,
        keyfile: key_path,
        ..Default::default()
    };
    let server_cfg = build_server_config(&opts).expect("server config");

    // 3. Start the broker with a TLS listener on an ephemeral port.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let broker = Broker::shared();
    tokio::spawn(async move {
        serve_listener(
            listener,
            broker,
            default_store(),
            None,
            new_connection_registry(),
            new_channel_registry(),
            Some(server_cfg),
        )
        .await;
    });

    // 4. rustls client connects + trusts nothing strictly (self-signed).
    let client_cfg = Arc::new(
        ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerify))
            .with_no_client_auth(),
    );
    let connector = tokio_rustls::TlsConnector::from(client_cfg);
    let sock = TcpStream::connect(addr).await.expect("tcp connect");
    let domain = ServerName::try_from("localhost").unwrap();
    let mut tls = connector.connect(domain, sock).await.expect("tls handshake");

    // 5. Send the AMQP 0-9-1 protocol header.
    tls.write_all(b"AMQP\x00\x00\x09\x01").await.expect("send header");

    // 6. Read the server's first frame. It must be a METHOD frame (type 0x01)
    //    carrying Connection.Start (class 10, method 10) — proving AMQP frames
    //    round-trip over TLS.
    let mut hdr = [0u8; 7]; // frame type + channel(2) + size(4)
    tokio::time::timeout(std::time::Duration::from_secs(3), tls.read_exact(&mut hdr))
        .await
        .expect("read did not time out")
        .expect("read frame header");
    assert_eq!(hdr[0], 0x01, "expected a METHOD (0x01) frame, got 0x{:02x}", hdr[0]);
    // payload size = hdr[3..7] big-endian u32
    let size = u32::from_be_bytes([hdr[3], hdr[4], hdr[5], hdr[6]]) as usize;
    let mut payload = vec![0u8; size + 1]; // + frame-end byte
    tls.read_exact(&mut payload).await.expect("read payload");
    // class 10 (connection), method 10 (start) — first 4 bytes of the method
    // payload (after the 2-byte frame-size already consumed).
    assert_eq!(&payload[..4], &[0x00, 0x0A, 0x00, 0x0A], "expected Connection.Start");
}
