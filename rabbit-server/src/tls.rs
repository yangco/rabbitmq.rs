//! TLS server configuration + peer-identity extraction.
//!
//! 对位: deps/rabbit/src/rabbit_ssl_options.erl +
//! rabbit_net.erl (TLS transport). Loads PEM cert + key (and optional client
//! CA for mTLS) into a `rustls::ServerConfig`. Encrypted private keys are not
//! decrypted this phase (unencrypted PEM only); `password` is accepted for
//! forward compatibility. Peer identity (mTLS client cert CN/SAN) is extracted
//! in [`extract_peer_identity`] for SASL EXTERNAL.

use std::path::PathBuf;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use rustls_pemfile::{certs, private_key};
use thiserror::Error;

#[derive(Debug, Clone, Default)]
pub struct SslOptions {
    pub certfile: PathBuf,
    pub keyfile: PathBuf,
    /// When set, enables client-cert verification (mTLS).
    pub cacertfile: Option<PathBuf>,
    /// Accepted for forward compat (encrypted-key decryption is a follow-up).
    pub password: Option<String>,
    /// `verify_peer` enables mTLS verification; `none` skips it.
    pub verify_peer: bool,
    /// When mTLS is on, refuse the connection if the client offers no cert.
    pub fail_if_no_peer_cert: bool,
}

#[derive(Debug, Error)]
pub enum TlsError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("no private key in {0}")]
    NoKey(String),
    #[error("rustls error: {0}")]
    Rustls(#[from] rustls::Error),
    #[error("verifier build error: {0}")]
    Verifier(String),
}

/// Build a `rustls::ServerConfig` from PEM files. When `cacertfile` is set +
/// `verify_peer`, configures mTLS client-cert verification.
pub fn build_server_config(opts: &SslOptions) -> Result<Arc<ServerConfig>, TlsError> {
    let certs = load_certs(&opts.certfile)?;
    let key = load_key(&opts.keyfile)?;

    let config = if opts.verify_peer || opts.cacertfile.is_some() {
        let mut roots = RootCertStore::empty();
        let ca_path = opts
            .cacertfile
            .as_ref()
            .ok_or_else(|| TlsError::Verifier("cacertfile required for verify_peer".into()))?;
        for cert in load_certs(ca_path)? {
            roots.add(cert).map_err(|e| {
                TlsError::Verifier(format!("failed to add CA cert: {e:?}"))
            })?;
        }
        let mut builder = WebPkiClientVerifier::builder(Arc::new(roots));
        if !opts.fail_if_no_peer_cert {
            // Accept the connection even if the client sends no certificate
            // (peer_identity will simply be absent). 对位
            // `fail_if_no_peer_cert = false`.
            builder = builder.allow_unauthenticated();
        }
        let verifier = builder
            .build()
            .map_err(|e| TlsError::Verifier(format!("{e:?}")))?;
        ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)?
    } else {
        ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)?
    };
    Ok(Arc::new(config))
}

fn load_certs(path: &PathBuf) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let mut reader = std::io::BufReader::new(std::fs::File::open(path)?);
    Ok(certs(&mut reader).collect::<Result<Vec<_>, _>>()?)
}

fn load_key(path: &PathBuf) -> Result<PrivateKeyDer<'static>, TlsError> {
    let mut reader = std::io::BufReader::new(std::fs::File::open(path)?);
    private_key(&mut reader)?
        .ok_or_else(|| TlsError::NoKey(path.display().to_string()))
}

/// Extract the mTLS peer's identity (first SAN DNS name, fallback subject CN)
/// from a server-side TLS stream. `None` when no client cert was presented or
/// the cert carries no usable name. 对位: rabbit_ssl peer_cert_subject +
/// `rabbit_access_control` user lookup.
pub fn extract_peer_identity(
    stream: &tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
) -> Option<String> {
    let conn = stream.get_ref().1;
    let cert = conn.peer_certificates()?.first()?;
    identity_from_cert_der(cert.as_ref())
}

/// Parse an X.509 DER cert → identity string: first SAN DNS name if present,
/// else the subject commonName. 对位: RabbitMQ maps the client cert subject to
/// a username.
pub(crate) fn identity_from_cert_der(der: &[u8]) -> Option<String> {
    let (_, cert) = x509_parser::parse_x509_certificate(der).ok()?;
    // Prefer SAN DNS names (modern X.509 best practice).
    if let Ok(Some(san)) = cert.subject_alternative_name() {
        if let Some(dns) = san.value.general_names.iter().find_map(|gn| match gn {
            x509_parser::extensions::GeneralName::DNSName(s) => Some(s.to_string()),
            _ => None,
        }) {
            return Some(dns);
        }
    }
    // Fall back to the subject commonName.
    let subject = cert.subject();
    let cn = subject
        .iter_common_name()
        .next()
        .and_then(|cn| cn.as_str().ok().map(|s| s.to_string()));
    cn
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_from_cert_extracts_san_then_cn() {
        // rcgen cert with a SAN DNS name; extract should return it.
        let ck = rcgen::generate_simple_self_signed(vec!["alice-host".to_string()]).unwrap();
        let der = ck.cert.der();
        assert_eq!(identity_from_cert_der(der.as_ref()), Some("alice-host".to_string()));
    }
}
