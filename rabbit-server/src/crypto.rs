//! Configuration-value encryption (AES-256-GCM) for sensitive config values.
//!
//! 对位: deps/rabbit `rabbitmqctl encode` + the broker decrypting
//! `encrypted,…` values at config load. Value format:
//!   `encrypted,<base64( nonce[12] || ciphertext+tag )>`
//! Master key: 32 raw bytes (or base64 of 32 bytes) loaded from
//! `RABBITMQ_RS_MASTER_KEY_FILE`.

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use base64::Engine;
use rand::RngCore;

const PREFIX: &str = "encrypted,";

/// Load the 32-byte master key from the file named by
/// `RABBITMQ_RS_MASTER_KEY_FILE`. Accepts raw 32 bytes or base64 of 32 bytes.
/// None if the env var is unset.
pub fn load_master_key() -> Option<[u8; 32]> {
    let path = std::env::var("RABBITMQ_RS_MASTER_KEY_FILE").ok()?;
    let bytes = std::fs::read(&path).ok()?;
    decode_key(&bytes)
}

fn decode_key(bytes: &[u8]) -> Option<[u8; 32]> {
    if bytes.len() == 32 {
        let mut k = [0u8; 32];
        k.copy_from_slice(bytes);
        return Some(k);
    }
    // Try base64 (trimmed).
    let trimmed = std::str::from_utf8(bytes).ok()?.trim();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(trimmed.as_bytes())
        .ok()?;
    if decoded.len() == 32 {
        let mut k = [0u8; 32];
        k.copy_from_slice(&decoded);
        Some(k)
    } else {
        None
    }
}

/// Encrypt `plaintext` into `encrypted,<b64>` using the master key. Random
/// 12-byte nonce. Used by `rabbit-ctl encode` (mirrored there).
pub fn encrypt_value(key: &[u8; 32], plaintext: &str) -> Option<String> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let mut nonce_bytes = [0u8; 12];
    rand::rngs::OsRng.fill_bytes(&mut nonce_bytes);
    let ct = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plaintext.as_bytes())
        .ok()?;
    let mut bundle = Vec::with_capacity(12 + ct.len());
    bundle.extend_from_slice(&nonce_bytes);
    bundle.extend_from_slice(&ct);
    Some(format!(
        "{PREFIX}{}",
        base64::engine::general_purpose::STANDARD.encode(&bundle)
    ))
}

/// If `value` is `encrypted,<b64>`, decrypt it with `key` and return the
/// plaintext. Otherwise return `value` unchanged (passthrough for plaintext
/// config values). Returns None on malformed input or auth failure.
pub fn maybe_decrypt(value: &str, key: Option<&[u8; 32]>) -> Option<String> {
    let Some(rest) = value.strip_prefix(PREFIX) else {
        return Some(value.to_string()); // plaintext — passthrough
    };
    let key = key?;
    let bundle = base64::engine::general_purpose::STANDARD
        .decode(rest.trim().as_bytes())
        .ok()?;
    if bundle.len() < 13 {
        return None;
    }
    let (nonce_bytes, ct) = bundle.split_at(12);
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let plaintext = cipher.decrypt(Nonce::from_slice(nonce_bytes), ct).ok()?;
    String::from_utf8(plaintext).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> [u8; 32] {
        [42u8; 32]
    }

    #[test]
    fn encrypt_decrypt_roundtrip() {
        let k = key();
        let ct = encrypt_value(&k, "my secret password").unwrap();
        assert!(ct.starts_with("encrypted,"));
        let pt = maybe_decrypt(&ct, Some(&k)).unwrap();
        assert_eq!(pt, "my secret password");
    }

    #[test]
    fn plaintext_passthrough() {
        // A non-encrypted value passes through unchanged (with or without key).
        assert_eq!(
            maybe_decrypt("plain-value", Some(&key())).as_deref(),
            Some("plain-value")
        );
        assert_eq!(
            maybe_decrypt("plain-value", None).as_deref(),
            Some("plain-value")
        );
    }

    #[test]
    fn encrypted_without_key_returns_none() {
        let k = key();
        let ct = encrypt_value(&k, "secret").unwrap();
        // No master key → cannot decrypt → None.
        assert!(maybe_decrypt(&ct, None).is_none());
    }

    #[test]
    fn wrong_key_fails() {
        let k = key();
        let ct = encrypt_value(&k, "secret").unwrap();
        let mut wrong = [0u8; 32];
        wrong.copy_from_slice(&[7u8; 32]);
        assert!(maybe_decrypt(&ct, Some(&wrong)).is_none());
    }

    #[test]
    fn nonce_differs_each_encrypt() {
        let k = key();
        let a = encrypt_value(&k, "same").unwrap();
        let b = encrypt_value(&k, "same").unwrap();
        assert_ne!(a, b); // different random nonce → different ciphertext
        assert_eq!(maybe_decrypt(&a, Some(&k)).unwrap(), "same");
    }
}
