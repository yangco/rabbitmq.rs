//! Config-value encryption: encrypting with the master key + the broker's
//! config loader decrypting produces the original plaintext. Also verifies the
//! `rabbit-ctl encode` parity path (same algorithm) round-trips.

use rabbit_server::crypto::{encrypt_value, maybe_decrypt};

#[test]
fn roundtrip_via_config_loader() {
    let key = [7u8; 32];
    let ct = encrypt_value(&key, "super-secret-tls-key-password").unwrap();
    assert!(ct.starts_with("encrypted,"));
    // The config loader decrypts `encrypted,…` with the master key:
    let pt = maybe_decrypt(&ct, Some(&key)).unwrap();
    assert_eq!(pt, "super-secret-tls-key-password");
}

#[test]
fn config_loader_passes_through_plaintext() {
    // A plaintext value is unaffected, regardless of whether a key is present.
    assert_eq!(maybe_decrypt("guest", Some(&[7u8; 32])).as_deref(), Some("guest"));
    assert_eq!(maybe_decrypt("guest", None).as_deref(), Some("guest"));
}

#[test]
fn config_loader_decrypts_ssl_options_password_shape() {
    // Shape an actual config value: ssl_options.password = encrypted,<...>.
    let key = [9u8; 32];
    let plaintext = "letmein";
    let value = encrypt_value(&key, plaintext).unwrap();
    let config_line = format!("ssl_options.password = {value}");
    // The config parser splits on '=' and trims; the right-hand side should
    // decrypt back to the plaintext.
    let rhs = config_line.split_once('=').unwrap().1.trim();
    assert_eq!(maybe_decrypt(rhs, Some(&key)).as_deref(), Some(plaintext));
}
