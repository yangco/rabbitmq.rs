//! Connection authentication.
//!
//! 对位: deps/rabbit/src/rabbit_auth_mechanism_plain.erl +
//! deps/rabbit/src/rabbit_access_control.erl.
//!
//! P1 scope: SASL PLAIN only, against an in-memory user table seeded with
//! `guest/guest` (the RabbitMQ default). The localhost-only restriction on the
//! `guest` user is **relaxed for P1** to ease testing; it returns when real
//! `rabbit_access_control` lands in P2.

/// Authentication failure reason.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AuthError {
    #[error("malformed PLAIN response")]
    MalformedPlain,
    #[error("non-UTF-8 credential field")]
    BadEncoding,
    #[error("unsupported SASL mechanism: {0}")]
    UnsupportedMechanism(String),
    #[error("access refused")]
    AccessRefused,
}

/// Parse a SASL PLAIN response into (authcid, passwd).
///
/// Wire format (对位 rabbit_auth_mechanism_plain.erl:74 `extract_elem`):
///   `[0x00] <authcid> [0x00] <passwd>`
pub fn parse_plain_response(resp: &[u8]) -> Result<(String, String), AuthError> {
    if resp.is_empty() || resp[0] != 0 {
        return Err(AuthError::MalformedPlain);
    }
    let rest = &resp[1..];
    let nul = rest
        .iter()
        .position(|&b| b == 0)
        .ok_or(AuthError::MalformedPlain)?;
    let user = std::str::from_utf8(&rest[..nul])
        .map_err(|_| AuthError::BadEncoding)?
        .to_string();
    let pass = std::str::from_utf8(&rest[nul + 1..])
        .map_err(|_| AuthError::BadEncoding)?
        .to_string();
    Ok((user, pass))
}

/// Authenticate a connection given the client's chosen mechanism and response.
/// On success returns the authenticated username.
///
/// P8: supports PLAIN + AMQPLAIN against a [`UserStore`](crate::auth_store).
pub fn authenticate(
    mechanism: &str,
    response: &[u8],
    users: &crate::auth_store::SharedUserStore,
) -> Result<String, AuthError> {
    let (user, pass) = match mechanism {
        "PLAIN" => parse_plain_response(response)?,
        "AMQPLAIN" => parse_amqplain_response(response)?,
        other => return Err(AuthError::UnsupportedMechanism(other.to_string())),
    };
    let store = users.read().unwrap();
    let entry = store
        .get(&user)
        .ok_or(AuthError::AccessRefused)?;
    if entry.password != pass {
        return Err(AuthError::AccessRefused);
    }
    Ok(user)
}

/// Parse an AMQPLAIN response (a field table with login + password longstr).
fn parse_amqplain_response(resp: &[u8]) -> Result<(String, String), AuthError> {
    let mut cursor = resp;
    let table = amqp_codec::domain::read_table(&mut cursor).map_err(|_| AuthError::MalformedPlain)?;
    let login = table
        .get("LOGIN")
        .and_then(|v| match v {
            amqp_codec::domain::FieldValue::LongString(b) => String::from_utf8(b.clone()).ok(),
            _ => None,
        })
        .ok_or(AuthError::MalformedPlain)?;
    let password = table
        .get("PASSWORD")
        .and_then(|v| match v {
            amqp_codec::domain::FieldValue::LongString(b) => String::from_utf8(b.clone()).ok(),
            _ => None,
        })
        .ok_or(AuthError::MalformedPlain)?;
    Ok((login, password))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plain(user: &str, pass: &str) -> Vec<u8> {
        let mut v = vec![0u8];
        v.extend_from_slice(user.as_bytes());
        v.push(0);
        v.extend_from_slice(pass.as_bytes());
        v
    }

    #[test]
    fn parses_valid_plain_response() {
        let resp = plain("guest", "guest");
        let (u, p) = parse_plain_response(&resp).unwrap();
        assert_eq!(u, "guest");
        assert_eq!(p, "guest");
    }

    #[test]
    fn rejects_missing_leading_nul() {
        let resp = b"guest\0guest";
        assert_eq!(parse_plain_response(resp), Err(AuthError::MalformedPlain));
    }

    #[test]
    fn rejects_empty_response() {
        assert_eq!(parse_plain_response(&[]), Err(AuthError::MalformedPlain));
    }

    #[test]
    fn rejects_missing_separator_nul() {
        assert_eq!(
            parse_plain_response(&[0, b'g', b'u']),
            Err(AuthError::MalformedPlain)
        );
    }

    #[test]
    fn allows_empty_password() {
        let resp = plain("guest", "");
        let (u, p) = parse_plain_response(&resp).unwrap();
        assert_eq!(u, "guest");
        assert!(p.is_empty());
    }

    #[test]
    fn authenticate_guest_succeeds() {
        let resp = plain("guest", "guest");
        let store = crate::auth_store::default_store();
        assert_eq!(authenticate("PLAIN", &resp, &store).unwrap(), "guest");
    }

    #[test]
    fn authenticate_wrong_password_refused() {
        let resp = plain("guest", "wrong");
        let store = crate::auth_store::default_store();
        assert_eq!(authenticate("PLAIN", &resp, &store), Err(AuthError::AccessRefused));
    }

    #[test]
    fn authenticate_unknown_user_refused() {
        let resp = plain("nobody", "x");
        let store = crate::auth_store::default_store();
        assert_eq!(authenticate("PLAIN", &resp, &store), Err(AuthError::AccessRefused));
    }

    #[test]
    fn authenticate_rejects_unsupported_mechanism() {
        let resp = plain("guest", "guest");
        let store = crate::auth_store::default_store();
        assert_eq!(
            authenticate("EXTERNAL", &resp, &store),
            Err(AuthError::UnsupportedMechanism("EXTERNAL".into()))
        );
    }
}
