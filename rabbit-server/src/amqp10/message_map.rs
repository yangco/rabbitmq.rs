//! Bidirectional mapping between AMQP 1.0 [`AmqpMessage`] sections and the
//! AMQP 0-9-1 [`amqp_codec::ContentMessage`] the quorum queue stores.
//!
//! 对位: deps/rabbit/src/rabbit_amqp1_0_message.erl `to_091`/`from_091`.
//! AMQP 1.0 Header/Properties/ApplicationProperties map onto BasicProperties;
//! the body maps Data/AmqpValue bytes. ApplicationProperties ↔ `headers`
//! (FieldTable) via [`amqp_value_to_field_value`].

use amqp10_codec::message::{AmqpBody, AmqpHeader, AmqpMessage, AmqpProperties};
use amqp10_codec::types::Value as V;
use amqp_codec::domain::{FieldValue, FieldTable};
use amqp_codec::ContentMessage;

// ── Value ↔ FieldValue ───────────────────────────────────────────────────────

pub fn amqp_value_to_field_value(v: &V) -> Option<FieldValue> {
    Some(match v {
        V::Bool(b) => FieldValue::Bool(*b),
        V::Ubyte(n) => FieldValue::UnsignedByte(*n),
        V::Ushort(n) => FieldValue::UnsignedShort(*n),
        V::Uint(n) => FieldValue::UnsignedInt(*n),
        V::Ulong(n) => FieldValue::UnsignedLong(*n),
        V::Byte(n) => FieldValue::SignedByte(*n),
        V::Short(n) => FieldValue::SignedShort(*n),
        V::Int(n) => FieldValue::SignedInt(*n),
        V::Long(n) => FieldValue::SignedLong(*n),
        V::Float(f) => FieldValue::Float(*f),
        V::Double(f) => FieldValue::Double(*f),
        V::Binary(b) => FieldValue::LongString(b.clone()),
        V::Str(s) | V::Symbol(s) => FieldValue::LongString(s.as_bytes().to_vec()),
        V::Timestamp(t) => FieldValue::Timestamp(*t as u64),
        V::Null => FieldValue::Void,
        _ => return None, // described/list/map not representable as a 0-9-1 field
    })
}

pub fn field_value_to_amqp_value(f: &FieldValue) -> V {
    match f {
        FieldValue::Bool(b) => V::Bool(*b),
        FieldValue::SignedByte(n) => V::Byte(*n),
        FieldValue::UnsignedByte(n) => V::Ubyte(*n),
        FieldValue::SignedShort(n) => V::Short(*n),
        FieldValue::UnsignedShort(n) => V::Ushort(*n),
        FieldValue::SignedInt(n) => V::Int(*n),
        FieldValue::UnsignedInt(n) => V::Uint(*n),
        FieldValue::SignedLong(n) => V::Long(*n),
        FieldValue::UnsignedLong(n) => V::Ulong(*n),
        FieldValue::Float(f) => V::Float(*f),
        FieldValue::Double(f) => V::Double(*f),
        FieldValue::LongString(b) => V::Str(String::from_utf8_lossy(b).to_string()),
        FieldValue::Timestamp(t) => V::Timestamp(*t as i64),
        FieldValue::Void => V::Null,
        FieldValue::Array(items) => {
            // 0-9-1 array → AMQP 1.0 list (no native array encoding).
            V::List(items.iter().map(field_value_to_amqp_value).collect())
        }
        FieldValue::Table(t) => {
            V::Map(t.entries.iter().map(|(k, v)| (V::Str(k.clone()), field_value_to_amqp_value(v))).collect())
        }
    }
}

fn value_to_string(v: &V) -> Option<String> {
    match v {
        V::Str(s) | V::Symbol(s) => Some(s.clone()),
        V::Ulong(n) => Some(n.to_string()),
        V::Uint(n) => Some(n.to_string()),
        V::Long(n) => Some(n.to_string()),
        V::Int(n) => Some(n.to_string()),
        _ => None,
    }
}

// ── AMQP 1.0 → 0-9-1 (publish path) ──────────────────────────────────────────

/// Convert a parsed AMQP 1.0 message into a 0-9-1 `ContentMessage` for the
/// queue. Body bytes come from Data / AmqpValue; properties map across.
pub fn amqp_to_content(msg: AmqpMessage) -> ContentMessage {
    let mut props = amqp_codec::generated::BasicProperties::default();
    let mut body = Vec::new();

    if let Some(h) = &msg.header {
        if h.durable {
            props.delivery_mode = Some(2);
        }
        props.priority = Some(h.priority);
        if let Some(ttl) = h.ttl {
            props.expiration = Some(ttl.to_string());
        }
    }
    if let Some(p) = &msg.properties {
        props.content_type = p.content_type.clone();
        props.content_encoding = p.content_encoding.clone();
        props.correlation_id = p.correlation_id.as_ref().and_then(value_to_string);
        props.reply_to = p.reply_to.clone();
        props.message_id = p.message_id.as_ref().and_then(value_to_string);
        if let Some(ct) = p.creation_time {
            props.timestamp = Some(ct as u64);
        }
        props.user_id = p.user_id.as_ref().map(|b| String::from_utf8_lossy(b).to_string());
    }
    if let Some(ap) = &msg.application_properties {
        let mut tbl = FieldTable::new();
        for (k, v) in ap {
            if let Some(fv) = amqp_value_to_field_value(v) {
                tbl.push(k, fv);
            }
        }
        if !tbl.entries.is_empty() {
            props.headers = Some(tbl);
        }
    }
    match msg.body {
        AmqpBody::Data(b) => body = b,
        AmqpBody::AmqpValue(v) => {
            if let V::Str(s) = v { body = s.into_bytes(); }
            else if let V::Binary(b) = v { body = b; }
            else { body = format!("{v:?}").into_bytes(); }
        }
        AmqpBody::AmqpSequence(_) | AmqpBody::Empty => {}
    }
    ContentMessage { properties: props, body: bytes::Bytes::from(body) }
}

// ── 0-9-1 → AMQP 1.0 (deliver path) ─────────────────────────────────────────

/// Convert a 0-9-1 `ContentMessage` (from the queue) into an AMQP 1.0 message
/// for outbound Transfer. Emits Header + Properties + ApplicationProperties
/// (from `headers`) + Data body.
pub fn content_to_amqp(cm: &ContentMessage) -> AmqpMessage {
    let p = &cm.properties;
    let header = AmqpHeader {
        durable: p.delivery_mode == Some(2),
        priority: p.priority.unwrap_or(0),
        ttl: p.expiration.as_ref().and_then(|s| s.parse().ok()),
        first_acquirer: false,
        delivery_count: 0,
    };
    let props = AmqpProperties {
        content_type: p.content_type.clone(),
        content_encoding: p.content_encoding.clone(),
        correlation_id: p.correlation_id.clone().map(V::Str),
        reply_to: p.reply_to.clone(),
        message_id: p.message_id.clone().map(V::Str),
        subject: None,
        creation_time: p.timestamp.map(|t| t as i64),
        user_id: p.user_id.as_ref().map(|s| s.as_bytes().to_vec()),
        ..Default::default()
    };
    let application_properties = p.headers.as_ref().map(|tbl| {
        tbl.entries.iter()
            .map(|(k, v)| (k.clone(), field_value_to_amqp_value(v)))
            .collect::<Vec<_>>()
    });
    AmqpMessage {
        header: Some(header),
        properties: Some(props),
        application_properties,
        body: AmqpBody::Data(cm.body.to_vec()),
        message_annotations: None,
        footer: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amqp10_codec::message::{AmqpBody, AmqpMessage};

    #[test]
    fn content_type_priority_corr_roundtrip() {
        let msg = AmqpMessage {
            header: Some(AmqpHeader { durable: true, priority: 7, ttl: Some(500), ..Default::default() }),
            properties: Some(AmqpProperties {
                content_type: Some("application/json".into()),
                correlation_id: Some(V::Str("corr-1".into())),
                reply_to: Some("q2".into()),
                ..Default::default()
            }),
            application_properties: Some(vec![
                ("k".into(), V::Str("v".into())),
                ("n".into(), V::Int(9)),
            ]),
            body: AmqpBody::Data(b"payload".to_vec()),
            ..Default::default()
        };
        let cm = amqp_to_content(msg);
        assert_eq!(cm.properties.delivery_mode, Some(2));
        assert_eq!(cm.properties.priority, Some(7));
        assert_eq!(cm.properties.expiration.as_deref(), Some("500"));
        assert_eq!(cm.properties.content_type.as_deref(), Some("application/json"));
        assert_eq!(cm.properties.correlation_id.as_deref(), Some("corr-1"));
        assert_eq!(cm.properties.reply_to.as_deref(), Some("q2"));
        let h = cm.properties.headers.as_ref().unwrap();
        assert_eq!(h.get("k"), Some(&FieldValue::LongString(b"v".to_vec())));
        assert_eq!(h.get("n"), Some(&FieldValue::SignedInt(9)));
        assert_eq!(&cm.body[..], b"payload");
    }

    #[test]
    fn deliver_path_emits_sections() {
        // Build a ContentMessage, convert back to AMQP, re-parse, assert fields.
        let cm = amqp_to_content(AmqpMessage {
            header: Some(AmqpHeader { durable: true, priority: 3, ttl: None, ..Default::default() }),
            properties: Some(AmqpProperties {
                content_type: Some("text/plain".into()),
                correlation_id: Some(V::Str("c".into())),
                ..Default::default()
            }),
            application_properties: Some(vec![("flag".into(), V::Bool(true))]),
            body: AmqpBody::Data(b"hi".to_vec()),
            ..Default::default()
        });
        let back = content_to_amqp(&cm);
        let mut buf = Vec::new();
        amqp10_codec::message::encode_message(&back, &mut buf);
        let parsed = amqp10_codec::message::parse_message(&buf);
        assert_eq!(parsed.body, AmqpBody::Data(b"hi".to_vec()));
        assert_eq!(parsed.application_property("flag"), Some(&V::Bool(true)));
        assert_eq!(parsed.header.unwrap().priority, 3);
        assert_eq!(parsed.properties.unwrap().content_type.as_deref(), Some("text/plain"));
    }
}
