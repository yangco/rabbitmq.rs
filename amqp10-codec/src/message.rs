//! AMQP 1.0 message sections — Header, Properties, ApplicationProperties,
//! Data / AmqpValue / AmqpSequence bodies, Footer, annotations.
//!
//! 对位: deps/amqp10_common + deps/rabbit/src/rabbit_amqp1_0_message.erl.
//! AMQP 1.0 §3.2.1. Parsing is tolerant of section order (RabbitMQ accepts any
//! order); unknown sections are ignored.

use crate::performative::desc;
use crate::types::{decode, encode, Value};

/// `header` section fields (AMQP 1.0 §3.2.12).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AmqpHeader {
    pub durable: bool,
    pub priority: u8,
    pub ttl: Option<u32>,
    pub first_acquirer: bool,
    pub delivery_count: u32,
}

/// `properties` section fields (AMQP 1.0 §3.2.13). All optional.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AmqpProperties {
    pub message_id: Option<Value>,
    pub user_id: Option<Vec<u8>>,
    pub to: Option<String>,
    pub subject: Option<String>,
    pub reply_to: Option<String>,
    pub correlation_id: Option<Value>,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub absolute_expiry_time: Option<i64>,
    pub creation_time: Option<i64>,
    pub group_id: Option<String>,
    pub group_sequence: Option<u32>,
    pub reply_to_group_id: Option<String>,
}

/// The message body — one of the AMQP 1.0 body forms. Multiple `data` sections
/// concatenate; multiple `amqp-sequence` sections extend the list.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum AmqpBody {
    Data(Vec<u8>),
    AmqpValue(Value),
    AmqpSequence(Vec<Value>),
    #[default]
    Empty,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AmqpMessage {
    pub header: Option<AmqpHeader>,
    pub properties: Option<AmqpProperties>,
    pub application_properties: Option<Vec<(String, Value)>>,
    pub body: AmqpBody,
    /// Raw message-annotations map (String→Value), if present.
    pub message_annotations: Option<Vec<(Value, Value)>>,
    /// Raw footer map, if present.
    pub footer: Option<Vec<(Value, Value)>>,
}

impl AmqpMessage {
    pub fn application_property(&self, key: &str) -> Option<&Value> {
        self.application_properties
            .as_ref()?
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }
}

/// Parse a message from the payload bytes of one or more Transfers (the
/// concatenated `more`-fragment payload). Walks described sections tolerantly.
pub fn parse_message(buf: &[u8]) -> AmqpMessage {
    let mut cursor = buf;
    let mut msg = AmqpMessage::default();
    let mut data_acc: Vec<u8> = Vec::new();
    let mut have_data = false;
    let mut seq_acc: Vec<Value> = Vec::new();
    while !cursor.is_empty() {
        let Ok(v) = decode(&mut cursor) else { break };
        let Some((descriptor, value)) = v.as_described() else { break };
        let Some(code) = descriptor.as_ulong() else { continue };
        match code {
            desc::HEADER => msg.header = Some(parse_header(value)),
            desc::PROPERTIES => msg.properties = Some(parse_properties(value)),
            desc::APPLICATION_PROPERTIES => {
                msg.application_properties = parse_app_props(value);
            }
            desc::DATA => {
                if let Value::Binary(b) = value {
                    data_acc.extend_from_slice(b);
                    have_data = true;
                }
            }
            desc::AMQP_VALUE => {
                msg.body = AmqpBody::AmqpValue(value.clone());
            }
            desc::AMQP_SEQUENCE => {
                if let Value::List(items) = value {
                    seq_acc.extend(items.iter().cloned());
                }
            }
            desc::MESSAGE_ANNOTATIONS => {
                if let Value::Map(m) = value {
                    msg.message_annotations = Some(m.clone());
                }
            }
            desc::FOOTER => {
                if let Value::Map(m) = value {
                    msg.footer = Some(m.clone());
                }
            }
            _ => { /* delivery-annotations + unknown: tolerate */ }
        }
    }
    // Resolve body precedence: amqp-value wins (single, set above), then
    // amqp-sequence, then concatenated data.
    if matches!(msg.body, AmqpBody::Empty) {
        if !seq_acc.is_empty() {
            msg.body = AmqpBody::AmqpSequence(seq_acc);
        } else if have_data {
            msg.body = AmqpBody::Data(data_acc);
        }
    }
    msg
}

fn parse_header(v: &Value) -> AmqpHeader {
    let Some(items) = v.as_list() else { return AmqpHeader::default() };
    let mut h = AmqpHeader::default();
    if let Some(Value::Bool(b)) = items.first() { h.durable = *b; }
    if let Some(n) = items.get(1).and_then(|x| x.as_ulong()) { h.priority = n as u8; }
    if let Some(n) = items.get(2).and_then(|x| x.as_ulong()) { h.ttl = Some(n as u32); }
    if let Some(Value::Bool(b)) = items.get(3) { h.first_acquirer = *b; }
    if let Some(n) = items.get(4).and_then(|x| x.as_ulong()) { h.delivery_count = n as u32; }
    h
}

fn parse_properties(v: &Value) -> AmqpProperties {
    let Some(items) = v.as_list() else { return AmqpProperties::default() };
    let mut p = AmqpProperties::default();
    if !matches!(items.first(), Some(Value::Null) | None) { p.message_id = items.first().cloned(); }
    if let Some(Value::Binary(b)) = items.get(1) { p.user_id = Some(b.clone()); }
    p.to = items.get(2).and_then(str_field);
    p.subject = items.get(3).and_then(str_field);
    p.reply_to = items.get(4).and_then(str_field);
    if !matches!(items.get(5), Some(Value::Null) | None) { p.correlation_id = items.get(5).cloned(); }
    p.content_type = items.get(6).and_then(str_field);
    p.content_encoding = items.get(7).and_then(str_field);
    if let Some(Value::Timestamp(t)) = items.get(8) { p.absolute_expiry_time = Some(*t); }
    if let Some(Value::Timestamp(t)) = items.get(9) { p.creation_time = Some(*t); }
    p.group_id = items.get(10).and_then(str_field);
    p.group_sequence = items.get(11).and_then(|x| x.as_ulong()).map(|n| n as u32);
    p.reply_to_group_id = items.get(12).and_then(str_field);
    p
}

fn str_field(v: &Value) -> Option<String> {
    match v {
        Value::Str(s) | Value::Symbol(s) => Some(s.clone()),
        _ => None,
    }
}

fn parse_app_props(v: &Value) -> Option<Vec<(String, Value)>> {
    let entries = v.as_map()?;
    Some(
        entries
            .iter()
            .filter_map(|(k, val)| {
                let key = match k {
                    Value::Str(s) | Value::Symbol(s) => s.clone(),
                    _ => return None,
                };
                Some((key, val.clone()))
            })
            .collect(),
    )
}

/// Encode a message back to bytes (described sections in canonical order).
pub fn encode_message(msg: &AmqpMessage, out: &mut Vec<u8>) {
    if let Some(h) = &msg.header {
        encode(&Value::Described(
            Box::new(Value::Ulong(desc::HEADER)),
            Box::new(Value::List(vec![
                Value::Bool(h.durable),
                Value::Ubyte(h.priority),
                h.ttl.map(Value::Uint).unwrap_or(Value::Null),
                Value::Bool(h.first_acquirer),
                Value::Uint(h.delivery_count),
            ])),
        ), out);
    }
    if let Some(p) = &msg.properties {
        encode(&Value::Described(
            Box::new(Value::Ulong(desc::PROPERTIES)),
            Box::new(Value::List(vec![
                p.message_id.clone().unwrap_or(Value::Null),
                p.user_id.as_ref().map(|b| Value::Binary(b.clone())).unwrap_or(Value::Null),
                p.to.clone().map(Value::Str).unwrap_or(Value::Null),
                p.subject.clone().map(Value::Str).unwrap_or(Value::Null),
                p.reply_to.clone().map(Value::Str).unwrap_or(Value::Null),
                p.correlation_id.clone().unwrap_or(Value::Null),
                p.content_type.clone().map(Value::Symbol).unwrap_or(Value::Null),
                p.content_encoding.clone().map(Value::Symbol).unwrap_or(Value::Null),
                p.absolute_expiry_time.map(Value::Timestamp).unwrap_or(Value::Null),
                p.creation_time.map(Value::Timestamp).unwrap_or(Value::Null),
                p.group_id.clone().map(Value::Str).unwrap_or(Value::Null),
                p.group_sequence.map(Value::Uint).unwrap_or(Value::Null),
                p.reply_to_group_id.clone().map(Value::Str).unwrap_or(Value::Null),
            ])),
        ), out);
    }
    if let Some(ap) = &msg.application_properties {
        let entries: Vec<(Value, Value)> = ap.iter()
            .map(|(k, v)| (Value::Str(k.clone()), v.clone()))
            .collect();
        encode(&Value::Described(
            Box::new(Value::Ulong(desc::APPLICATION_PROPERTIES)),
            Box::new(Value::Map(entries)),
        ), out);
    }
    match &msg.body {
        AmqpBody::Data(b) => encode(&Value::Described(
            Box::new(Value::Ulong(desc::DATA)),
            Box::new(Value::Binary(b.clone())),
        ), out),
        AmqpBody::AmqpValue(v) => encode(&Value::Described(
            Box::new(Value::Ulong(desc::AMQP_VALUE)),
            Box::new(v.clone()),
        ), out),
        AmqpBody::AmqpSequence(items) => encode(&Value::Described(
            Box::new(Value::Ulong(desc::AMQP_SEQUENCE)),
            Box::new(Value::List(items.clone())),
        ), out),
        AmqpBody::Empty => {}
    }
    if let Some(f) = &msg.footer {
        encode(&Value::Described(
            Box::new(Value::Ulong(desc::FOOTER)),
            Box::new(Value::Map(f.clone())),
        ), out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_body_roundtrip() {
        let mut buf = Vec::new();
        let msg = AmqpMessage {
            header: Some(AmqpHeader { durable: true, priority: 5, ttl: Some(1000), ..Default::default() }),
            body: AmqpBody::Data(b"hello".to_vec()),
            ..Default::default()
        };
        encode_message(&msg, &mut buf);
        let parsed = parse_message(&buf);
        assert_eq!(parsed.body, AmqpBody::Data(b"hello".to_vec()));
        let h = parsed.header.as_ref().unwrap();
        assert!(h.durable);
        assert_eq!(h.priority, 5);
        assert_eq!(h.ttl, Some(1000));
    }

    #[test]
    fn properties_and_app_props_roundtrip() {
        let mut buf = Vec::new();
        let msg = AmqpMessage {
            properties: Some(AmqpProperties {
                content_type: Some("text/plain".into()),
                subject: Some("hi".into()),
                correlation_id: Some(Value::Str("c1".into())),
                ..Default::default()
            }),
            application_properties: Some(vec![
                ("foo".into(), Value::Str("bar".into())),
                ("n".into(), Value::Int(42)),
            ]),
            body: AmqpBody::AmqpValue(Value::Str("payload".into())),
            ..Default::default()
        };
        encode_message(&msg, &mut buf);
        let parsed = parse_message(&buf);
        assert_eq!(parsed.body, AmqpBody::AmqpValue(Value::Str("payload".into())));
        assert_eq!(parsed.application_property("foo"), Some(&Value::Str("bar".into())));
        assert_eq!(parsed.application_property("n"), Some(&Value::Int(42)));
        let p = parsed.properties.unwrap();
        assert_eq!(p.content_type.as_deref(), Some("text/plain"));
        assert_eq!(p.subject.as_deref(), Some("hi"));
        assert_eq!(p.correlation_id, Some(Value::Str("c1".into())));
    }

    #[test]
    fn multi_data_concatenates() {
        // Two data sections in one payload.
        let mut buf = Vec::new();
        encode(&Value::Described(
            Box::new(Value::Ulong(desc::DATA)),
            Box::new(Value::Binary(b"abc".to_vec())),
        ), &mut buf);
        encode(&Value::Described(
            Box::new(Value::Ulong(desc::DATA)),
            Box::new(Value::Binary(b"def".to_vec())),
        ), &mut buf);
        let parsed = parse_message(&buf);
        assert_eq!(parsed.body, AmqpBody::Data(b"abcdef".to_vec()));
    }

    #[test]
    fn empty_message() {
        let parsed = parse_message(&[]);
        assert_eq!(parsed.body, AmqpBody::Empty);
        assert!(parsed.header.is_none());
    }

    #[test]
    fn unknown_section_tolerated() {
        let mut buf = Vec::new();
        encode(&Value::Described(
            Box::new(Value::Ulong(0x99)), // unknown
            Box::new(Value::Null),
        ), &mut buf);
        encode(&Value::Described(
            Box::new(Value::Ulong(desc::DATA)),
            Box::new(Value::Binary(b"x".to_vec())),
        ), &mut buf);
        let parsed = parse_message(&buf);
        assert_eq!(parsed.body, AmqpBody::Data(b"x".to_vec()));
    }
}
