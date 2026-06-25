//! P0.7 codec round-trip tests.
//!
//! 对位: deps/rabbit 的 rabbit_binary_generator / rabbit_binary_parser 的
//! round-trip 等价性验证. Covers every AMQP method (via `default_methods`),
//! content-header properties, field tables, frames, and edge values.

use std::collections::BTreeMap;

use amqp_codec::domain::{FieldValue, FieldTable};
use amqp_codec::frame::Frame;
use amqp_codec::generated::{default_methods, AmqpMethod, BasicProperties, BasicPublishArgs, ExchangeDeclareArgs};

const FRAME_MAX: u32 = 131072;

// ---- every AMQP method round-trips through the method codec ----

#[test]
fn all_methods_roundtrip() {
    let methods = default_methods();
    assert_eq!(methods.len(), 66, "expected all 66 AMQP methods");

    for m in methods {
        let mut buf = Vec::new();
        m.encode_args(&mut buf);

        let mut r = &buf[..];
        let decoded = AmqpMethod::decode(m.class_id(), m.method_id(), &mut r)
            .expect("decode failed");
        assert_eq!(decoded, m, "method round-trip mismatch");
        assert!(
            r.is_empty(),
            "trailing {} bytes after decoding {:?}",
            r.len(),
            m
        );
        // content-bearing flag must be stable
        assert_eq!(decoded.has_content(), m.has_content());
    }
}

// ---- every method also round-trips through a full method frame ----

#[test]
fn all_methods_roundtrip_as_frames() {
    for m in default_methods() {
        let f = Frame::Method { channel: 3, method: m };
        let mut buf = Vec::new();
        f.encode(&mut buf);
        let mut r = &buf[..];
        let decoded = Frame::decode(&mut r, FRAME_MAX).expect("frame decode failed");
        assert_eq!(decoded, f);
        assert!(r.is_empty());
    }
}

// ---- bit-packing: a method with bits mid-argument-list (exchange.declare) ----

#[test]
fn bit_packing_exchange_declare() {
    let args = ExchangeDeclareArgs {
        ticket: 0,
        exchange: "amq.topic".into(),
        type_: "topic".into(),
        passive: false,
        durable: true,
        auto_delete: false,
        internal: false,
        nowait: false,
        arguments: FieldTable::default(),
    };
    let mut buf = Vec::new();
    args.encode(&mut buf);
    // Expect: ticket(2) + exchange(1+8) + type(1+6) + 1 bit-octet + table(4+0) = 2+9+7+1+4 = 23
    assert_eq!(buf.len(), 23, "unexpected exchange.declare wire size");

    let mut r = &buf[..];
    let decoded = ExchangeDeclareArgs::decode(&mut r).unwrap();
    assert_eq!(decoded, args);
    assert!(r.is_empty());
}

// ---- bit-packing: basic.publish with two trailing bits ----

#[test]
fn bit_packing_basic_publish() {
    let args = BasicPublishArgs {
        ticket: 0,
        exchange: "".into(),
        routing_key: "rk".into(),
        mandatory: true,
        immediate: false,
    };
    let mut buf = Vec::new();
    args.encode(&mut buf);
    let mut r = &buf[..];
    let decoded = BasicPublishArgs::decode(&mut r).unwrap();
    assert_eq!(decoded, args);
    assert_eq!(decoded.mandatory, true);
    assert_eq!(decoded.immediate, false);
}

// ---- content header properties: empty, full, and subsets round-trip ----

#[test]
fn properties_empty_roundtrip() {
    let p = BasicProperties::default();
    let mut buf = Vec::new();
    p.encode(&mut buf);
    // flags word only: 2 bytes
    assert_eq!(buf.len(), 2);
    let mut r = &buf[..];
    assert_eq!(BasicProperties::decode(&mut r).unwrap(), p);
}

#[test]
fn properties_full_roundtrip() {
    let mut headers = FieldTable::default();
    headers.push("x-foo", FieldValue::SignedInt(42));
    headers.push("x-name", FieldValue::Bool(true));
    let p = BasicProperties {
        content_type: Some("application/json".into()),
        content_encoding: Some("utf-8".into()),
        headers: Some(headers),
        delivery_mode: Some(2),
        priority: Some(5),
        correlation_id: Some("cid-1".into()),
        reply_to: Some("amq.queue".into()),
        expiration: Some("60000".into()),
        message_id: Some("mid-1".into()),
        timestamp: Some(1_700_000_000),
        type_: Some("text".into()),
        user_id: Some("guest".into()),
        app_id: Some("app".into()),
        cluster_id: Some("cluster".into()),
    };
    let mut buf = Vec::new();
    p.encode(&mut buf);
    let mut r = &buf[..];
    assert_eq!(BasicProperties::decode(&mut r).unwrap(), p);
    assert!(r.is_empty());
}

#[test]
fn properties_only_delivery_mode_roundtrip() {
    let p = BasicProperties {
        delivery_mode: Some(1),
        ..Default::default()
    };
    let mut buf = Vec::new();
    p.encode(&mut buf);
    let mut r = &buf[..];
    assert_eq!(BasicProperties::decode(&mut r).unwrap(), p);
}

// ---- content header + body round-trip through a header frame + body frame ----

#[test]
fn header_and_body_frames_roundtrip() {
    let props = BasicProperties {
        content_type: Some("text/plain".into()),
        delivery_mode: Some(2),
        ..Default::default()
    };
    let body = bytes::Bytes::from_static(b"hello world");

    let header = Frame::Header {
        channel: 1,
        body_size: body.len() as u64,
        properties: props.clone(),
    };
    let body_frame = Frame::Body {
        channel: 1,
        data: body.clone(),
    };

    for f in [header, body_frame] {
        let mut buf = Vec::new();
        f.encode(&mut buf);
        let mut r = &buf[..];
        let decoded = Frame::decode(&mut r, FRAME_MAX).unwrap();
        assert_eq!(decoded, f);
        assert!(r.is_empty());
    }
}

#[test]
fn heartbeat_frame_roundtrip() {
    let f = Frame::Heartbeat;
    let mut buf = Vec::new();
    f.encode(&mut buf);
    assert_eq!(buf, vec![8, 0, 0, 0, 0, 0, 0, 0xCE]);
    let mut r = &buf[..];
    assert_eq!(Frame::decode(&mut r, FRAME_MAX).unwrap(), f);
}

// ---- field tables: nested, arrays, and every value type ----

#[test]
fn field_table_all_value_types_roundtrip() {
    let mut inner = FieldTable::default();
    inner.push("nested", FieldValue::Void);

    let mut t = FieldTable::default();
    t.push("bool", FieldValue::Bool(true));
    t.push("sbyte", FieldValue::SignedByte(-5));
    t.push("ubyte", FieldValue::UnsignedByte(250));
    t.push("sshort", FieldValue::SignedShort(-320));
    t.push("ushort", FieldValue::UnsignedShort(65000));
    t.push("sint", FieldValue::SignedInt(-2_000_000));
    t.push("uint", FieldValue::UnsignedInt(4_000_000));
    t.push("slong", FieldValue::SignedLong(-9_000_000_000));
    t.push("ulong", FieldValue::UnsignedLong(18_000_000_000));
    t.push("f", FieldValue::Float(1.5));
    t.push("d", FieldValue::Double(3.14159));
    t.push("s", FieldValue::LongString(b"bytes here".to_vec()));
    t.push("arr", FieldValue::Array(vec![FieldValue::Bool(false), FieldValue::UnsignedShort(7)]));
    t.push("ts", FieldValue::Timestamp(1_700_000_000));
    t.push("tbl", FieldValue::Table(inner));
    t.push("void", FieldValue::Void);

    let mut buf = Vec::new();
    amqp_codec::domain::write_table(&mut buf, &t);
    let mut r = &buf[..];
    let decoded = amqp_codec::domain::read_table(&mut r).unwrap();
    assert_eq!(decoded, t);
    assert!(r.is_empty());
}

// ---- edge values ----

#[test]
fn shortstr_max_length_roundtrips() {
    // 255-byte short string is the maximum allowed.
    let s = "a".repeat(255);
    let mut buf = Vec::new();
    amqp_codec::domain::write_shortstr(&mut buf, &s);
    assert_eq!(buf.len(), 256);
    let mut r = &buf[..];
    assert_eq!(amqp_codec::domain::read_shortstr(&mut r).unwrap(), s);
}

#[test]
fn empty_strings_and_tables_roundtrip() {
    let args = BasicPublishArgs {
        ticket: 0,
        exchange: String::new(),
        routing_key: String::new(),
        mandatory: false,
        immediate: false,
    };
    let mut buf = Vec::new();
    args.encode(&mut buf);
    let mut r = &buf[..];
    assert_eq!(BasicPublishArgs::decode(&mut r).unwrap(), args);
}

#[test]
fn max_u64_delivery_tag_roundtrips() {
    // basic.deliver has a delivery-tag (longlong = u64). Exercise the top.
    use amqp_codec::generated::BasicDeliverArgs;
    let args = BasicDeliverArgs {
        consumer_tag: "ctag".into(),
        delivery_tag: u64::MAX,
        redelivered: true,
        exchange: "ex".into(),
        routing_key: "rk".into(),
    };
    let mut buf = Vec::new();
    args.encode(&mut buf);
    let mut r = &buf[..];
    assert_eq!(BasicDeliverArgs::decode(&mut r).unwrap(), args);
}

// ---- error paths ----

#[test]
fn eof_on_truncated_method() {
    // exchange.declare needs at least ticket(2); give 1 byte.
    let data = [0u8];
    let mut r = &data[..];
    assert!(matches!(
        ExchangeDeclareArgs::decode(&mut r),
        Err(amqp_codec::error::DecodeError::UnexpectedEof)
    ));
}

#[test]
fn unknown_method_errors() {
    let buf = Vec::new();
    let mut r = &buf[..];
    let err = AmqpMethod::decode(99, 99, &mut r).unwrap_err();
    assert!(matches!(
        err,
        amqp_codec::error::DecodeError::UnknownMethod { class: 99, method: 99 }
    ));
}

#[test]
fn invalid_frame_end_errors() {
    // Build a heartbeat but corrupt the end marker.
    let mut buf = Vec::new();
    Frame::Heartbeat.encode(&mut buf);
    let last = buf.len() - 1;
    buf[last] = 0x00; // bad end marker
    let mut r = &buf[..];
    assert!(matches!(
        Frame::decode(&mut r, FRAME_MAX),
        Err(amqp_codec::error::DecodeError::InvalidFrameEnd { expected: 0xCE, got: 0x00 })
    ));
}

// ---- sanity: method count and id uniqueness ----

#[test]
fn method_ids_are_unique() {
    let mut seen: BTreeMap<(u16, u16), ()> = BTreeMap::new();
    for m in default_methods() {
        let key = (m.class_id(), m.method_id());
        assert!(seen.insert(key, ()).is_none(), "duplicate method id {key:?}");
    }
}

#[test]
fn exactly_four_content_methods() {
    let content: Vec<_> = default_methods().into_iter().filter(|m| m.has_content()).collect();
    // basic.publish, basic.return, basic.deliver, basic.get-ok
    assert_eq!(content.len(), 4);
}
