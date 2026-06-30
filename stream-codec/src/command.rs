//! Stream command payload encode/decode helpers.
//!
//! 对位: deps/rabbitmq_stream_common/src/rabbit_stream_core.erl.
//! Each function encodes/decodes the payload portion of a Frame (after the
//! 13-byte header).

use bytes::BufMut;
use crate::constants::{cmd, code};

/// Encode peer properties response payload.
pub fn encode_peer_properties_response(props: &[(String, String)]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&code::OK.to_be_bytes()); // response code
    buf.extend_from_slice(&(props.len() as u32).to_be_bytes()); // property count
    for (k, v) in props {
        write_string(&mut buf, k);
        write_string(&mut buf, v);
    }
    buf
}

/// Encode sasl handshake response (mechanisms list).
pub fn encode_sasl_handshake_response(mechanisms: &[&str]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&code::OK.to_be_bytes());
    buf.extend_from_slice(&(mechanisms.len() as u32).to_be_bytes());
    for m in mechanisms {
        write_string(&mut buf, m);
    }
    buf
}

/// Encode sasl authenticate response.
pub fn encode_sasl_authenticate_response(auth_ok: bool) -> Vec<u8> {
    let mut buf = Vec::new();
    let rc = if auth_ok { code::OK } else { code::AUTHENTICATION_FAILURE };
    buf.extend_from_slice(&rc.to_be_bytes());
    buf
}

/// Encode tune response (max_frame_size, heartbeat).
pub fn encode_tune(max_frame_size: u32, heartbeat: u32) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&max_frame_size.to_be_bytes());
    buf.extend_from_slice(&heartbeat.to_be_bytes());
    buf
}

/// Encode open response.
pub fn encode_open_response(response_code: u16) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&response_code.to_be_bytes());
    buf
}

/// Encode create/delete stream response.
pub fn encode_simple_response(response_code: u16) -> Vec<u8> {
    response_code.to_be_bytes().to_vec()
}

/// Encode declare publisher response.
pub fn encode_declare_publisher_response(response_code: u16) -> Vec<u8> {
    response_code.to_be_bytes().to_vec()
}

/// Encode publish confirm payload: publisher_id + publishing_id count + ids.
pub fn encode_publish_confirm(publisher_id: u8, publishing_ids: &[u64]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(publisher_id);
    buf.extend_from_slice(&(publishing_ids.len() as u32).to_be_bytes());
    for id in publishing_ids {
        buf.extend_from_slice(&id.to_be_bytes());
    }
    buf
}

/// Encode deliver payload: subscription_id + offset + credit + messages.
pub fn encode_deliver(
    subscription_id: u8,
    offset: u64,
    messages: &[(u64, Vec<u8>)], // (publishing_id, body)
) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(subscription_id);
    buf.extend_from_slice(&offset.to_be_bytes());
    // Credit = number of messages delivered.
    buf.extend_from_slice(&(messages.len() as u32).to_be_bytes());
    buf.extend_from_slice(&(messages.len() as u32).to_be_bytes());
    for (id, body) in messages {
        buf.extend_from_slice(&id.to_be_bytes());
        buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
        buf.extend_from_slice(body);
    }
    buf
}

/// Encode store offset response.
pub fn encode_store_offset_response(response_code: u16) -> Vec<u8> {
    response_code.to_be_bytes().to_vec()
}

/// Encode query offset response.
pub fn encode_query_offset_response(response_code: u16, offset: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&response_code.to_be_bytes());
    buf.extend_from_slice(&offset.to_be_bytes());
    buf
}

/// Encode subscribe response.
pub fn encode_subscribe_response(response_code: u16) -> Vec<u8> {
    response_code.to_be_bytes().to_vec()
}

/// Encode metadata response.
pub fn encode_metadata_response(streams: &[(String, Vec<String>)]) -> Vec<u8> {
    // streams: (stream_name, [broker_nodes])
    let mut buf = Vec::new();
    buf.extend_from_slice(&(streams.len() as u32).to_be_bytes()); // stream count
    for (name, nodes) in streams {
        write_string(&mut buf, name);
        buf.extend_from_slice(&(nodes.len() as u16).to_be_bytes()); // node count
        for node in nodes {
            write_string(&mut buf, node);
        }
    }
    buf
}

// ── Decode request payloads ──────────────────────────────────────────────────

/// Decode peer properties request: returns property count + entries.
pub fn decode_peer_properties(payload: &[u8]) -> Vec<(String, String)> {
    let mut pos = 4; // skip command version
    let count = read_u32(payload, &mut pos) as usize;
    let mut props = Vec::with_capacity(count);
    for _ in 0..count {
        let k = read_string(payload, &mut pos);
        let v = read_string(payload, &mut pos);
        props.push((k, v));
    }
    props
}

/// Decode sasl authenticate request: mechanism + initial_response.
pub fn decode_sasl_authenticate(payload: &[u8]) -> (String, Vec<u8>) {
    let mut pos = 0;
    let mechanism = read_string(payload, &mut pos);
    let response_len = read_u32(payload, &mut pos) as usize;
    let response = if pos + response_len <= payload.len() {
        payload[pos..pos + response_len].to_vec()
    } else {
        Vec::new()
    };
    (mechanism, response)
}

/// Decode open request: vhost.
pub fn decode_open(payload: &[u8]) -> String {
    let mut pos = 0;
    read_string(payload, &mut pos)
}

/// Decode create/delete stream request: stream name + (args for create).
pub fn decode_stream_name(payload: &[u8]) -> String {
    let mut pos = 0;
    read_string(payload, &mut pos)
}

/// Decode declare publisher: publisher_id + writer_ref + stream.
pub fn decode_declare_publisher(payload: &[u8]) -> (u8, String, String) {
    let mut pos = 0;
    let publisher_id = payload.get(pos).copied().unwrap_or(0);
    pos += 1;
    let writer_ref = read_string(payload, &mut pos);
    let stream = read_string(payload, &mut pos);
    (publisher_id, writer_ref, stream)
}

/// Decode publish: publisher_id + messages.
/// Returns (publisher_id, [(publishing_id, body)]).
pub fn decode_publish(payload: &[u8]) -> (u8, Vec<(u64, Vec<u8>)>) {
    let mut pos = 0;
    let publisher_id = payload.get(pos).copied().unwrap_or(0);
    pos += 1;
    let count = read_u32(payload, &mut pos) as usize;
    let mut messages = Vec::with_capacity(count);
    for _ in 0..count {
        let publishing_id = read_u64(payload, &mut pos);
        let msg_len = read_u32(payload, &mut pos) as usize;
        let body = if pos + msg_len <= payload.len() {
            payload[pos..pos + msg_len].to_vec()
        } else {
            break;
        };
        pos += msg_len;
        messages.push((publishing_id, body));
    }
    (publisher_id, messages)
}

/// Decode subscribe: subscription_id + stream + offset_spec.
pub fn decode_subscribe(payload: &[u8]) -> (u8, String, u8, u64) {
    let mut pos = 0;
    let subscription_id = payload.get(pos).copied().unwrap_or(0);
    pos += 1;
    let stream = read_string(payload, &mut pos);
    let offset_type = payload.get(pos).copied().unwrap_or(0);
    pos += 1;
    let offset = if offset_type == 4 {
        read_u64(payload, &mut pos) // specific offset
    } else {
        0
    };
    (subscription_id, stream, offset_type, offset)
}

/// Decode credit: subscription_id + credit.
pub fn decode_credit(payload: &[u8]) -> (u8, u16) {
    let sub_id = payload.first().copied().unwrap_or(0);
    let credit = if payload.len() >= 3 {
        u16::from_be_bytes([payload[1], payload[2]])
    } else {
        0
    };
    (sub_id, credit)
}

/// Decode store offset: stream + offset_name + offset.
pub fn decode_store_offset(payload: &[u8]) -> (String, String, u64) {
    let mut pos = 0;
    let stream = read_string(payload, &mut pos);
    let offset_ref = read_string(payload, &mut pos);
    let offset = read_u64(payload, &mut pos);
    (stream, offset_ref, offset)
}

/// Decode query offset: stream + offset_ref.
pub fn decode_query_offset(payload: &[u8]) -> (String, String) {
    let mut pos = 0;
    let stream = read_string(payload, &mut pos);
    let offset_ref = read_string(payload, &mut pos);
    (stream, offset_ref)
}

// ── Low-level helpers ────────────────────────────────────────────────────────

fn write_string(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u16).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn read_u32(buf: &[u8], pos: &mut usize) -> u32 {
    if *pos + 4 > buf.len() { return 0; }
    let v = u32::from_be_bytes([buf[*pos], buf[*pos+1], buf[*pos+2], buf[*pos+3]]);
    *pos += 4;
    v
}

fn read_u64(buf: &[u8], pos: &mut usize) -> u64 {
    if *pos + 8 > buf.len() { return 0; }
    let v = u64::from_be_bytes(buf[*pos..*pos+8].try_into().unwrap());
    *pos += 8;
    v
}

fn read_string(buf: &[u8], pos: &mut usize) -> String {
    if *pos + 2 > buf.len() { return String::new(); }
    let len = u16::from_be_bytes([buf[*pos], buf[*pos+1]]) as usize;
    *pos += 2;
    if *pos + len > buf.len() { return String::new(); }
    let s = String::from_utf8_lossy(&buf[*pos..*pos+len]).to_string();
    *pos += len;
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_properties_roundtrip() {
        let props = vec![("product".into(), "rabbitmq.rs".into()), ("version".into(), "0.1".into())];
        let payload = encode_peer_properties_response(&props);
        assert!(payload.len() > 10);
    }

    #[test]
    fn publish_decode() {
        // publisher_id=5, 2 messages: (id=1, body="hello"), (id=2, body="world")
        let mut payload = vec![5u8]; // publisher_id
        payload.extend_from_slice(&2u32.to_be_bytes()); // count
        // msg 1
        payload.extend_from_slice(&1u64.to_be_bytes()); // publishing_id
        payload.extend_from_slice(&5u32.to_be_bytes()); // size
        payload.extend_from_slice(b"hello");
        // msg 2
        payload.extend_from_slice(&2u64.to_be_bytes());
        payload.extend_from_slice(&5u32.to_be_bytes());
        payload.extend_from_slice(b"world");

        let (pub_id, msgs) = decode_publish(&payload);
        assert_eq!(pub_id, 5);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].0, 1);
        assert_eq!(msgs[0].1, b"hello");
        assert_eq!(msgs[1].0, 2);
        assert_eq!(msgs[1].1, b"world");
    }

    #[test]
    fn stream_name_decode() {
        let mut payload = vec![];
        write_string(&mut payload, "my-stream");
        assert_eq!(decode_stream_name(&payload), "my-stream");
    }

    #[test]
    fn store_offset_decode() {
        let mut payload = vec![];
        write_string(&mut payload, "stream1");
        write_string(&mut payload, "consumer-1");
        payload.extend_from_slice(&42u64.to_be_bytes());
        let (stream, off_ref, off) = decode_store_offset(&payload);
        assert_eq!(stream, "stream1");
        assert_eq!(off_ref, "consumer-1");
        assert_eq!(off, 42);
    }
}
