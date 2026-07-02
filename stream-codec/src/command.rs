//! Stream command payload encode/decode helpers.
//!
//! 对位: deps/rabbitmq_stream_common/src/rabbit_stream_core.erl.
//!
//! Each command's payload (after the 8-byte frame envelope) is encoded per the
//! RabbitMQ Stream schema. For requests/responses that carry one, the FIRST
//! payload field is `correlation_id: u32 BE`. Response payloads then carry
//! `response_code: u16 BE` as the next field.
//!
//! Type encoding (matches rstream `encoding.py`):
//!   - u16/u32/u64: big-endian
//!   - string: [len:u16 BE][utf-8 bytes]
//!   - bytes:  [len:u32 BE][bytes]
//!   - list<T>: [count:u32 BE][items...]
//!   - Property: [key:string][value:string]

use crate::constants::code;

/// Extract the leading correlation_id (u32) from a payload that carries one.
/// Returns the correlation_id and the remaining payload bytes.
pub fn read_correlation_id(payload: &[u8]) -> Option<(u32, &[u8])> {
    if payload.len() < 4 {
        return None;
    }
    let corr = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    Some((corr, &payload[4..]))
}

// ── Response payload encoders (correlation_id first) ──────────────────────────

/// PeerPropertiesResponse: corr, response_code, properties.
pub fn encode_peer_properties_response(corr_id: u32, props: &[(String, String)]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());
    buf.extend_from_slice(&code::OK.to_be_bytes());
    write_property_list(&mut buf, props);
    buf
}

/// SaslHandshakeResponse: corr, response_code, mechanisms (list[string]).
pub fn encode_sasl_handshake_response(corr_id: u32, mechanisms: &[&str]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());
    buf.extend_from_slice(&code::OK.to_be_bytes());
    buf.extend_from_slice(&(mechanisms.len() as u32).to_be_bytes());
    for m in mechanisms {
        write_string(&mut buf, m);
    }
    buf
}

/// SaslAuthenticateResponse: corr, response_code.
pub fn encode_sasl_authenticate_response(corr_id: u32, auth_ok: bool) -> Vec<u8> {
    let rc = if auth_ok { code::OK } else { code::AUTHENTICATION_FAILURE };
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());
    buf.extend_from_slice(&rc.to_be_bytes());
    buf
}

/// OpenResponse: corr, response_code, properties (empty list).
pub fn encode_open_response(corr_id: u32) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());
    buf.extend_from_slice(&code::OK.to_be_bytes());
    write_property_list(&mut buf, &[]); // no connection properties
    buf
}

/// Generic corr + response_code payload (Create/Delete/DeclarePublisher/
/// DeletePublisher/Subscribe/Unsubscribe).
pub fn encode_simple_response(corr_id: u32, response_code: u16) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());
    buf.extend_from_slice(&response_code.to_be_bytes());
    buf
}

/// QueryOffsetResponse: corr, response_code, offset.
pub fn encode_query_offset_response(corr_id: u32, offset: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());
    buf.extend_from_slice(&code::OK.to_be_bytes());
    buf.extend_from_slice(&offset.to_be_bytes());
    buf
}

/// CloseResponse: corr, response_code.
pub fn encode_close_response(corr_id: u32) -> Vec<u8> {
    encode_simple_response(corr_id, code::OK)
}

/// QueryPublisherSequenceResponse: corr, response_code, sequence:u64.
pub fn encode_query_publisher_sequence_response(corr_id: u32, sequence: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());
    buf.extend_from_slice(&code::OK.to_be_bytes());
    buf.extend_from_slice(&sequence.to_be_bytes());
    buf
}

/// MetadataResponse: corr, brokers (list[Broker]), stream metadata (list[StreamMetadata]).
///
/// `Broker`   = [reference:u16][host:string][port:u32]
/// `StreamMetadata` = [name:string][response_code:u16][leader_ref:u16][replica_refs:list[u16]]
///
/// Single-node shape: one broker at `reference=0`; each stream leads on broker 0
/// with no replicas.
pub fn encode_metadata_response(
    corr_id: u32,
    broker_host: &str,
    broker_port: u32,
    streams: &[String],
) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&corr_id.to_be_bytes());

    // brokers: list of one.
    buf.extend_from_slice(&1u32.to_be_bytes()); // count
    buf.extend_from_slice(&0u16.to_be_bytes()); // broker reference = 0
    write_string(&mut buf, broker_host);
    buf.extend_from_slice(&broker_port.to_be_bytes());

    // per-stream metadata.
    buf.extend_from_slice(&(streams.len() as u32).to_be_bytes());
    for name in streams {
        write_string(&mut buf, name);
        buf.extend_from_slice(&code::OK.to_be_bytes()); // response_code
        buf.extend_from_slice(&0u16.to_be_bytes()); // leader_ref = broker 0
        buf.extend_from_slice(&0u32.to_be_bytes()); // replicas_refs count = 0
    }
    buf
}

/// Decode Metadata request (post-corr): [count:u32][stream names].
pub fn decode_metadata_streams(payload: &[u8]) -> Vec<String> {
    let mut pos = 0;
    let count = read_u32(payload, &mut pos) as usize;
    let mut streams = Vec::with_capacity(count);
    for _ in 0..count {
        streams.push(read_string(payload, &mut pos));
    }
    streams
}

// ── Async / server-initiated payloads (no correlation_id) ─────────────────────

/// Tune: [frame_max:i32][heartbeat:i32]. Server→client, no correlation_id.
pub fn encode_tune(frame_max: i32, heartbeat: i32) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&frame_max.to_be_bytes());
    buf.extend_from_slice(&heartbeat.to_be_bytes());
    buf
}

/// PublishConfirm: [publisher_id:u8][count:u32][publishing_id:u64 ...].
pub fn encode_publish_confirm(publisher_id: u8, publishing_ids: &[u64]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(publisher_id);
    buf.extend_from_slice(&(publishing_ids.len() as u32).to_be_bytes());
    for id in publishing_ids {
        buf.extend_from_slice(&id.to_be_bytes());
    }
    buf
}

/// Encode a Deliver chunk (server→client). `chunk_first_offset` is the stream
/// offset of the first message in the chunk. Each entry in the data section is
/// `[body_len:u32 BE][body]` (the high byte of body_len doubles as entry_type=0
/// for bodies < 16 MiB). The chunk carries a CRC-32 (IEEE) over `data`.
pub fn encode_deliver(
    subscription_id: u8,
    chunk_first_offset: u64,
    messages: &[Vec<u8>],
) -> Vec<u8> {
    // Build the entry data section: [body_len:u32][body] per message.
    let mut data = Vec::new();
    for body in messages {
        debug_assert!(body.len() < 0x01_00_00_00, "body too large for single entry");
        data.extend_from_slice(&(body.len() as u32).to_be_bytes());
        data.extend_from_slice(body);
    }
    let data_length = data.len() as u32;
    let chunk_crc = crc32fast::hash(&data);
    let num_entries = messages.len() as u16;
    let num_records = messages.len() as u32;

    let mut buf = Vec::new();
    buf.push(subscription_id);
    buf.push(0); // magic_version
    buf.push(0); // chunk_type = 0 (default)
    buf.extend_from_slice(&num_entries.to_be_bytes());
    buf.extend_from_slice(&num_records.to_be_bytes());
    buf.extend_from_slice(&0i64.to_be_bytes()); // timestamp
    buf.extend_from_slice(&0u64.to_be_bytes()); // epoch
    buf.extend_from_slice(&chunk_first_offset.to_be_bytes());
    buf.extend_from_slice(&chunk_crc.to_be_bytes());
    buf.extend_from_slice(&data_length.to_be_bytes());
    buf.extend_from_slice(&0u32.to_be_bytes()); // trailer_length
    buf.extend_from_slice(&0u32.to_be_bytes()); // _reserved
    buf.extend_from_slice(&data);
    buf
}

// ── Request payload decoders (operate on payload AFTER correlation_id) ────────

/// Decode peer properties request (post-corr): [count:u32][Property ...].
pub fn decode_peer_properties(payload: &[u8]) -> Vec<(String, String)> {
    let mut pos = 0;
    let count = read_u32(payload, &mut pos) as usize;
    let mut props = Vec::with_capacity(count);
    for _ in 0..count {
        let k = read_string(payload, &mut pos);
        let v = read_string(payload, &mut pos);
        props.push((k, v));
    }
    props
}

/// Decode SASL authenticate (post-corr): mechanism:string, data:bytes.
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

/// Decode Open (post-corr): virtual_host:string.
pub fn decode_open(payload: &[u8]) -> String {
    let mut pos = 0;
    read_string(payload, &mut pos)
}

/// Decode Create/Delete stream name (post-corr): stream:string (+ args ignored).
pub fn decode_stream_name(payload: &[u8]) -> String {
    let mut pos = 0;
    read_string(payload, &mut pos)
}

/// Decode DeclarePublisher (post-corr): publisher_id:u8, reference:string, stream:string.
pub fn decode_declare_publisher(payload: &[u8]) -> (u8, String, String) {
    let mut pos = 0;
    let publisher_id = payload.get(pos).copied().unwrap_or(0);
    pos += 1;
    let writer_ref = read_string(payload, &mut pos);
    let stream = read_string(payload, &mut pos);
    (publisher_id, writer_ref, stream)
}

/// Decode Publish (no corr): publisher_id:u8, count:u32, [(publishing_id:u64, body:bytes)].
pub fn decode_publish(payload: &[u8]) -> (u8, Vec<(u64, Vec<u8>)>) {
    let mut pos = 0;
    let publisher_id = payload.get(pos).copied().unwrap_or(0);
    pos += 1;
    let count = read_u32(payload, &mut pos) as usize;
    let mut messages = Vec::with_capacity(count);
    for _ in 0..count {
        let publishing_id = read_u64(payload, &mut pos);
        let msg_len = read_u32(payload, &mut pos) as usize;
        if pos + msg_len > payload.len() {
            break;
        }
        let body = payload[pos..pos + msg_len].to_vec();
        pos += msg_len;
        messages.push((publishing_id, body));
    }
    (publisher_id, messages)
}

/// Decode Subscribe (post-corr): subscription_id:u8, stream:string,
/// offset_spec (offset_type:u16 [+ offset:u64]), credit:u16, properties.
/// Returns (subscription_id, stream, offset_type, offset).
pub fn decode_subscribe(payload: &[u8]) -> (u8, String, u16, u64, u16, Vec<(String, String)>) {
    let mut pos = 0;
    let subscription_id = payload.get(pos).copied().unwrap_or(0);
    pos += 1;
    let stream = read_string(payload, &mut pos);
    let offset_type = read_u16(payload, &mut pos);
    // offset_type == 4 (OFFSET) carries a u64 value; 5 (TIMESTAMP) an i64.
    const OFFSET_TYPE_OFFSET: u16 = 4;
    const OFFSET_TYPE_TIMESTAMP: u16 = 5;
    let offset = if offset_type == OFFSET_TYPE_OFFSET || offset_type == OFFSET_TYPE_TIMESTAMP {
        read_u64(payload, &mut pos)
    } else {
        0
    };
    // credit (u16) + properties map (count:u32 + string pairs).
    let credit = read_u16(payload, &mut pos);
    let count = read_u32(payload, &mut pos) as usize;
    let properties: Vec<(String, String)> = (0..count)
        .map(|_| {
            let k = read_string(payload, &mut pos);
            let v = read_string(payload, &mut pos);
            (k, v)
        })
        .collect();
    (subscription_id, stream, offset_type, offset, credit, properties)
}

/// Decode Credit (no corr): subscription_id:u8, credit:u16.
pub fn decode_credit(payload: &[u8]) -> (u8, u16) {
    let sub_id = payload.first().copied().unwrap_or(0);
    let credit = if payload.len() >= 3 {
        u16::from_be_bytes([payload[1], payload[2]])
    } else {
        0
    };
    (sub_id, credit)
}

/// Decode StoreOffset (no corr): reference:string, stream:string, offset:u64.
pub fn decode_store_offset(payload: &[u8]) -> (String, String, u64) {
    let mut pos = 0;
    let reference = read_string(payload, &mut pos);
    let stream = read_string(payload, &mut pos);
    let offset = read_u64(payload, &mut pos);
    (reference, stream, offset)
}

/// Decode QueryOffset (post-corr): reference:string, stream:string.
pub fn decode_query_offset(payload: &[u8]) -> (String, String) {
    let mut pos = 0;
    let reference = read_string(payload, &mut pos);
    let stream = read_string(payload, &mut pos);
    (reference, stream)
}

/// Decode QueryPublisherSequence (post-corr): publisher_ref:string, stream:string.
pub fn decode_query_publisher_sequence(payload: &[u8]) -> (String, String) {
    let mut pos = 0;
    let reference = read_string(payload, &mut pos);
    let stream = read_string(payload, &mut pos);
    (reference, stream)
}

// ── Low-level helpers ─────────────────────────────────────────────────────────

fn write_string(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u16).to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn write_u16(buf: &mut Vec<u8>, v: u16) { buf.extend_from_slice(&v.to_be_bytes()); }
fn write_u32(buf: &mut Vec<u8>, v: u32) { buf.extend_from_slice(&v.to_be_bytes()); }
fn write_u64(buf: &mut Vec<u8>, v: u64) { buf.extend_from_slice(&v.to_be_bytes()); }

fn write_property_list(buf: &mut Vec<u8>, props: &[(String, String)]) {
    buf.extend_from_slice(&(props.len() as u32).to_be_bytes());
    for (k, v) in props {
        write_string(buf, k);
        write_string(buf, v);
    }
}

// ---- Client-side request encoders ----
// These build the PAYLOAD (corr_id + command-specific fields) for each request.
// The caller wraps the payload in a Frame::request / Frame::notification.

pub fn encode_peer_properties_request(corr: u32) -> Vec<u8> {
    let mut buf = Vec::new();
    write_u32(&mut buf, corr);
    write_property_list(&mut buf, &[]);
    buf
}

pub fn encode_sasl_authenticate_request(corr: u32, mechanism: &str, response: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    write_u32(&mut buf, corr);
    write_string(&mut buf, mechanism);
    write_u32(&mut buf, response.len() as u32);
    buf.extend_from_slice(response);
    buf
}

pub fn encode_open_request(corr: u32, vhost: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    write_u32(&mut buf, corr);
    write_string(&mut buf, vhost);
    buf
}

pub fn encode_create_stream_request(corr: u32, stream: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    write_u32(&mut buf, corr);
    write_string(&mut buf, stream);
    write_property_list(&mut buf, &[]); // args (empty for MVP)
    buf
}

pub fn encode_declare_publisher_request(corr: u32, publisher_id: u8, stream: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    write_u32(&mut buf, corr);
    buf.push(publisher_id);
    write_string(&mut buf, ""); // publisher reference (empty = new)
    write_string(&mut buf, stream);
    buf
}

/// Publish: notification (no corr). publisher_id:u8 + messages.
pub fn encode_publish_request(publisher_id: u8, messages: &[(u64, Vec<u8>)]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(publisher_id);
    write_u32(&mut buf, messages.len() as u32);
    for (pid, body) in messages {
        write_u64(&mut buf, *pid);
        write_u32(&mut buf, body.len() as u32);
        buf.extend_from_slice(body);
    }
    buf
}

pub fn encode_subscribe_request(
    corr: u32, sub_id: u8, stream: &str, offset_type: u16, credit: u16,
    properties: &[(String, String)],
) -> Vec<u8> {
    let mut buf = Vec::new();
    write_u32(&mut buf, corr);
    buf.push(sub_id);
    write_string(&mut buf, stream);
    write_u16(&mut buf, offset_type);
    write_u16(&mut buf, credit);
    write_property_list(&mut buf, properties);
    buf
}

/// Credit: notification (no corr). subscription_id:u8 + credit:u16.
pub fn encode_credit_notification(sub_id: u8, credit: u16) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(sub_id);
    write_u16(&mut buf, credit);
    buf
}

/// StoreOffset: notification (no corr).
pub fn encode_store_offset_notification(reference: &str, stream: &str, offset: u64) -> Vec<u8> {
    let mut buf = Vec::new();
    write_string(&mut buf, reference);
    write_string(&mut buf, stream);
    write_u64(&mut buf, offset);
    buf
}

pub fn encode_query_offset_request(corr: u32, reference: &str, stream: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    write_u32(&mut buf, corr);
    write_string(&mut buf, reference);
    write_string(&mut buf, stream);
    buf
}

/// Decode the Tune notification (frame_max:u32 + heartbeat:u32, both i32 on wire).
pub fn decode_tune_notification(payload: &[u8]) -> (u32, u16) {
    if payload.len() >= 8 {
        (
            u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
            u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]) as u16,
        )
    } else {
        (1048576, 60)
    }
}

/// Extract the response code from a simple-response payload (after corr).
pub fn decode_response_code(payload: &[u8]) -> u16 {
    // payload = corr:u32 + code:u16
    if payload.len() >= 6 {
        u16::from_be_bytes([payload[4], payload[5]])
    } else {
        0
    }
}

/// Extract the offset from a QueryOffset response payload (after corr).
pub fn decode_query_offset_result(payload: &[u8]) -> u64 {
    // payload = corr:u32 + code:u16 + offset:u64
    if payload.len() >= 14 {
        u64::from_be_bytes([
            payload[6], payload[7], payload[8], payload[9],
            payload[10], payload[11], payload[12], payload[13],
        ])
    } else {
        0
    }
}

/// Decode a Deliver notification: (subscription_id, offset, message_count, bodies).
pub fn decode_deliver_notification(payload: &[u8]) -> (u8, u64, Vec<Vec<u8>>) {
    if payload.len() < 17 {
        return (0, 0, Vec::new());
    }
    let sub_id = payload[0];
    let offset = u64::from_be_bytes([
        payload[1], payload[2], payload[3], payload[4],
        payload[5], payload[6], payload[7], payload[8],
    ]);
    let msg_count = u32::from_be_bytes([payload[9], payload[10], payload[11], payload[12]]) as usize;
    let mut pos = 13;
    let mut bodies = Vec::new();
    for _ in 0..msg_count {
        if pos + 4 > payload.len() { break; }
        let len = u32::from_be_bytes([
            payload[pos], payload[pos+1], payload[pos+2], payload[pos+3],
        ]) as usize;
        pos += 4;
        if pos + len > payload.len() { break; }
        bodies.push(payload[pos..pos+len].to_vec());
        pos += len;
    }
    (sub_id, offset, bodies)
}

fn read_u16(buf: &[u8], pos: &mut usize) -> u16 {
    if *pos + 2 > buf.len() {
        return 0;
    }
    let v = u16::from_be_bytes([buf[*pos], buf[*pos + 1]]);
    *pos += 2;
    v
}

fn read_u32(buf: &[u8], pos: &mut usize) -> u32 {
    if *pos + 4 > buf.len() {
        return 0;
    }
    let v = u32::from_be_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
    *pos += 4;
    v
}

fn read_u64(buf: &[u8], pos: &mut usize) -> u64 {
    if *pos + 8 > buf.len() {
        return 0;
    }
    let v = u64::from_be_bytes(buf[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    v
}

fn read_string(buf: &[u8], pos: &mut usize) -> String {
    if *pos + 2 > buf.len() {
        return String::new();
    }
    let len = u16::from_be_bytes([buf[*pos], buf[*pos + 1]]) as usize;
    *pos += 2;
    if *pos + len > buf.len() {
        return String::new();
    }
    let s = String::from_utf8_lossy(&buf[*pos..*pos + len]).to_string();
    *pos += len;
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn correlation_id_roundtrip() {
        let payload = encode_simple_response(0x11223344, code::OK);
        let (corr, rest) = read_correlation_id(&payload).unwrap();
        assert_eq!(corr, 0x11223344);
        assert_eq!(rest, &code::OK.to_be_bytes());
    }

    #[test]
    fn peer_properties_response_layout() {
        let props = vec![("product".into(), "rabbitmq.rs".into()), ("version".into(), "0.1".into())];
        let payload = encode_peer_properties_response(99, &props);
        let (corr, rest) = read_correlation_id(&payload).unwrap();
        assert_eq!(corr, 99);
        // response_code:u16 = OK(1)
        assert_eq!(u16::from_be_bytes([rest[0], rest[1]]), code::OK);
        // count:u32 = 2
        assert_eq!(u32::from_be_bytes([rest[2], rest[3], rest[4], rest[5]]), 2);
    }

    #[test]
    fn publish_decode_matches_rstream() {
        // Mirrors rstream encode_publish v1: pub_id:u8, count:u32, (pub_id:u64, len:u32, data)*
        let mut payload = vec![5u8]; // publisher_id
        payload.extend_from_slice(&2u32.to_be_bytes()); // count
        payload.extend_from_slice(&1u64.to_be_bytes()); // publishing_id
        payload.extend_from_slice(&5u32.to_be_bytes()); // len
        payload.extend_from_slice(b"hello");
        payload.extend_from_slice(&2u64.to_be_bytes());
        payload.extend_from_slice(&5u32.to_be_bytes());
        payload.extend_from_slice(b"world");

        let (pub_id, msgs) = decode_publish(&payload);
        assert_eq!(pub_id, 5);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0], (1, b"hello".to_vec()));
        assert_eq!(msgs[1], (2, b"world".to_vec()));
    }

    #[test]
    fn deliver_chunk_crc_matches_zlib() {
        // CRC-32 of the data section must equal what Python zlib.crc32 produces.
        let msgs = vec![b"hello".to_vec(), b"world".to_vec()];
        let mut data = Vec::new();
        for m in &msgs {
            data.extend_from_slice(&(m.len() as u32).to_be_bytes());
            data.extend_from_slice(m);
        }
        // zlib.crc32 of [0,0,0,5,'hello', 0,0,0,5,'world'] == 0x032684F2 (Python-verified)
        assert_eq!(crc32fast::hash(&data), 0x032684F2);

        let payload = encode_deliver(1, 0, &msgs);
        // subscription_id first
        assert_eq!(payload[0], 1);
        // chunk_first_offset at bytes [1+1+1+2+4+8+8 .. ] — just ensure it encodes without panic.
        assert!(payload.len() > 32);
    }

    #[test]
    fn store_offset_decode() {
        let mut payload = Vec::new();
        write_string(&mut payload, "consumer-1");
        write_string(&mut payload, "stream1");
        payload.extend_from_slice(&42u64.to_be_bytes());
        let (reference, stream, offset) = decode_store_offset(&payload);
        assert_eq!(reference, "consumer-1");
        assert_eq!(stream, "stream1");
        assert_eq!(offset, 42);
    }

    #[test]
    fn subscribe_decode_first_offset() {
        // After corr: sub_id:u8, stream:str, offset_type:u16=1 (FIRST), credit:u16, props.
        let mut payload = Vec::new();
        payload.push(7); // subscription_id
        write_string(&mut payload, "s1");
        payload.extend_from_slice(&1u16.to_be_bytes()); // FIRST
        payload.extend_from_slice(&10u16.to_be_bytes()); // credit
        payload.extend_from_slice(&0u32.to_be_bytes()); // props count
        let (sub_id, stream, off_type, _off, credit, _props) = decode_subscribe(&payload);
        assert_eq!(sub_id, 7);
        assert_eq!(stream, "s1");
        assert_eq!(off_type, 1);
        assert_eq!(credit, 10);
    }
}
