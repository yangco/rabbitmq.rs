//! AMQP 1.0 frame encoding/decoding.
//!
//! 对位: deps/rabbit/src/rabbit_amqp_reader.erl handle_input (frame_header/frame_body).
//! AMQP 1.0 §2.3 Frame Format.

use crate::types::{decode, DecodeError, Value};

/// AMQP 1.0 frame header (8 bytes, DOFF=2).
#[derive(Debug, Clone, PartialEq)]
pub struct FrameHeader {
    pub size: u32,
    pub doff: u8,    // data offset in 4-byte words; min 2 (8 bytes)
    pub frame_type: u8, // 0=AMQP, 1=SASL
    pub channel: u16,
}

/// A decoded AMQP 1.0 frame (header + body).
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub frame_type: u8,
    pub channel: u16,
    /// The frame body, already decoded as an AMQP value (performative + payload).
    pub body: Vec<u8>, // raw body bytes (after extended header)
}

/// Frame type constants.
pub const TYPE_AMQP: u8 = 0;
pub const TYPE_SASL: u8 = 1;

/// Minimum frame size (8-byte header only).
pub const MIN_FRAME_SIZE: u32 = 8;

/// Encode a frame to a buffer.
pub fn encode_frame(frame_type: u8, channel: u16, body: &[u8], buf: &mut Vec<u8>) {
    let doff = 2u8; // always 2 (8 bytes)
    let size = 8 + body.len() as u32;
    buf.extend_from_slice(&size.to_be_bytes());
    buf.push(doff);
    buf.push(frame_type);
    buf.extend_from_slice(&channel.to_be_bytes());
    buf.extend_from_slice(body);
}

/// Decode a frame header from the first 8 bytes.
pub fn decode_header(buf: &[u8]) -> Result<FrameHeader, DecodeError> {
    if buf.len() < 8 {
        return Err(DecodeError::Eof);
    }
    let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let doff = buf[4];
    let frame_type = buf[5];
    let channel = u16::from_be_bytes([buf[6], buf[7]]);
    Ok(FrameHeader { size, doff, frame_type, channel })
}

/// Extract the frame body (after extended header) from a complete frame.
pub fn extract_body(header: &FrameHeader, frame_data: &[u8]) -> Result<Vec<u8>, DecodeError> {
    let body_offset = header.doff as usize * 4;
    if body_offset > frame_data.len() {
        return Err(DecodeError::Eof);
    }
    Ok(frame_data[body_offset..].to_vec())
}

/// Decode the performative (first value in the frame body).
pub fn decode_performative(body: &[u8]) -> Result<Value, DecodeError> {
    let mut cursor = body;
    decode(&mut cursor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{encode, Value};

    #[test]
    fn encode_decode_frame_roundtrip() {
        // Build a performative body.
        let perf = Value::Described(
            Box::new(Value::Ulong(0x10)), // open
            Box::new(Value::List(vec![
                Value::Str("test-container".into()),
                Value::Str("guest".into()),
            ])),
        );
        let mut body = Vec::new();
        encode(&perf, &mut body);

        // Encode frame.
        let mut frame = Vec::new();
        encode_frame(TYPE_AMQP, 0, &body, &mut frame);

        // Decode header.
        let header = decode_header(&frame).unwrap();
        assert_eq!(header.frame_type, TYPE_AMQP);
        assert_eq!(header.channel, 0);
        assert_eq!(header.doff, 2);
        assert_eq!(header.size as usize, frame.len());

        // Extract body.
        let extracted = extract_body(&header, &frame).unwrap();
        assert_eq!(extracted, body);

        // Decode performative.
        let decoded = decode_performative(&extracted).unwrap();
        assert_eq!(decoded, perf);
    }

    #[test]
    fn encode_sasl_frame() {
        let body = vec![0x41]; // bool true
        let mut frame = Vec::new();
        encode_frame(TYPE_SASL, 0, &body, &mut frame);

        let header = decode_header(&frame).unwrap();
        assert_eq!(header.frame_type, TYPE_SASL);
        assert_eq!(header.size, 9); // 8 header + 1 body
    }

    #[test]
    fn heartbeat_frame() {
        // Heartbeat = size 8, doff 2, type 0, channel 0, no body.
        let frame = [0, 0, 0, 8, 2, 0, 0, 0];
        let header = decode_header(&frame).unwrap();
        assert_eq!(header.size, 8);
        let body = extract_body(&header, &frame).unwrap();
        assert!(body.is_empty());
    }
}
