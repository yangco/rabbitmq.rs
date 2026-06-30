//! RabbitMQ Streams frame codec.
//!
//! 对位: deps/rabbitmq_stream_common/src/rabbit_stream_core.erl.
//! Frame format:
//!   [size:4 BE] [command_id:2 BE] [version:2 BE] [key:1] [correlation_id:4 BE] [payload]
//! `size` = total frame size (including the 4-byte size field).

use crate::constants::{REQUEST, RESPONSE};

#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub command_id: u16,
    pub version: u16,
    pub key: u8,          // 0=request, 1=response
    pub correlation_id: u32,
    pub payload: Vec<u8>,
}

impl Frame {
    /// Minimum frame size: 4(size) + 2(cmd) + 2(ver) + 1(key) + 4(corr) = 13.
    pub const MIN_SIZE: usize = 13;

    /// Encode a response frame.
    pub fn response(command_id: u16, correlation_id: u32, payload: Vec<u8>) -> Self {
        Frame { command_id, version: 1, key: RESPONSE, correlation_id, payload }
    }

    /// Encode a request frame.
    pub fn request(command_id: u16, correlation_id: u32, payload: Vec<u8>) -> Self {
        Frame { command_id, version: 1, key: REQUEST, correlation_id, payload }
    }

    /// Encode to bytes (big-endian).
    pub fn encode(&self) -> Vec<u8> {
        let size = (Self::MIN_SIZE + self.payload.len()) as u32;
        let mut buf = Vec::with_capacity(size as usize);
        buf.extend_from_slice(&size.to_be_bytes());
        buf.extend_from_slice(&self.command_id.to_be_bytes());
        buf.extend_from_slice(&self.version.to_be_bytes());
        buf.push(self.key);
        buf.extend_from_slice(&self.correlation_id.to_be_bytes());
        buf.extend_from_slice(&self.payload);
        buf
    }

    /// Try to decode from a buffer. Returns Some((frame, consumed_bytes)) if complete.
    pub fn decode(buf: &[u8]) -> Option<(Frame, usize)> {
        if buf.len() < 4 {
            return None;
        }
        let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        if buf.len() < size {
            return None;
        }
        if size < Self::MIN_SIZE {
            return None;
        }
        let command_id = u16::from_be_bytes([buf[4], buf[5]]);
        let version = u16::from_be_bytes([buf[6], buf[7]]);
        let key = buf[8];
        let correlation_id = u32::from_be_bytes([buf[9], buf[10], buf[11], buf[12]]);
        let payload = buf[13..size].to_vec();
        Some((Frame { command_id, version, key, correlation_id, payload }, size))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let frame = Frame::response(42, 99, vec![1, 2, 3]);
        let encoded = frame.encode();
        assert!(encoded.len() >= Frame::MIN_SIZE);

        let (decoded, consumed) = Frame::decode(&encoded).unwrap();
        assert_eq!(consumed, encoded.len());
        assert_eq!(decoded, frame);
    }

    #[test]
    fn incomplete_returns_none() {
        assert!(Frame::decode(&[0, 0, 0, 100]).is_none()); // size says 100 but only 4 bytes
        assert!(Frame::decode(&[0, 0]).is_none()); // too small even for size
    }

    #[test]
    fn heartbeat() {
        // Heartbeat has no payload.
        let frame = Frame::request(23, 0, vec![]);
        let encoded = frame.encode();
        assert_eq!(encoded.len(), Frame::MIN_SIZE);
        let (decoded, _) = Frame::decode(&encoded).unwrap();
        assert_eq!(decoded.command_id, 23);
        assert!(decoded.payload.is_empty());
    }
}
