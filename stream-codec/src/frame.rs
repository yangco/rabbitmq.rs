//! RabbitMQ Streams frame envelope codec.
//!
//! 对位: deps/rabbitmq_stream_common/src/rabbit_stream_core.erl.
//!
//! Wire format (matches rstream / rabbitmq-stream-java-client):
//!   [size:4 BE] [key:2 BE] [version:2 BE] [payload]
//!
//! - `size` = number of bytes FOLLOWING the size field (= 2 + 2 + payload.len()).
//! - `key`  = 2 bytes: bit 15 is the response flag (1 = response to a correlated
//!   request, 0 = request or server-initiated/async frame); bits 0..14 are the
//!   command id.
//! - `payload` = command-specific struct. For requests/responses that carry one,
//!   the payload's FIRST field is `correlation_id: u32 BE`. Async frames
//!   (Tune, Heartbeat, Deliver, PublishConfirm, Credit, Publish, StoreOffset)
//!   have no correlation_id.

/// Response flag bit in the 2-byte key.
pub const RESPONSE_FLAG: u16 = 0x8000;

#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub command_id: u16,
    pub version: u16,
    /// true if the response flag (key bit 15) is set.
    pub response: bool,
    /// Command payload. Includes correlation_id where the command carries one.
    pub payload: Vec<u8>,
}

impl Frame {
    /// Minimum on-wire frame: 4(size) + 2(key) + 2(version) + 0(payload) = 8.
    pub const MIN_SIZE: usize = 8;

    /// A response frame (server → client, replies to a correlated request).
    /// `payload` MUST already include the leading correlation_id:u32.
    pub fn response(command_id: u16, payload: Vec<u8>) -> Self {
        Frame { command_id, version: 1, response: true, payload }
    }

    /// A request frame (client → server). Carries correlation_id in payload.
    pub fn request(command_id: u16, payload: Vec<u8>) -> Self {
        Frame { command_id, version: 1, response: false, payload }
    }

    /// A server-initiated (async) frame: Tune, Heartbeat, Deliver,
    /// PublishConfirm, Credit, MetadataUpdate. No response flag, no correlation_id.
    pub fn notification(command_id: u16, payload: Vec<u8>) -> Self {
        Frame { command_id, version: 1, response: false, payload }
    }

    /// Encode to bytes (big-endian).
    pub fn encode(&self) -> Vec<u8> {
        let key = if self.response {
            RESPONSE_FLAG | (self.command_id & 0x7FFF)
        } else {
            self.command_id & 0x7FFF
        };
        // size = bytes following the size field = key(2) + version(2) + payload.
        let size = (4 + self.payload.len()) as u32;
        let mut buf = Vec::with_capacity(4 + size as usize);
        buf.extend_from_slice(&size.to_be_bytes());
        buf.extend_from_slice(&key.to_be_bytes());
        buf.extend_from_slice(&self.version.to_be_bytes());
        buf.extend_from_slice(&self.payload);
        buf
    }

    /// Try to decode from a buffer. Returns Some((frame, consumed_bytes)) if complete.
    pub fn decode(buf: &[u8]) -> Option<(Frame, usize)> {
        if buf.len() < 4 {
            return None;
        }
        // size = bytes following the size field.
        let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        let total = 4 + size;
        if buf.len() < total {
            return None;
        }
        if size < 4 {
            return None; // need at least key(2) + version(2)
        }
        let key = u16::from_be_bytes([buf[4], buf[5]]);
        let response = key & RESPONSE_FLAG != 0;
        let command_id = key & 0x7FFF;
        let version = u16::from_be_bytes([buf[6], buf[7]]);
        let payload = buf[8..total].to_vec();
        Some((Frame { command_id, version, response, payload }, total))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_roundtrip() {
        let payload = vec![0, 0, 0, 7]; // a fake correlation_id
        let frame = Frame::response(42, payload.clone());
        let encoded = frame.encode();

        // size field = 4 (key+version) + 4 (payload) = 8.
        assert_eq!(&encoded[0..4], &(8u32).to_be_bytes());
        // key = 0x8000 | 42 = 0x802A.
        assert_eq!(u16::from_be_bytes([encoded[4], encoded[5]]), 0x8000 | 42);
        assert_eq!(u16::from_be_bytes([encoded[6], encoded[7]]), 1); // version

        let (decoded, consumed) = Frame::decode(&encoded).unwrap();
        assert_eq!(consumed, encoded.len());
        assert_eq!(decoded, frame);
        assert!(decoded.response);
        assert_eq!(decoded.command_id, 42);
    }

    #[test]
    fn notification_has_no_response_flag() {
        let frame = Frame::notification(8, vec![]); // Deliver
        let encoded = frame.encode();
        let key = u16::from_be_bytes([encoded[4], encoded[5]]);
        assert_eq!(key, 8); // no high bit
        assert_eq!(key & RESPONSE_FLAG, 0);

        let (decoded, _) = Frame::decode(&encoded).unwrap();
        assert!(!decoded.response);
        assert_eq!(decoded.command_id, 8);
    }

    #[test]
    fn size_excludes_itself() {
        // rstream reads 4 bytes of size, then reads `size` more bytes.
        // Verify our encoding matches that model.
        let frame = Frame::response(17, vec![1, 2, 3, 4, 5]);
        let encoded = frame.encode();
        let size = u32::from_be_bytes([encoded[0], encoded[1], encoded[2], encoded[3]]) as usize;
        assert_eq!(size, encoded.len() - 4);
    }

    #[test]
    fn incomplete_returns_none() {
        assert!(Frame::decode(&[0, 0, 0, 100]).is_none()); // size says 100 but no body
        assert!(Frame::decode(&[0, 0]).is_none()); // too small even for size
    }

    #[test]
    fn empty_payload_heartbeat() {
        let frame = Frame::notification(23, vec![]);
        let encoded = frame.encode();
        assert_eq!(encoded.len(), Frame::MIN_SIZE);
        let (decoded, _) = Frame::decode(&encoded).unwrap();
        assert_eq!(decoded.command_id, 23);
        assert!(decoded.payload.is_empty());
    }
}
