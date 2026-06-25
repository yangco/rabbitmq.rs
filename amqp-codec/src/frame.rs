//! AMQP 0-9-1 frame envelope encode/decode.
//!
//! 对位: deps/rabbit 的 rabbit_reader / rabbit_writer 帧成帧层 +
//! rabbit_framing. Every AMQP frame is:
//!   [type:1][channel:2][size:4][payload:size][frame-end:1 = 0xCE]
//!
//! Frame types: method(1), content-header(2), content-body(3), heartbeat(8).

use bytes::{Buf, BufMut, BytesMut};

use crate::domain::{read_longlong, read_short};
use crate::error::{DecodeError, DecodeResult};
use crate::generated::{AmqpMethod, BasicProperties};
use crate::{FRAME_BODY, FRAME_END, FRAME_HEADER, FRAME_HEARTBEAT, FRAME_METHOD};

/// A decoded AMQP frame.
///
/// 对位: rabbit_reader 中解析出的帧表示. Content-header frames carry
/// `BasicProperties` (the only content class in AMQP 0-9-1 is `basic`).
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Method {
        channel: u16,
        method: AmqpMethod,
    },
    Header {
        channel: u16,
        body_size: u64,
        properties: BasicProperties,
    },
    Body {
        channel: u16,
        data: bytes::Bytes,
    },
    Heartbeat,
}

impl Frame {
    /// Encode this frame, including the trailing `FRAME_END` marker.
    pub fn encode(&self, w: &mut impl BufMut) {
        match self {
            Frame::Method { channel, method } => {
                let mut payload = BytesMut::new();
                payload.put_u16(method.class_id());
                payload.put_u16(method.method_id());
                method.encode_args(&mut payload);
                write_frame_header(w, FRAME_METHOD, *channel, payload.len() as u32);
                w.put_slice(&payload);
                w.put_u8(FRAME_END);
            }
            Frame::Header {
                channel,
                body_size,
                properties,
            } => {
                let mut payload = BytesMut::new();
                payload.put_u16(BasicProperties::CLASS_ID);
                payload.put_u16(0); // weight, always 0 in AMQP 0-9-1
                payload.put_u64(*body_size);
                properties.encode(&mut payload);
                write_frame_header(w, FRAME_HEADER, *channel, payload.len() as u32);
                w.put_slice(&payload);
                w.put_u8(FRAME_END);
            }
            Frame::Body { channel, data } => {
                write_frame_header(w, FRAME_BODY, *channel, data.len() as u32);
                w.put_slice(data);
                w.put_u8(FRAME_END);
            }
            Frame::Heartbeat => {
                write_frame_header(w, FRAME_HEARTBEAT, 0, 0);
                w.put_u8(FRAME_END);
            }
        }
    }

    /// Decode a single frame from `r`, enforcing `frame_max` on payload size.
    pub fn decode(r: &mut &[u8], frame_max: u32) -> DecodeResult<Self> {
        if r.remaining() < 7 {
            return Err(DecodeError::UnexpectedEof);
        }
        let frame_type = r.get_u8();
        let channel = r.get_u16();
        let size = r.get_u32();
        if size > frame_max {
            return Err(DecodeError::FrameTooLarge {
                size,
                max: frame_max,
            });
        }
        // payload + 1 byte frame-end
        if r.remaining() < size as usize + 1 {
            return Err(DecodeError::UnexpectedEof);
        }
        let payload = r.copy_to_bytes(size as usize);
        let end = r.get_u8();
        if end != FRAME_END {
            return Err(DecodeError::InvalidFrameEnd {
                expected: FRAME_END,
                got: end,
            });
        }

        let mut p = &payload[..];
        Ok(match frame_type {
            FRAME_METHOD => {
                let class_id = read_short(&mut p)?;
                let method_id = read_short(&mut p)?;
                let method = AmqpMethod::decode(class_id, method_id, &mut p)?;
                Frame::Method { channel, method }
            }
            FRAME_HEADER => {
                let class_id = read_short(&mut p)?;
                if class_id != BasicProperties::CLASS_ID {
                    // Only `basic` content exists in AMQP 0-9-1.
                    return Err(DecodeError::UnknownMethod {
                        class: class_id,
                        method: 0,
                    });
                }
                let _weight = read_short(&mut p)?;
                let body_size = read_longlong(&mut p)?;
                let properties = BasicProperties::decode(&mut p)?;
                Frame::Header {
                    channel,
                    body_size,
                    properties,
                }
            }
            FRAME_BODY => Frame::Body { channel, data: payload },
            FRAME_HEARTBEAT => Frame::Heartbeat,
            other => return Err(DecodeError::InvalidFrameType(other)),
        })
    }
}

fn write_frame_header(w: &mut impl BufMut, frame_type: u8, channel: u16, size: u32) {
    w.put_u8(frame_type);
    w.put_u16(channel);
    w.put_u32(size);
}
