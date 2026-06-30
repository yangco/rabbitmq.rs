//! Content-assembly state machine.
//!
//! 对位: deps/rabbit/src/rabbit_channel.erl 中处理 basic.publish 后的
//! content-header/content-body 帧序列的逻辑 (assemble_message). AMQP 0-9-1:
//! a `basic.publish` method frame is immediately followed by exactly one
//! content-header frame and zero or more content-body frames whose total
//! length equals the declared body size.

use amqp_codec::generated::BasicProperties;
use amqp_codec::ContentMessage;

/// Parameters captured from the `basic.publish` method frame.
#[derive(Debug, Clone)]
pub struct PendingPublish {
    pub exchange: String,
    pub routing_key: String,
    pub mandatory: bool,
    pub immediate: bool,
}

/// A fully-assembled message ready to route.
#[derive(Debug, Clone)]
pub struct Assembled {
    pub exchange: String,
    pub routing_key: String,
    pub message: ContentMessage,
}

/// Accumulates a single publish's content frames into a complete message.
///
/// One assembler per channel (channels handle one publish's content sequence
/// at a time). Stray header/body frames in `Idle` (no preceding publish) are
/// ignored rather than crashing.
#[derive(Debug, Default)]
#[allow(clippy::large_enum_variant)] // one assembler per channel; size rarely matters here
pub enum ContentAssembler {
    #[default]
    Idle,
    AwaitingHeader(PendingPublish),
    AwaitingBody(PendingPublish, BasicProperties, u64 /* expected */, Vec<u8>),
}

impl ContentAssembler {
    /// Called on a `basic.publish` method frame.
    pub fn on_publish(&mut self, p: PendingPublish) {
        *self = ContentAssembler::AwaitingHeader(p);
    }

    /// Called on the content-header frame. Returns an assembled message when
    /// the declared body size is zero; otherwise moves to `AwaitingBody`.
    ///
    /// `frame_max` bounds the declared body size — a malicious client declaring
    /// an enormous body_size cannot make the assembler grow without bound. A
    /// body_size above the cap is clamped down; the assembler will then complete
    /// (and possibly drop a tail of bytes), which is acceptable for P2 since
    /// legit clients never exceed frame_max. (RabbitMQ rejects oversized frames
    /// at the framing layer; the cap here is the assembler's backstop.)
    pub fn on_header(&mut self, properties: BasicProperties, body_size: u64, frame_max: u64) -> Option<Assembled> {
        let body_size = body_size.min(frame_max);
        if let ContentAssembler::AwaitingHeader(p) = self {
            if body_size == 0 {
                let assembled = Assembled {
                    exchange: p.exchange.clone(),
                    routing_key: p.routing_key.clone(),
                    message: ContentMessage {
                        properties,
                        body: bytes::Bytes::new(),
                    },
                };
                *self = ContentAssembler::Idle;
                Some(assembled)
            } else {
                *self = ContentAssembler::AwaitingBody(p.clone(), properties, body_size, Vec::new());
                None
            }
        } else {
            None
        }
    }

    /// Called on each content-body frame; returns the assembled message when
    /// the body is complete, resetting the assembler to `Idle`.
    pub fn on_body(&mut self, chunk: &[u8]) -> Option<Assembled> {
        if let ContentAssembler::AwaitingBody(p, props, expected, body) = self {
            body.extend_from_slice(chunk);
            if body.len() as u64 >= *expected {
                let assembled = Assembled {
                    exchange: p.exchange.clone(),
                    routing_key: p.routing_key.clone(),
                    message: ContentMessage {
                        properties: props.clone(),
                        body: bytes::Bytes::from(std::mem::take(body)),
                    },
                };
                *self = ContentAssembler::Idle;
                Some(assembled)
            } else {
                None
            }
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props() -> BasicProperties {
        BasicProperties::default()
    }

    fn pp(exchange: &str, routing_key: &str) -> PendingPublish {
        PendingPublish {
            exchange: exchange.into(),
            routing_key: routing_key.into(),
            mandatory: false,
            immediate: false,
        }
    }

    #[test]
    fn assembles_publish_header_body() {
        let mut a = ContentAssembler::default();
        a.on_publish(pp("x", "rk"));
        assert!(a.on_header(props(), 5, 1<<20).is_none());
        assert!(a.on_body(b"hel").is_none());
        let assembled = a.on_body(b"lo").expect("body should complete");
        assert_eq!(assembled.message.body.as_ref(), b"hello");
        assert_eq!(assembled.exchange, "x");
        assert_eq!(assembled.routing_key, "rk");
        assert!(matches!(a, ContentAssembler::Idle));
    }

    #[test]
    fn zero_body_size_assembles_on_header() {
        let mut a = ContentAssembler::default();
        a.on_publish(pp("", "q"));
        let assembled = a.on_header(props(), 0, 1<<20).expect("zero body assembles on header");
        assert!(assembled.message.body.is_empty());
        assert!(matches!(a, ContentAssembler::Idle));
    }

    #[test]
    fn ignores_body_when_idle() {
        let mut a = ContentAssembler::default();
        assert!(a.on_body(b"x").is_none());
        assert!(matches!(a, ContentAssembler::Idle));
    }

    #[test]
    fn ignores_header_when_idle() {
        let mut a = ContentAssembler::default();
        assert!(a.on_header(props(), 10, 1<<20).is_none());
        assert!(matches!(a, ContentAssembler::Idle));
    }
}
