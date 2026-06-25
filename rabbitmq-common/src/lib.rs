//! Shared types, errors, and AMQP constants.
//!
//! 对位: deps/rabbit_common (Erlang `rabbit_common` app).
//!
//! Holds cross-crate primitives consumed by amqp-codec, rabbit-core,
//! rabbit-queue-classic, and rabbit-server. Wire-specific codec errors live
//! in `amqp-codec`; this crate holds the generic, protocol-level errors.

pub const AMQP_PROTOCOL_HEADER: [u8; 8] = [b'A', b'M', b'Q', b'P', 0, 0, 9, 1];

/// Default AMQP 0-9-1 listening port.
pub const DEFAULT_PORT: u16 = 5672;

/// AMQP 0-9-1 protocol major/minor version negotiated on connection.
pub const PROTOCOL_MAJOR: u8 = 0;
pub const PROTOCOL_MINOR: u8 = 9;

/// The exchange types defined by AMQP 0-9-1 plus RabbitMQ extensions.
///
/// 对位: rabbit_exchange_type_{direct,fanout,topic,headers}.erl
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExchangeType {
    Direct,
    Fanout,
    Topic,
    Headers,
}

impl ExchangeType {
    /// Canonical lower-case name used on the wire (e.g. queue.declare arguments).
    pub fn as_str(self) -> &'static str {
        match self {
            ExchangeType::Direct => "direct",
            ExchangeType::Fanout => "fanout",
            ExchangeType::Topic => "topic",
            ExchangeType::Headers => "headers",
        }
    }
}

/// Generic AMQP protocol-level error (connection-level reply codes, etc.).
///
/// 对位: rabbit_misc / rabbit_reader 中的 protocol_error. Fine-grained wire
/// decode errors are `amqp_codec::error::DecodeError`.
#[derive(Debug, thiserror::Error)]
pub enum AmqpError {
    #[error("frame size {size} exceeds negotiated max {max}")]
    FrameTooLarge { size: u32, max: u32 },
    #[error("unexpected frame type {0}")]
    InvalidFrameType(u8),
    #[error("channel {0} not open")]
    ChannelNotOpen(u16),
    #[error("AMQP reply code {reply_code}: {reply_text}")]
    AmqpReply {
        reply_code: u16,
        reply_text: String,
    },
    #[error("malformed protocol header")]
    BadProtocolHeader,
}
