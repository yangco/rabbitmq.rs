//! Codec errors for AMQP 0-9-1 encode/decode.

use thiserror::Error;

/// Errors raised while decoding AMQP frames or method arguments.
#[derive(Debug, Error)]
pub enum DecodeError {
    #[error("unexpected end of frame data")]
    UnexpectedEof,
    #[error("invalid frame type {0}")]
    InvalidFrameType(u8),
    #[error("invalid frame-end marker: expected {expected}, got {got}")]
    InvalidFrameEnd { expected: u8, got: u8 },
    #[error("unknown class/method id: {class}/{method}")]
    UnknownMethod { class: u16, method: u16 },
    #[error("unknown table field-value type code: {0:#x}")]
    UnknownFieldValueType(u8),
    #[error("short string too long: {0} bytes (max 255)")]
    ShortStringTooLong(usize),
    #[error("frame size {size} exceeds max {max}")]
    FrameTooLarge { size: u32, max: u32 },
    #[error("malformed UTF-8 in string field: {0}")]
    BadUtf8(#[from] std::string::FromUtf8Error),
    #[error("malformed UTF-8 in string field")]
    BadUtf8Str(#[from] std::str::Utf8Error),
}

/// Errors raised while encoding AMQP frames or method arguments.
#[derive(Debug, Error)]
pub enum EncodeError {
    #[error("short string too long: {0} bytes (max 255)")]
    ShortStringTooLong(usize),
    #[error("frame size {size} exceeds max {max}")]
    FrameTooLarge { size: u32, max: u32 },
}

pub type DecodeResult<T> = Result<T, DecodeError>;
pub type EncodeResult<T> = Result<T, EncodeError>;
