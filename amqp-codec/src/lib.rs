//! AMQP 0-9-1 frame encoding/decoding.
//!
//! 对位: deps/rabbitmq_codegen 生成的 Erlang `rabbit_framing` 模块 +
//! deps/rabbit 的 rabbit_binary_generator.erl / rabbit_binary_parser.erl.
//!
//! Layers:
//! - [`domain`]: base AMQP type encode/decode (octet/short/long/longlong/
//!   shortstr/longstr/table/timestamp) and field tables.
//! - [`generated`]: codegen-produced method enums, per-method argument structs,
//!   and content-header properties (from `amqp-rabbitmq-0.9.1.json`).
//! - [`frame`]: AMQP frame envelope (method / content-header / content-body /
//!   heartbeat).

#![allow(dead_code)]

pub mod domain;
pub mod error;
#[allow(clippy::all)]
pub mod generated;
pub mod frame;

/// An AMQP content message: content-header properties + body bytes.
///
/// 对位: deps/rabbit 的 rabbit_basic / mc 消息表示. The broker-level `Delivery`
/// (consumer/delivery tags, routing context) lives in `rabbit-core`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ContentMessage {
    pub properties: generated::BasicProperties,
    pub body: bytes::Bytes,
}

pub const FRAME_METHOD: u8 = 1;
pub const FRAME_HEADER: u8 = 2;
pub const FRAME_BODY: u8 = 3;
pub const FRAME_HEARTBEAT: u8 = 8;
pub const FRAME_END: u8 = 206; // 0xCE
pub const FRAME_MIN_SIZE: u32 = 4096;
