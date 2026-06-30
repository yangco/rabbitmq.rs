//! RabbitMQ Streams binary protocol codec.
//!
//! 对位: deps/rabbitmq_stream_common (Erlang).
//! Stream protocol frame codec + command payload encode/decode.

pub mod command;
pub mod constants;
pub mod frame;

pub use constants::{cmd, code, offset, PROTOCOL_HEADER, REQUEST, RESPONSE, VERSION_1};
pub use frame::Frame;
