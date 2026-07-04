//! AMQP 1.0 type system + frame codec + performatives.
//!
//! 对位: deps/amqp10_common (Erlang) + deps/rabbit/src/rabbit_amqp_reader.erl.
//! AMQP 1.0 §2 Type Encoding + §2.3 Frame Format + §2.4-2.7 Performatives.

pub mod frame;
pub mod message;
pub mod performative;
pub mod types;

pub use frame::{decode_header, decode_performative as decode_frame_performative, encode_frame, extract_body, Frame, FrameHeader, TYPE_AMQP, TYPE_SASL};
pub use performative::*;
pub use types::{decode, encode, DecodeError, Value};
