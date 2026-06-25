//! RabbitMQ broker library: supervision tree, TCP listener, connection actors.
//!
//! 对位: deps/rabbit 的 rabbit.erl (app start), rabbit_reader.erl,
//! rabbit_amqp_writer.erl, rabbit_channel.erl. The binary in `main.rs` is a
//! thin entrypoint over this crate.

pub mod channel;
pub mod connection;
pub mod content;
pub mod node_sup;

pub use connection::writer::{ConnectionWriter, WriterMessage};
