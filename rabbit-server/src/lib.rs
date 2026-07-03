//! RabbitMQ broker library: supervision tree, TCP listener, connection actors.
//!
//! 对位: deps/rabbit 的 rabbit.erl (app start), rabbit_reader.erl,
//! rabbit_amqp_writer.erl, rabbit_channel.erl. The binary in `main.rs` is a
//! thin entrypoint over this crate.

pub mod amqp10;
pub mod amqp10_config;
pub mod access;
pub mod broker;
pub mod config;
pub mod auth_store;
pub mod channel;
pub mod connection;
pub mod crypto;
pub mod connection_registry;
pub mod content;
pub mod management;
pub mod management_get_collector;
pub mod node_rpc;
pub mod node_sup;
pub mod queue;
pub mod queue_policy;
pub mod policy;
pub mod quorum;
pub mod recovery;
pub mod storage;
pub mod stream;
pub mod tls;
pub mod vhost;

pub use connection::writer::{ConnectionWriter, WriterMessage};
