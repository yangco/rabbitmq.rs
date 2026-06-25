//! Core broker logic: exchanges, routing, message model, channel actor.
//!
//! 对位: deps/rabbit (Erlang `rabbit` app) — exchange routing, channel logic,
//! message model, queue process actor.

#![allow(dead_code)]

pub mod metadata;

pub use rabbitmq_common::ExchangeType;

/// An AMQP message delivered to a consumer.
///
/// 对位: deps/rabbit 的 basic.deliver 投递上下文 + 消息内容. Carries the
/// delivery metadata (consumer tag, delivery tag, routing) plus the content.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Delivery {
    pub consumer_tag: String,
    pub delivery_tag: u64,
    pub redelivered: bool,
    pub exchange: String,
    pub routing_key: String,
    pub message: amqp_codec::ContentMessage,
}

/// Trait implemented by each exchange type's routing logic.
///
/// 对位: rabbit_exchange_type_*.erl + rabbit_exchange.erl route/1.
pub trait ExchangeTypeRouting: Send + Sync {
    /// Return the subset of bindings whose queues should receive this message.
    fn route(&self, routing_key: &str, queue_bindings: &[String]) -> Vec<String>;
}
