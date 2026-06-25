//! Server-side broker state: composes the pure `Metadata` (rabbit-core) with
//! the live queue-actor registry.
//!
//! 对位: the in-memory portion of rabbit_db_exchange/queue/binding that maps
//! names to live queue processes. rabbit-core's `Metadata` holds the pure
//! declaration records + routing; this struct adds the `ActorRef<QueueMessage>`
//! registry that rabbit-core cannot (it has no actor types).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use rabbit_core::metadata::{Exchange, Metadata, QueueMeta};
use ractor::ActorRef;

use crate::queue::QueueMessage;

pub type SharedBroker = Arc<RwLock<Broker>>;

#[derive(Default)]
pub struct Broker {
    /// Pure exchange/queue/binding metadata + routing.
    pub meta: Metadata,
    /// Queue name -> live queue actor.
    pub queue_actors: HashMap<String, ActorRef<QueueMessage>>,
}

impl Broker {
    pub fn new() -> Self {
        Self::default()
    }

    /// A fresh shared broker for a broker instance.
    pub fn shared() -> SharedBroker {
        Arc::new(RwLock::new(Self::new()))
    }

    pub fn declare_exchange(&mut self, exchange: Exchange) {
        self.meta.declare_exchange(exchange);
    }

    /// Register a queue's metadata and its live actor together.
    pub fn declare_queue(&mut self, meta: QueueMeta, actor: ActorRef<QueueMessage>) {
        let name = meta.name.clone();
        self.meta.declare_queue(meta);
        self.queue_actors.insert(name, actor);
    }

    /// Look up a queue's live actor by name.
    pub fn queue_actor(&self, name: &str) -> Option<ActorRef<QueueMessage>> {
        self.queue_actors.get(name).cloned()
    }

    /// Resolve target queue actors for a publish to `exchange`/`routing_key`,
    /// preserving `Metadata::route` order and skipping any name without a live
    /// actor.
    pub fn route_actors(&self, exchange: &str, routing_key: &str) -> Vec<ActorRef<QueueMessage>> {
        self.meta
            .route(exchange, routing_key)
            .into_iter()
            .filter_map(|name| self.queue_actors.get(&name).cloned())
            .collect()
    }

    /// Like `route_actors` but also routes headers exchanges via the message
    /// `headers` table. Non-headers exchanges ignore `headers`.
    pub fn route_actors_with_headers(
        &self,
        exchange: &str,
        routing_key: &str,
        headers: &amqp_codec::domain::FieldTable,
    ) -> Vec<ActorRef<QueueMessage>> {
        self.meta
            .route_with_headers(exchange, routing_key, headers)
            .into_iter()
            .filter_map(|name| self.queue_actors.get(&name).cloned())
            .collect()
    }
}
