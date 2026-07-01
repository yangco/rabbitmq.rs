//! Server-side broker state: composes the pure `Metadata` (rabbit-core) with
//! the live queue-actor registry.
//!
//! 对位: the in-memory portion of rabbit_db_exchange/queue/binding that maps
//! names to live queue processes. rabbit-core's `Metadata` holds the pure
//! declaration records + routing; this struct adds the `ActorRef<QueueMessage>`
//! registry that rabbit-core cannot (it has no actor types). Durable entities
//! are also appended to the on-disk [`MetaWal`] when present.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use rabbit_core::metadata::{Exchange, Metadata, QueueMeta};
use rabbitmq_common::ExchangeType;
use ractor::ActorRef;

use crate::queue::QueueMessage;
use crate::storage::{DataDir, MetaWal};

pub type SharedBroker = Arc<RwLock<Broker>>;

pub struct Broker {
    /// Pure exchange/queue/binding metadata + routing.
    pub meta: Metadata,
    /// Queue name -> live queue actor.
    pub queue_actors: HashMap<String, ActorRef<QueueMessage>>,
    /// On-disk durable-metadata log. `None` for purely in-memory brokers.
    meta_wal: Option<MetaWal>,
    data_dir: Option<DataDir>,
    /// Optional Raft handle for cluster mode (P11). None = standalone.
    pub raft: Option<rabbit_cluster::Raft>,
    /// Process-wide registry of per-quorum-queue Raft handles, keyed by queue
    /// name. Inbound quorum RPCs dispatch through it (`node_rpc::serve_node_rpc`).
    pub quorum_registry: crate::node_rpc::QuorumRaftRegistry,
}

impl Default for Broker {
    fn default() -> Self {
        Broker {
            meta: Metadata::new(),
            queue_actors: HashMap::new(),
            meta_wal: None,
            data_dir: None,
            raft: None,
            quorum_registry: crate::node_rpc::new_quorum_registry(),
        }
    }
}

impl Broker {
    pub fn new() -> Self {
        Self::default()
    }

    /// A fresh in-memory shared broker (no persistence). For tests that don't
    /// exercise durability.
    pub fn shared() -> SharedBroker {
        Arc::new(RwLock::new(Self::new()))
    }

    /// A shared broker backed by `data_dir` (durable entities persisted).
    pub fn shared_with_data(data_dir: DataDir) -> std::io::Result<SharedBroker> {
        std::fs::create_dir_all(data_dir.queues_dir())?;
        Ok(Arc::new(RwLock::new(Broker {
            meta: Metadata::new(),
            queue_actors: HashMap::new(),
            meta_wal: Some(MetaWal::new(data_dir.meta_wal())),
            data_dir: Some(data_dir),
            raft: None,
            quorum_registry: crate::node_rpc::new_quorum_registry(),
        })))
    }

    pub fn data_dir(&self) -> Option<&DataDir> {
        self.data_dir.as_ref()
    }
    pub fn meta_wal(&self) -> Option<&MetaWal> {
        self.meta_wal.as_ref()
    }

    /// Batch-fsync the WAL (P9 periodic sync).
    pub fn sync_wal(&self) -> std::io::Result<()> {
        if let Some(wal) = &self.meta_wal {
            wal.sync()?;
        }
        Ok(())
    }

    /// Declare an exchange (client-driven): apply in-memory + append to the WAL
    /// if durable. Recovery uses [`Broker::apply_exchange`] (no WAL).
    pub fn declare_exchange(&mut self, exchange: Exchange) -> std::io::Result<()> {
        let durable = exchange.durable;
        let et = exchange.exchange_type;
        let name = exchange.name.clone();
        self.apply_exchange(exchange);
        if durable {
            if let Some(wal) = &self.meta_wal {
                wal.append(&crate::storage::MetaOp::DeclareExchange {
                    name,
                    exchange_type: et,
                    durable,
                })?;
            }
        }
        Ok(())
    }

    /// In-memory-only exchange declare (used by recovery replay).
    pub fn apply_exchange(&mut self, exchange: Exchange) {
        self.meta.declare_exchange(exchange);
    }

    /// In-memory-only exchange removal (recovery replay of DeleteExchange).
    pub fn remove_exchange(&mut self, name: &str) {
        self.meta.exchanges.remove(name);
        self.meta.bindings.remove(name);
    }

    /// Delete an exchange (client-driven): remove from metadata + bindings.
    /// If durable, persist DeleteExchange op. 对位 rabbit_exchange:delete.
    pub fn delete_exchange(&mut self, name: &str) -> std::io::Result<()> {
        self.meta.exchanges.remove(name);
        self.meta.bindings.remove(name);
        if let Some(wal) = &self.meta_wal {
            wal.append(&crate::storage::MetaOp::DeleteExchange {
                name: name.to_string(),
            })?;
        }
        Ok(())
    }

    /// Remove a single binding (client-driven QueueUnbind). 对位
    /// rabbit_db_binding:remove_binding.
    pub fn unbind(&mut self, queue: &str, exchange: &str, routing_key: &str) {
        if let Some(bindings) = self.meta.bindings.get_mut(exchange) {
            bindings.retain(|b| !(b.queue == queue && b.routing_key == routing_key));
        }
    }

    /// Register a queue's metadata and its live actor (client-driven): apply
    /// in-memory + append DeclareQueue if durable. Recovery uses
    /// [`Broker::apply_queue`].
    pub fn declare_queue(
        &mut self,
        meta: QueueMeta,
        actor: ActorRef<QueueMessage>,
    ) -> std::io::Result<()> {
        let name = meta.name.clone();
        let durable = meta.durable;
        let exclusive = meta.exclusive;
        let auto_delete = meta.auto_delete;
        self.apply_queue(meta, actor);
        if durable {
            if let Some(wal) = &self.meta_wal {
                wal.append(&crate::storage::MetaOp::DeclareQueue {
                    name,
                    durable,
                    exclusive,
                    auto_delete,
                })?;
            }
        }
        Ok(())
    }

    /// In-memory-only queue register (used by recovery).
    pub fn apply_queue(&mut self, meta: QueueMeta, actor: ActorRef<QueueMessage>) {
        let name = meta.name.clone();
        self.meta.declare_queue(meta);
        self.queue_actors.insert(name, actor);
    }

    /// In-memory-only queue removal (recovery replay of DeleteQueue). Stops the
    /// actor and drops metadata + the on-disk dir if present.
    pub fn remove_queue(&mut self, name: &str) {
        if let Some(actor) = self.queue_actors.remove(name) {
            actor.stop(None);
        }
        self.meta.queues.remove(name);
        for bindings in self.meta.bindings.values_mut() {
            bindings.retain(|b| b.queue != name);
        }
        if let Some(d) = &self.data_dir {
            let _ = std::fs::remove_dir_all(d.queue_dir(name));
        }
    }

    /// Bind a queue to an exchange (client-driven): apply in-memory + append if
    /// the exchange is durable. Recovery uses [`Broker::apply_bind`].
    pub fn bind(
        &mut self,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        arguments: amqp_codec::domain::FieldTable,
    ) -> std::io::Result<()> {
        let exchange_durable = self
            .meta
            .exchanges
            .get(exchange)
            .map(|e| e.durable)
            .unwrap_or(false);
        self.apply_bind(queue, exchange, routing_key, arguments.clone());
        if exchange_durable {
            if let Some(wal) = &self.meta_wal {
                wal.append(&crate::storage::MetaOp::Bind {
                    queue: queue.into(),
                    exchange: exchange.into(),
                    routing_key: routing_key.into(),
                    arguments,
                })?;
            }
        }
        Ok(())
    }

    /// In-memory-only bind (used by recovery).
    pub fn apply_bind(
        &mut self,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        arguments: amqp_codec::domain::FieldTable,
    ) {
        self.meta.bind(queue, exchange, routing_key, arguments);
    }

    /// Look up a queue's live actor by name.
    pub fn queue_actor(&self, name: &str) -> Option<ActorRef<QueueMessage>> {
        self.queue_actors.get(name).cloned()
    }

    /// Teardown a queue: stop its actor, drop it from the registries, and (for
    /// non-durable queues) remove its data directory. A `DeleteQueue` op is
    /// appended to the WAL so the queue is not recovered on restart. 对位:
    /// rabbit_amqqueue delete + rabbit_db_queue removal.
    pub fn delete_queue(&mut self, name: &str) -> std::io::Result<()> {
        if let Some(actor) = self.queue_actors.remove(name) {
            actor.stop(None);
        }
        let was_durable = self.meta.lookup_queue(name).map(|m| m.durable).unwrap_or(false);
        self.meta.queues.remove(name);
        // Drop bindings that reference this queue.
        for bindings in self.meta.bindings.values_mut() {
            bindings.retain(|b| b.queue != name);
        }
        if let Some(wal) = &self.meta_wal {
            wal.append(&crate::storage::MetaOp::DeleteQueue {
                name: name.to_string(),
            })?;
        }
        if !was_durable {
            if let Some(d) = &self.data_dir {
                let _ = std::fs::remove_dir_all(d.queue_dir(name));
            }
        }
        Ok(())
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

    /// Test helper: exchange-type accessor for assertions.
    #[doc(hidden)]
    pub fn exchange_type(&self, name: &str) -> Option<ExchangeType> {
        self.meta.exchanges.get(name).map(|e| e.exchange_type)
    }
}
