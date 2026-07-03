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
    /// Process-wide registry of per-stream Raft handles (StreamRaft). The stream
    /// protocol handler reads/submits through this; inbound RPCs dispatch via
    /// `serve_node_rpc`.
    pub stream_registry: crate::node_rpc::StreamRegistry,
    /// Process-wide single-active-consumer groups for streams.
    pub stream_groups: crate::node_rpc::StreamGroups,
    /// Metadata Raft store (cluster mode). The reconciliation loop reads
    /// applied queue metadata from it to spawn actors for queues declared on
    /// other nodes. None in standalone mode.
    pub khepri: Option<rabbit_cluster::KhepriStore>,
    /// Named + operator policies (in-memory this phase). Applied to matching
    /// queues/exchanges at declare time by the channel.
    pub policies: crate::policy::PolicyRegistry,
    /// Per-(vhost, user) configure/write/read grants. Canonical store for the
    /// channel's access checks + the management API. An `Arc<RwLock<..>>` so
    /// the check takes this lock, not the broker lock.
    pub permissions: crate::auth_store::SharedPermissionStore,
    /// Plugin-style runtime parameters (in-memory). Stored for API parity; no
    /// plugin consumes them yet.
    pub parameters: crate::policy::ParameterStore,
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
            stream_registry: crate::node_rpc::new_stream_registry(),
            stream_groups: crate::node_rpc::new_stream_groups(),
            khepri: None,
            policies: crate::policy::new_policy_registry(),
            parameters: crate::policy::new_parameter_store(),
            permissions: crate::auth_store::default_permissions(),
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
        // Quorum queues create their own per-queue dirs via QuorumStore::open.
        Ok(Arc::new(RwLock::new(Broker {
            meta: Metadata::new(),
            queue_actors: HashMap::new(),
            meta_wal: Some(MetaWal::new(data_dir.meta_wal())),
            data_dir: Some(data_dir),
            raft: None,
            quorum_registry: crate::node_rpc::new_quorum_registry(),
            stream_registry: crate::node_rpc::new_stream_registry(),
            stream_groups: crate::node_rpc::new_stream_groups(),
            khepri: None,
            policies: crate::policy::new_policy_registry(),
            parameters: crate::policy::new_parameter_store(),
            permissions: crate::auth_store::default_permissions(),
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

    /// Spawn a `QuorumQueue` actor for `name` (cluster reconciliation path for
    /// queues declared on another node). Mirrors the channel's quorum spawn,
    /// minus the policy (it arrives via the replicated SM) and UpdateConfig
    /// (this node is a follower/late joiner — the config already lives in the
    /// raft log). Returns Err if the actor fails to spawn. The caller must not
    /// hold a broker write lock across the spawn.
    pub async fn spawn_quorum_actor(
        shared: SharedBroker,
        name: &str,
        node_id: u64,
        addr: String,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let registry = shared.read().unwrap().quorum_registry.clone();
        let actor = ractor::Actor::spawn(
            None,
            crate::quorum::QuorumQueue,
            crate::quorum::QuorumQueueArgs {
                name: name.to_string(),
                broker: shared.clone(),
                policy: Default::default(), // arrives via the replicated SM
                node_id,
                addr,
                registry,
            },
        )
        .await?
        .0;
        shared.write().unwrap().apply_queue(
            QueueMeta { name: name.to_string(), durable: true, exclusive: false, auto_delete: false },
            actor,
        );
        Ok(())
    }

    /// Reconcile `queue_actors` with the replicated metadata: for every queue
    /// in the applied metadata that has no local actor AND is type "quorum",
    /// spawn a quorum actor. Called periodically by the reconciliation task.
    /// Classic queues are not reconciled here (they live on their primary node
    /// only; multi-node classic is out of scope).
    pub async fn reconcile_quorum_queues(
        shared: &SharedBroker,
        node_id: u64,
        addr: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(store) = shared.read().unwrap().khepri.clone() else {
            return Ok(());
        };
        let types = store.get_queue_types().await;
        let to_spawn: Vec<String> = {
            let b = shared.read().unwrap();
            types
                .into_iter()
                .filter(|(name, qt)| qt == "quorum" && !b.queue_actors.contains_key(name))
                .map(|(name, _)| name)
                .collect()
        };
        for name in to_spawn {
            if let Err(e) = Self::spawn_quorum_actor(shared.clone(), &name, node_id, addr.to_string()).await {
                tracing::warn!(error = %e, queue = %name, "quorum reconciliation spawn failed");
            }
        }
        Ok(())
    }

    /// Reconcile `stream_registry` with the replicated metadata: for every
    /// stream declared via the metadata raft that has no local raft handle,
    /// spawn one (mirror of `reconcile_quorum_queues`). Called by the stream
    /// reconciliation task.
    pub async fn reconcile_streams(shared: &SharedBroker) {
        let (store, registry) = {
            let b = shared.read().unwrap();
            (b.khepri.clone(), b.stream_registry.clone())
        };
        let Some(store) = store else { return; };
        let streams = store.get_streams().await;
        let to_ensure: Vec<String> = {
            let reg = registry.read().await;
            streams.keys().filter(|name| !reg.contains_key(*name)).cloned().collect()
        };
        for name in to_ensure {
            crate::stream::ensure_stream(&name, shared, &registry).await;
        }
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
            let _ = std::fs::remove_dir_all(d.quorum_dir(name));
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

    /// Declare + spawn a quorum queue, mirroring the channel's declare path.
    /// Shared by the AMQP channel (`queue.declare`) and the management API
    /// (`PUT /api/queues/:vhost/:name`). Resolves the effective named/operator
    /// policy from the registry, spawns the `QuorumQueue` actor, optionally
    /// replicates the declaration via the metadata raft, and registers the
    /// metadata + actor. Caller must not hold a broker write lock across the
    /// spawn.
    pub async fn declare_quorum_queue(
        shared: SharedBroker,
        name: &str,
        durable: bool,
        auto_delete: bool,
        arguments: amqp_codec::domain::FieldTable,
        raft: Option<&rabbit_cluster::Raft>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Idempotent: a re-declare of an existing queue is a no-op (对位
        // rabbit_amqqueue idempotent declare).
        if shared.read().unwrap().queue_actor(name).is_some() {
            return Ok(());
        }
        // Resolve effective policy + parse into a QueuePolicy.
        let policy = {
            let policies = shared.read().unwrap().policies.clone();
            let eff = crate::policy::effective_definition(
                &policies, "/", name, crate::policy::ApplyTo::Queues,
            );
            let merged = crate::policy::merge_into_args(&arguments, &eff);
            crate::queue_policy::QueuePolicy::parse(&merged)
        };
        let node_id = std::env::var("RABBITMQ_RS_NODE_ID")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(1);
        let addr = std::env::var("RABBITMQ_RS_RAFT_ADDR")
            .unwrap_or_else(|_| "127.0.0.1:0".into());
        let registry = shared.read().unwrap().quorum_registry.clone();
        let (queue_ref, _handle) = ractor::Actor::spawn(
            None,
            crate::quorum::QuorumQueue,
            crate::quorum::QuorumQueueArgs {
                name: name.to_string(),
                broker: shared.clone(),
                policy,
                node_id,
                addr,
                registry,
            },
        )
        .await?;
        if let Some(raft) = raft {
            let _ = raft
                .client_write(rabbit_cluster::KhepriOp::DeclareQueue {
                    name: name.to_string(),
                    durable,
                    exclusive: false,
                    auto_delete,
                    primary_node: 0,
                    queue_type: "quorum".to_string(),
                })
                .await;
        }
        shared.write().unwrap().declare_queue(
            QueueMeta {
                name: name.to_string(),
                durable,
                exclusive: false,
                auto_delete,
            },
            queue_ref,
        )?;
        Ok(())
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
                let _ = std::fs::remove_dir_all(d.quorum_dir(name));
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
