//! Cluster support: leader-follower metadata replication + queue location.
//!
//! 对位: deps/rabbit 的 ra (Raft engine) + Khepri (metadata store) +
//! rabbitmq_peer_discovery. P11 implements a simplified leader-follower model:
//! the leader accepts metadata writes and replicates them to followers via a
//! TCP append log. Upgrading to full Raft (openraft) is a later hardening.
//!
//! **Cluster model:**
//! - Nodes discover each other via config seeds (`RABBITMQ_RS_CLUSTER_SEEDS`).
//! - The node with the lowest ID that can reach a majority becomes the leader.
//! - Metadata writes go to the leader → WAL append → replicate to followers.
//! - Followers apply replicated entries to their local Metadata.
//! - Queue primary location is tracked in the replicated state.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use rabbit_core::metadata::{Exchange, Metadata, QueueMeta};
use rabbitmq_common::ExchangeType;
use serde::{Deserialize, Serialize};
use tracing::info;

/// Node identifier (u64, assigned at cluster join).
pub type NodeId = u64;

/// Network address of a cluster node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeAddr {
    pub node_id: NodeId,
    pub cluster_addr: String, // "host:port"
}

/// A metadata mutation request — what gets replicated through the cluster.
///
/// Fields use simple types (String/bool) to avoid serde on FieldTable.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum MetaRequest {
    DeclareExchange {
        name: String,
        exchange_type: String,
        durable: bool,
    },
    DeleteExchange {
        name: String,
    },
    DeclareQueue {
        name: String,
        durable: bool,
        exclusive: bool,
        auto_delete: bool,
        primary_node: NodeId,
    },
    DeleteQueue {
        name: String,
    },
    Bind {
        queue: String,
        exchange: String,
        routing_key: String,
    },
    Unbind {
        queue: String,
        exchange: String,
        routing_key: String,
    },
}

/// Response to a metadata request.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetaResponse {
    pub ok: bool,
}

/// The replicated metadata state machine.
///
/// 对位 Khepri: a replicated tree store. Here it's a simple in-memory Metadata
/// + queue primary-node mapping.
#[derive(Debug, Default)]
pub struct ClusterState {
    /// The replicated broker metadata.
    pub meta: Metadata,
    /// Queue name → primary node (which node hosts the queue actor).
    pub queue_primaries: BTreeMap<String, NodeId>,
}

impl ClusterState {
    /// Apply a metadata request to the in-memory state.
    pub fn apply(&mut self, req: &MetaRequest) -> MetaResponse {
        match req {
            MetaRequest::DeclareExchange { name, exchange_type, durable } => {
                let et = parse_exchange_type(exchange_type);
                self.meta.declare_exchange(Exchange {
                    name: name.clone(),
                    exchange_type: et,
                    durable: *durable,
                });
                MetaResponse { ok: true }
            }
            MetaRequest::DeleteExchange { name } => {
                self.meta.exchanges.remove(name);
                self.meta.bindings.remove(name);
                MetaResponse { ok: true }
            }
            MetaRequest::DeclareQueue { name, durable, exclusive, auto_delete, primary_node } => {
                self.meta.declare_queue(QueueMeta {
                    name: name.clone(),
                    durable: *durable,
                    exclusive: *exclusive,
                    auto_delete: *auto_delete,
                });
                self.queue_primaries.insert(name.clone(), *primary_node);
                MetaResponse { ok: true }
            }
            MetaRequest::DeleteQueue { name } => {
                self.meta.queues.remove(name);
                self.queue_primaries.remove(name);
                for binds in self.meta.bindings.values_mut() {
                    binds.retain(|b| b.queue != *name);
                }
                MetaResponse { ok: true }
            }
            MetaRequest::Bind { queue, exchange, routing_key } => {
                self.meta.bind(queue, exchange, routing_key, amqp_codec::domain::FieldTable::new());
                MetaResponse { ok: true }
            }
            MetaRequest::Unbind { queue, exchange, routing_key } => {
                if let Some(binds) = self.meta.bindings.get_mut(exchange) {
                    binds.retain(|b| !(b.queue == *queue && b.routing_key == *routing_key));
                }
                MetaResponse { ok: true }
            }
        }
    }
}

/// Shared cluster state (Arc<RwLock> for concurrent access).
pub type SharedClusterState = Arc<tokio::sync::RwLock<ClusterState>>;

/// Create a fresh shared cluster state.
pub fn new_state() -> SharedClusterState {
    Arc::new(tokio::sync::RwLock::new(ClusterState::default()))
}

fn parse_exchange_type(s: &str) -> ExchangeType {
    match s {
        "fanout" => ExchangeType::Fanout,
        "topic" => ExchangeType::Topic,
        "headers" => ExchangeType::Headers,
        _ => ExchangeType::Direct,
    }
}

/// Cluster node role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    /// Accepts metadata writes and replicates to followers.
    Leader,
    /// Forwards metadata writes to the leader; applies replicated entries.
    Follower,
    /// Standalone (no cluster configured — single-node mode).
    Standalone,
}

/// Cluster configuration parsed from environment.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    /// This node's ID (0 for single-node/standalone).
    pub node_id: NodeId,
    /// Known peer addresses (excluding self).
    pub peers: Vec<NodeAddr>,
    /// Cluster bind address for inter-node communication.
    pub cluster_bind: String,
    /// This node's role.
    pub role: NodeRole,
}

impl ClusterConfig {
    /// Parse from environment variables.
    ///
    /// - `RABBITMQ_RS_NODE_ID`: this node's ID (default 0 = standalone).
    /// - `RABBITMQ_RS_CLUSTER_BIND`: cluster TCP bind (default "0.0.0.0:5673").
    /// - `RABBITMQ_RS_CLUSTER_SEEDS`: comma-separated "node_id@host:port".
    pub fn from_env() -> Self {
        let node_id: NodeId = std::env::var("RABBITMQ_RS_NODE_ID")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let cluster_bind = std::env::var("RABBITMQ_RS_CLUSTER_BIND")
            .unwrap_or_else(|_| "0.0.0.0:5673".to_string());
        let seeds = std::env::var("RABBITMQ_RS_CLUSTER_SEEDS").unwrap_or_default();
        let peers: Vec<NodeAddr> = seeds
            .split(',')
            .filter(|s| !s.trim().is_empty())
            .filter_map(|s| {
                let s = s.trim();
                let (id_str, addr) = s.split_once('@')?;
                Some(NodeAddr {
                    node_id: id_str.parse().ok()?,
                    cluster_addr: addr.to_string(),
                })
            })
            .filter(|p| p.node_id != node_id)
            .collect();
        let role = if peers.is_empty() && node_id == 0 {
            NodeRole::Standalone
        } else {
            // Simplified: lowest node_id becomes leader.
            if node_id == 0 || peers.iter().all(|p| p.node_id > node_id) {
                NodeRole::Leader
            } else {
                NodeRole::Follower
            }
        };
        info!(node_id, role = ?role, peers = peers.len(), "cluster config");
        ClusterConfig {
            node_id,
            peers,
            cluster_bind,
            role,
        }
    }
}

/// A replicated metadata WAL (write-ahead log) for leader→follower replication.
///
/// Each entry is a serialized `MetaRequest`. The leader appends, followers
/// fetch and apply.
pub struct ReplicationLog {
    entries: Vec<MetaRequest>,
}

impl Default for ReplicationLog {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl ReplicationLog {
    pub fn append(&mut self, req: MetaRequest) -> usize {
        self.entries.push(req);
        self.entries.len() - 1 // return the log index
    }

    pub fn entries_after(&self, index: usize) -> &[MetaRequest] {
        if index >= self.entries.len() {
            &[]
        } else {
            &self.entries[index..]
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_declare_exchange_creates_it() {
        let mut sm = ClusterState::default();
        sm.apply(&MetaRequest::DeclareExchange {
            name: "ex".into(),
            exchange_type: "direct".into(),
            durable: true,
        });
        assert!(sm.meta.exchanges.contains_key("ex"));
    }

    #[test]
    fn apply_declare_queue_records_primary() {
        let mut sm = ClusterState::default();
        sm.apply(&MetaRequest::DeclareQueue {
            name: "q".into(),
            durable: true,
            exclusive: false,
            auto_delete: false,
            primary_node: 1,
        });
        assert!(sm.meta.queues.contains_key("q"));
        assert_eq!(sm.queue_primaries.get("q"), Some(&1));
    }

    #[test]
    fn apply_bind_and_unbind() {
        let mut sm = ClusterState::default();
        sm.apply(&MetaRequest::DeclareExchange {
            name: "x".into(), exchange_type: "direct".into(), durable: false,
        });
        sm.apply(&MetaRequest::DeclareQueue {
            name: "q".into(), durable: false, exclusive: false, auto_delete: false, primary_node: 1,
        });
        sm.apply(&MetaRequest::Bind {
            queue: "q".into(), exchange: "x".into(), routing_key: "rk".into(),
        });
        assert_eq!(sm.meta.bindings.get("x").unwrap().len(), 1);
        assert_eq!(sm.meta.route("x", "rk"), vec!["q".to_string()]);
        sm.apply(&MetaRequest::Unbind {
            queue: "q".into(), exchange: "x".into(), routing_key: "rk".into(),
        });
        assert!(sm.meta.bindings.get("x").unwrap().is_empty());
    }

    #[test]
    fn replication_log_append_and_fetch() {
        let mut log = ReplicationLog::default();
        let i0 = log.append(MetaRequest::DeleteExchange { name: "a".into() });
        let i1 = log.append(MetaRequest::DeleteExchange { name: "b".into() });
        assert_eq!(i0, 0);
        assert_eq!(i1, 1);
        assert_eq!(log.entries_after(1).len(), 1);
        assert_eq!(log.entries_after(2).len(), 0);
    }

    #[test]
    fn cluster_config_standalone_default() {
        std::env::remove_var("RABBITMQ_RS_NODE_ID");
        std::env::remove_var("RABBITMQ_RS_CLUSTER_SEEDS");
        let cfg = ClusterConfig::from_env();
        assert_eq!(cfg.role, NodeRole::Standalone);
        assert!(cfg.peers.is_empty());
    }
}
