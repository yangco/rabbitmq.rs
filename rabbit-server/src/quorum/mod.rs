//! Quorum queue host actor: a ractor `Actor<QueueMessage>` that wires the
//! quorum state machine (rabbit_quorum_queue) into the AMQP delivery pipeline.
//!
//! 对位: deps/rabbit/src/rabbit_amqqueue_process.erl quorum-mode branch +
//! rabbit_quorum_queue.erl. The actor reuses the classic `QueueMessage` enum
//! so the broker's `queue_actors` routing map is unchanged — a quorum queue
//! drops into the same slot a classic queue occupies.
//!
//! Status (Task 4.3): single-node integration. Publish / AddConsumer / Ack /
//! Nack / CancelConsumer / Delete / Purge round-trip through the raft SM.
//! basic.get is stubbed to empty (message_count 0) — the integration test
//! focuses on push delivery.

pub mod actor;

pub use actor::{QuorumQueue, QuorumQueueArgs, QuorumQueueState};

use crate::queue_policy::QueuePolicy;

/// Build a `rabbit_quorum_queue::QueueConfig` from a parsed `QueuePolicy`.
/// 对位: rabbit_quorum_queue's args → #qconfig record translation. Only the
/// fields the SM consumes are mapped (TTL / priority / delivery_limit / DLX).
pub(crate) fn config_from_policy(policy: &QueuePolicy) -> rabbit_quorum_queue::QueueConfig {
    rabbit_quorum_queue::QueueConfig {
        max_priority: policy.max_priority,
        message_ttl: policy.message_ttl,
        delivery_limit: policy.delivery_limit,
        dlx_exchange: policy.dlx_exchange.clone(),
        dlx_routing_key: policy.dlx_routing_key.clone(),
        delivery_backoff_ms: None, // disabled by default; host can set via UpdateConfig
    }
}
