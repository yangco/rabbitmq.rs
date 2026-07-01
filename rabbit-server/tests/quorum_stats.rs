//! Task 6.2: `QuorumQueue` stats query exposes per-priority counts.
//!
//! Spawns a single-node `QuorumQueue` actor directly (no AMQP/HTTP harness),
//! publishes at two priorities, and asserts `QueueMessage::StatsQuery` returns
//! the SM's `priority_lengths`. This validates the actor → raft `QueryStats` →
//! management-shaped reply wiring (the HTTP `/api/queues/:name/stats` endpoint
//! in `management.rs` is a thin wrapper over this same message).

use amqp_codec::generated::BasicProperties;
use amqp_codec::ContentMessage;
use bytes::Bytes;
use ractor::Actor;
use rabbit_server::broker::Broker;
use rabbit_server::node_rpc::new_quorum_registry;
use rabbit_server::queue::QueueMessage;
use rabbit_server::queue_policy::{QueuePolicy, QueueType};
use rabbit_server::quorum::{QuorumQueue, QuorumQueueArgs};
use std::time::Duration;

#[allow(clippy::field_reassign_with_default)]
fn mk_msg(priority: Option<u8>) -> ContentMessage {
    let mut p = BasicProperties::default();
    p.priority = priority;
    ContentMessage { properties: p, body: Bytes::from_static(b"hi") }
}

#[tokio::test]
async fn quorum_stats_query_returns_priority_lengths() {
    let broker = Broker::shared();
    let policy = QueuePolicy {
        queue_type: QueueType::Quorum,
        max_priority: Some(9),
        ..Default::default()
    };
    let (q, _handle) = Actor::spawn(
        None,
        QuorumQueue,
        QuorumQueueArgs {
            name: "q".to_string(),
            broker: broker.clone(),
            policy,
            node_id: 1,
            addr: "127.0.0.1:0".to_string(),
            registry: new_quorum_registry(),
        },
    )
    .await
    .expect("spawn quorum actor");

    // Publish 2 at priority 5, 1 at priority 1 (no publisher confirms).
    for _ in 0..2 {
        let _ = q.send_message(QueueMessage::Publish {
            exchange: "".into(),
            routing_key: "q".into(),
            message: mk_msg(Some(5)),
            confirm: None,
        });
    }
    let _ = q.send_message(QueueMessage::Publish {
        exchange: "".into(),
        routing_key: "q".into(),
        message: mk_msg(Some(1)),
        confirm: None,
    });

    // Poll stats until the three enqueues replicate through the raft SM.
    let mut stats = None;
    for _ in 0..50 {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if q.send_message(QueueMessage::StatsQuery { reply: tx }).is_err() {
            break;
        }
        if let Ok(s) = rx.await {
            if s.len == 3 {
                stats = Some(s);
                break;
            }
            stats = Some(s);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stats = stats.expect("stats reply");
    assert_eq!(stats.len, 3, "total depth should be 3, got {}", stats.len);
    let pl: std::collections::HashMap<u8, usize> = stats.priority_lengths.into_iter().collect();
    assert_eq!(pl.get(&5).copied(), Some(2), "two messages at priority 5");
    assert_eq!(pl.get(&1).copied(), Some(1), "one message at priority 1");
}
