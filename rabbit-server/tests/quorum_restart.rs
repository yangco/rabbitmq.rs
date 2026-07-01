//! Cross-restart recovery: a quorum queue's messages survive a broker restart
//! because the SM is disk-backed (`<data>/quorum/<queue>/store.json`).
//!
//! Session 1: spawn the quorum actor, publish a message, let it raft-apply +
//! persist, then drop the broker. Session 2: `recover()` reopens the data dir;
//! recovery detects the quorum dir and re-spawns the actor, whose store
//! reloads the persisted SM. The message is still there.

use amqp_codec::ContentMessage;
use bytes::Bytes;
use rabbit_server::broker::Broker;
use rabbit_server::queue::QueueMessage;
use rabbit_server::recovery::recover;
use rabbit_server::storage::DataDir;
use std::time::Duration;

async fn wait_for_actor(broker: &rabbit_server::broker::SharedBroker, name: &str) -> bool {
    for _ in 0..100 {
        if broker.read().unwrap().queue_actors.contains_key(name) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}

async fn stats_len(broker: &rabbit_server::broker::SharedBroker, name: &str) -> Option<usize> {
    let actor = broker.read().unwrap().queue_actors.get(name).cloned()?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    actor
        .send_message(QueueMessage::StatsQuery { reply: tx })
        .ok()?;
    rx.await.ok().map(|s| s.len)
}

#[tokio::test]
async fn quorum_queue_survives_broker_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = DataDir::new(tmp.path().to_path_buf());

    // --- Session 1: declare the quorum queue + publish one message. ---
    let broker = Broker::shared_with_data(data_dir.clone()).unwrap();
    Broker::spawn_quorum_actor(broker.clone(), "q", 1, "127.0.0.1:0".into())
        .await
        .unwrap();
    assert!(wait_for_actor(&broker, "q").await, "actor spawned");
    // Record the declaration in meta.wal so recovery (session 2) sees the
    // queue. (spawn_quorum_actor registers in-memory only; the channel's real
    // declare path is what writes the WAL.)
    {
        let actor = broker.read().unwrap().queue_actors.get("q").cloned().unwrap();
        broker.write().unwrap().declare_queue(
            rabbit_core::metadata::QueueMeta {
                name: "q".into(),
                durable: true,
                exclusive: false,
                auto_delete: false,
            },
            actor,
        ).unwrap();
    }

    // Wait for the raft to elect (single-node) so the publish commits.
    for _ in 0..100 {
        if stats_len(&broker, "q").await.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let actor = broker.read().unwrap().queue_actors.get("q").cloned().unwrap();
    let _ = actor
        .send_message(QueueMessage::Publish {
            exchange: "".into(),
            routing_key: "q".into(),
            message: ContentMessage { properties: Default::default(), body: Bytes::from_static(b"hello") },
            confirm: None,
        });
    // Wait for the publish to raft-apply + persist.
    for _ in 0..100 {
        if stats_len(&broker, "q").await == Some(1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(stats_len(&broker, "q").await, Some(1), "publish should land before restart");
    // Stop the actor + drop the broker (simulates process exit; the store is flushed).
    broker.read().unwrap().queue_actors.get("q").cloned().unwrap().stop(None);
    drop(broker);

    // --- Session 2: recover. Recovery sees <data>/quorum/q/ → reopens it. ---
    let broker2 = recover(data_dir).await.unwrap();
    assert!(wait_for_actor(&broker2, "q").await, "quorum actor re-spawned on recovery");
    // The persisted message survives.
    assert_eq!(
        stats_len(&broker2, "q").await,
        Some(1),
        "quorum message must survive broker restart"
    );
}
