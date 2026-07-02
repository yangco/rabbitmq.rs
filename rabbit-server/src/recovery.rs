//! Broker startup recovery: replay durable metadata + per-queue messages.
//!
//! 对位: deps/rabbit 的 amqqueue/backing_queue recovery on node boot. Replays
//! `meta.wal` (durable exchanges/queues/bindings) and each durable queue's
//! `SegmentStore` (live messages), rebuilding the in-memory Broker before the
//! listener accepts connections.
//!
//! Async because recovered `Queue` actors must spawn on the main tokio runtime
//! (a temporary runtime would be torn down and kill them).

use rabbit_core::metadata::Exchange;
use tracing::{info, warn};

use crate::broker::{Broker, SharedBroker};
use crate::storage::{DataDir, MetaOp, MetaWal};

/// Recover durable state into a fresh shared broker. Idempotent on an empty
/// data dir (returns an in-memory-empty broker).
pub async fn recover(data_dir: DataDir) -> std::io::Result<SharedBroker> {
    let broker = Broker::shared_with_data(data_dir.clone())?;
    recover_into(&broker, &data_dir).await?;
    Ok(broker)
}

/// Apply the data dir's recorded durable state to an existing broker.
pub async fn recover_into(broker: &SharedBroker, data_dir: &DataDir) -> std::io::Result<()> {
    let wal = MetaWal::new(data_dir.meta_wal());
    let ops = match wal.replay() {
        Ok(ops) => ops,
        Err(e) => {
            warn!(error = ?e, "meta.wal replay failed; starting with empty metadata");
            return Ok(());
        }
    };

    for op in ops {
        match op {
            MetaOp::DeclareExchange {
                name,
                exchange_type,
                durable,
            } => {
                broker.write().unwrap().apply_exchange(Exchange {
                    name,
                    exchange_type,
                    durable,
                });
            }
            MetaOp::DeleteExchange { name } => {
                broker.write().unwrap().remove_exchange(&name);
            }
            MetaOp::DeclareQueue {
                name,
                durable: _,
                exclusive: _,
                auto_delete: _,
            } => {
                // Quorum is the only queue type. A quorum queue leaves a
                // `<data>/quorum/<name>/` dir (created by QuorumStore::open on
                // first boot); reopen it to recover its disk-backed SM.
                if data_dir.quorum_dir(&name).exists() {
                    let node_id = std::env::var("RABBITMQ_RS_NODE_ID")
                        .ok()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(1);
                    let addr = std::env::var("RABBITMQ_RS_RAFT_ADDR")
                        .unwrap_or_else(|_| "127.0.0.1:0".into());
                    if let Err(e) =
                        Broker::spawn_quorum_actor(broker.clone(), &name, node_id, addr).await
                    {
                        warn!(error = %e, queue = %name, "quorum queue recovery failed");
                    }
                }
            }
            MetaOp::DeleteQueue { name } => {
                // A durable queue that was deleted: stop it + drop its dir.
                broker.write().unwrap().remove_queue(&name);
            }
            MetaOp::Bind {
                queue,
                exchange,
                routing_key,
                arguments,
            } => {
                broker
                    .write()
                    .unwrap()
                    .apply_bind(&queue, &exchange, &routing_key, arguments);
            }
        }
    }
    let n_queues = broker.read().unwrap().queue_actors.len();

    // Reopen streams from disk: scan <data>/stream/<name>/ dirs (created by
    // StreamStore::open on first boot) and ensure each has a local StreamRaft.
    // On restart the store reloads its log from store.json.
    let (stream_root, registry) = {
        let b = broker.read().unwrap();
        let root = b.data_dir().map(|d| d.root.join("stream"));
        (root, b.stream_registry.clone())
    };
    if let Some(root) = stream_root {
        if let Ok(entries) = std::fs::read_dir(&root) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    crate::stream::ensure_stream(name, broker, &registry).await;
                }
            }
        }
    }

    let n_streams = registry.read().await.len();
    info!(recovered_queues = n_queues, recovered_streams = n_streams, "recovery complete");
    Ok(())
}
