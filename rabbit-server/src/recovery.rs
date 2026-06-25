//! Broker startup recovery: replay durable metadata + per-queue messages.
//!
//! 对位: deps/rabbit 的 amqqueue/backing_queue recovery on node boot. Replays
//! `meta.wal` (durable exchanges/queues/bindings) and each durable queue's
//! `SegmentStore` (live messages), rebuilding the in-memory Broker before the
//! listener accepts connections.
//!
//! Async because recovered `Queue` actors must spawn on the main tokio runtime
//! (a temporary runtime would be torn down and kill them).

use rabbit_core::metadata::{Exchange, QueueMeta};
use ractor::Actor;
use tracing::{info, warn};

use crate::broker::{Broker, SharedBroker};
use crate::queue::{Queue, QueueArgs};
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
                if let Err(e) = broker.write().unwrap().declare_exchange(Exchange {
                    name,
                    exchange_type,
                    durable,
                }) {
                    warn!(error = ?e, "re-declare_exchange during recovery failed");
                }
            }
            MetaOp::DeclareQueue {
                name,
                durable,
                exclusive,
                auto_delete,
            } => {
                if let Err(e) =
                    recover_queue(broker, data_dir, &name, durable, exclusive, auto_delete).await
                {
                    warn!(error = ?e, queue = %name, "queue recovery failed");
                }
            }
            MetaOp::Bind {
                queue,
                exchange,
                routing_key,
                arguments,
            } => {
                if let Err(e) = broker
                    .write()
                    .unwrap()
                    .bind(&queue, &exchange, &routing_key, arguments)
                {
                    warn!(error = ?e, "re-bind during recovery failed");
                }
            }
            MetaOp::DeleteExchange { .. } | MetaOp::DeleteQueue { .. } => {
                // Deletions are recorded but P4 leaves directory/WAL cleanup
                // as a follow-up; on replay they are no-ops (the entity was
                // never re-created). See plan scope cut.
            }
        }
    }
    let n_queues = broker.read().unwrap().queue_actors.len();
    info!(recovered_queues = n_queues, "recovery complete");
    Ok(())
}

/// Recover one durable queue: open its SegmentStore, re-enqueue live messages
/// into a fresh Queue actor (on the main runtime), register it.
async fn recover_queue(
    broker: &SharedBroker,
    data_dir: &DataDir,
    name: &str,
    durable: bool,
    exclusive: bool,
    auto_delete: bool,
) -> std::io::Result<()> {
    let dir = data_dir.queue_dir(name);
    let (backing, recovered): (
        Option<Box<dyn rabbit_queue_classic::BackingQueue>>,
        Vec<rabbit_queue_classic::RecoveredMessage>,
    ) = if durable {
        let (store, recovered) = rabbit_queue_classic::SegmentStore::open(dir)?;
        (Some(Box::new(store)), recovered)
    } else {
        (None, Vec::new())
    };
    let n = recovered.len();
    let (queue_ref, _handle) = Actor::spawn(
        None,
        Queue,
        QueueArgs {
            backing,
            recovered,
            name: name.to_string(),
            broker: broker.clone(),
            auto_delete,
        },
    )
    .await
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, format!("spawn queue: {e}")))?;
    if let Err(e) = broker.write().unwrap().declare_queue(
        QueueMeta {
            name: name.to_string(),
            durable,
            exclusive,
            auto_delete,
        },
        queue_ref,
    ) {
        warn!(error = ?e, "re-declare_queue during recovery failed");
    }
    info!(queue = %name, recovered_messages = n, "queue recovered");
    Ok(())
}
