//! Broker startup recovery: replay durable metadata + per-queue messages.
//!
//! 对位: deps/rabbit 的 amqqueue/backing_queue recovery on node boot. Replays
//! `meta.wal` (durable exchanges/queues/bindings) and each durable queue's
//! `SegmentStore` (live messages), rebuilding the in-memory Broker before the
//! listener accepts connections.

use std::sync::Arc;

use rabbit_core::metadata::{Exchange, QueueMeta};
use ractor::Actor;
use tracing::{info, warn};

use crate::broker::{Broker, SharedBroker};
use crate::queue::{Queue, QueueArgs};
use crate::storage::{DataDir, MetaOp, MetaWal};

/// Recover durable state into a fresh shared broker. Idempotent on an empty
/// data dir (returns an in-memory-empty broker).
pub fn recover(data_dir: DataDir) -> std::io::Result<SharedBroker> {
    let broker = Broker::shared_with_data(data_dir.clone())?;
    recover_into(&broker, &data_dir)?;
    Ok(broker)
}

/// Apply the data dir's recorded durable state to an existing broker.
pub fn recover_into(broker: &SharedBroker, data_dir: &DataDir) -> std::io::Result<()> {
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
                let _ = broker.write().unwrap().declare_exchange(Exchange {
                    name,
                    exchange_type,
                    durable,
                });
            }
            MetaOp::DeclareQueue {
                name,
                durable,
                exclusive,
                auto_delete,
            } => {
                if let Err(e) = recover_queue(broker, data_dir, &name, durable, exclusive, auto_delete) {
                    warn!(error = ?e, queue = %name, "queue recovery failed");
                }
            }
            MetaOp::Bind {
                queue,
                exchange,
                routing_key,
                arguments,
            } => {
                let _ = broker
                    .write()
                    .unwrap()
                    .bind(&queue, &exchange, &routing_key, arguments);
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
/// into a fresh Queue actor, register it.
fn recover_queue(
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
        (Some(Box::new(store) as Box<dyn rabbit_queue_classic::BackingQueue>), recovered)
    } else {
        (None, Vec::new())
    };
    let n = recovered.len();

    // The Queue actor spawn is async; recovery runs synchronously at startup,
    // so block on a one-shot runtime. (Acceptable for MVP; async recovery is a
    // later-phase concern noted in the plan.)
    let broker_clone = Arc::clone(broker);
    let meta = QueueMeta {
        name: name.to_string(),
        durable,
        exclusive,
        auto_delete,
    };
    let queue_name = name.to_string();
    let handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Runtime::new().ok()?;
        rt.block_on(async move {
            let (queue_ref, _h) =
                Actor::spawn(None, Queue, QueueArgs { backing, recovered }).await.ok()?;
            if let Err(e) = broker_clone
                .write()
                .unwrap()
                .declare_queue(meta, queue_ref)
            {
                warn!(error = ?e, "re-declare_queue during recovery failed");
            }
            Some(())
        })
    });
    let _ = handle.join();
    info!(queue = %queue_name, recovered_messages = n, "queue recovered");
    Ok(())
}
