//! Classic queue persistence: segmented message store + queue index.
//!
//! 对位: deps/rabbit 的 rabbit_backing_queue.erl (trait),
//! rabbit_classic_queue_store_v2.erl (message store),
//! rabbit_classic_queue_index_v2.erl (queue index).
//!
//! Strategy A: faithful port — segmented append-only message store files plus
//! a per-queue index tracking message positions and ack state.

#![allow(dead_code)]

/// Pluggable queue storage interface.
///
/// 对位: rabbit_backing_queue.erl.
pub trait BackingQueue: Send + Sync {
    type MsgId;

    fn publish(&mut self, msg_id: Self::MsgId, persistent: bool) -> std::io::Result<()>;
    fn ack(&mut self, msg_id: Self::MsgId) -> std::io::Result<()>;
}
