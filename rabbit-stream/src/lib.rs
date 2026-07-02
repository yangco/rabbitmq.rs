//! Stream queue: Raft-replicated append-only log state machine.
//!
//! 对位: deps/rabbitmq_stream/src/rabbit_stream.erl + osiris (the per-stream
//! append-only log writer). Records are addressed by offset, retained (not
//! deleted on ack), and may be replayed. Retention advances a monotonic
//! `first_offset`; publishers dedup by `(publisher, publishing_id)`.

pub mod filter;
pub mod raft_node;
pub mod state;
pub mod storage;
pub mod types;

pub use raft_node::StreamRaft;
pub use types::*;
