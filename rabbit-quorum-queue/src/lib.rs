//! Quorum queue: Raft-replicated FIFO / strict-priority queue state machine.
//! 对位: deps/rabbit/src/rabbit_fifo.erl + rabbit_fifo_pq.erl.

pub mod priority;
pub mod raft_node;
pub mod state;
pub mod storage;
pub mod types;

pub use raft_node::QuorumRaft;
pub use storage::{QuorumStore, QuorumTypeConfig};
pub use types::*;
