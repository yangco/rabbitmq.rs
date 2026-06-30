//! Quorum queue: Raft-replicated FIFO / strict-priority queue state machine.
//! 对位: deps/rabbit/src/rabbit_fifo.erl + rabbit_fifo_pq.erl.

pub mod priority;
pub mod state;
pub mod storage;
pub mod types;
// pub mod raft_node; // Task 4.x

pub use storage::{QuorumRaft, QuorumStore, QuorumTypeConfig};
pub use types::*;
