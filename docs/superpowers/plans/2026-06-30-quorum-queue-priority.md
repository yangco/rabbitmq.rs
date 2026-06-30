# Quorum Queue + Strict Priority Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement a multi-node Raft-replicated Quorum Queue with strict priority semantics — per-priority message counts, priority-preserving requeue, and cross-priority message expiry.

**Architecture:** A new crate `rabbit-quorum-queue` holds the openraft state machine (`QuorumStateMachine`) with priority-bucket storage; each quorum queue runs its own Raft consensus group across all cluster nodes. The broker spawns a `QuorumQueue` actor (ractor) per `x-queue-type=quorum` declaration that translates AMQP ops into Raft commands. Every publish/ack/nack is a synchronous `raft.client_write`.

**Tech Stack:** Rust 2021, openraft 0.9.23 (`serde`, `storage-v2` features), ractor 0.15, tokio 1, bytes 1, tempfile 3 (dev). AMQP 0-9-1 via the existing `amqp-codec`.

**Spec:** `docs/superpowers/specs/2026-06-30-quorum-queue-priority-design.md` — read it before starting any task.

## Global Constraints

- Rust edition 2021, MSRV ≥ 1.80. Workspace resolver 2.
- Every ported module carries a `// 对位: <Erlang module>` citation comment.
- Comments and identifiers in English.
- Tests drive the design: write the failing test, implement, green, commit (atomic per-feature commits). End every task with a commit.
- AMQP 0-9-1 property-flags mapping is fixed — do NOT change `amqp-codec`'s `BasicProperties::encode/decode`.
- `rabbitmq-server/` (Erlang reference) is read-only; never modify.
- Max priority cap = **32**; `x-max-priority > 32` clamps to 32 with a `warn!` log.
- Bitmap: store `1 << (31 - priority)`; pop via `trailing_zeros()`.
- `delivery_count` increments ONLY on consumer-side `Return`; NOT on leader-change redelivery.
- Default delivery limit = **20**.

---

## File Structure

### New crate `rabbit-quorum-queue/`

| File | Responsibility |
|---|---|
| `Cargo.toml` | crate manifest; deps: openraft, serde, bytes, amqp-codec, rabbitmq-common, tokio, tracing |
| `src/lib.rs` | crate root, re-exports, `Msg`/`ConsumerId`/`EnqueuerId`/`MsgId` types |
| `src/types.rs` | `Msg`, `QuorumCommand`, `QuorumStateMachine`, `ConsumerState`, `QueueConfig` |
| `src/priority.rs` | `PriorityBuckets` — the `Vec<VecDeque>` + `u64` bitmap structure |
| `src/storage.rs` | openraft `RaftLogStorage` + `RaftStateMachine` impls (disk-backed via segment files) |
| `src/raft_node.rs` | `QuorumRaft` — wraps `openraft::Raft<...>`, bootstrap/join helpers, command submission |

### New `rabbit-server` modules

| File | Responsibility |
|---|---|
| `rabbit-server/src/quorum/actor.rs` | `QuorumQueue` ractor actor: AMQP→Raft command translation, consumer round-robin |
| `rabbit-server/src/quorum/mod.rs` | module root, spawn helper `spawn_quorum_queue(name, args, broker, raft)` |

### New `rabbit-ctl` binary

| File | Responsibility |
|---|---|
| `rabbit-ctl/Cargo.toml` | manifest; deps: reqwest (or clap+tokio TCP), serde_json |
| `rabbit-ctl/src/main.rs` | `join-cluster --target <addr>` CLI → `POST /cluster/join` |

### Modified existing files

| File | Change |
|---|---|
| `Cargo.toml` (workspace) | add `rabbit-quorum-queue` + `rabbit-ctl` to members |
| `rabbit-cluster/src/lib.rs` | delete stub `ClusterNetwork`; re-export real `ClusterTransport` from `network.rs` |
| `rabbit-server/src/broker.rs` | `declare_queue`: branch on `x-queue-type=quorum` → spawn quorum actor |
| `rabbit-server/src/queue_policy.rs` | add `queue_type: QueueType` (`Classic`/`Quorum`), `delivery_limit: Option<u32>` parsing |
| `rabbit-server/src/management.rs` | add `POST /cluster/join`; expose `priority_lengths` in `/queues/<name>` |
| `rabbit-server/src/channel.rs` | `redelivered` flag from queue actor (not hardcoded) |
| `rabbit-server/tests/quorum_priority.rs` | single-node integration test (new) |
| `rabbit-server/tests/quorum_cluster.rs` | 3-node kill-leader test (new) |

---

## Phase 1 — Wire the real Raft network (unblock multi-node)

The current `create_single_node` uses a stub network whose RPCs return `Unreachable`. Multi-node cannot work until the real `ClusterTransport` (`rabbit-cluster/src/network.rs`) is wired and proven with a 2-node round-trip.

### Task 1.1: Delete stub network, re-export real transport

**Files:**
- Modify: `rabbit-cluster/src/lib.rs` (the `ClusterNetwork`/`ClusterNetClient` block + `create_single_node` call site)
- Reference: `rabbit-cluster/src/network.rs` (already implements `ClusterTransport`)

**Interfaces:**
- Consumes: `ClusterTransport`, `ClusterClient` from `network.rs`
- Produces: `create_single_node` that builds `Raft` with `ClusterTransport::new(...)` instead of stub.

- [ ] **Step 1: Write failing test**

Create `rabbit-cluster/tests/two_node_metadata.rs`:
```rust
//! Verify the real ClusterTransport carries Raft RPCs between two nodes.
use rabbit_cluster::{create_single_node, MetaRequest};
use std::collections::BTreeMap;

#[tokio::test]
async fn two_nodes_replicate_metadata() {
    // Node 1 on a free port.
    let p1 = "127.0.0.1:19001".to_string();
    let (r1, _s1) = create_single_node(1, p1.clone()).await.unwrap();
    tokio::spawn(rabbit_cluster::network::serve_cluster_rpc(&p1, r1.clone()));

    // Node 2 on a free port.
    let p2 = "127.0.0.1:19002".to_string();
    let (r2, _s2) = create_single_node(2, p2.clone()).await.unwrap();
    tokio::spawn(rabbit_cluster::network::serve_cluster_rpc(&p2, r2.clone()));

    // Join node 2 into node 1's cluster.
    r2.add_learner(1, openraft::BasicNode { addr: p1.clone() }, true).await.unwrap();
    r2.change_membership({ let mut m = BTreeMap::new(); m.insert(1, openraft::Node::new(p1.clone())); m.insert(2, openraft::Node::new(p2.clone())); m }, true).await.unwrap();

    // Write on node 1.
    r1.client_write(MetaRequest::DeclareExchange { name: "ex1".into(), etype: rabbit_core::ExchangeType::Direct }).await.unwrap();
    // Give replication a moment.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // Node 2's state machine must see ex1.
    let sm2 = rabbit_cluster::snapshot_state(&r2).await;
    assert!(sm2.meta.exchanges.contains_key("ex1"), "metadata did not replicate to node 2");
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p rabbit-cluster --test two_node_metadata`
Expected: FAIL — either compile error (helper missing) or timeout/hang (RPCs unreachable via stub).

- [ ] **Step 3: Delete the stub and wire real transport**

In `rabbit-cluster/src/lib.rs`, remove the `ClusterNetwork` and `ClusterNetClient` structs entirely (the ones whose `append_entries`/`install_snapshot`/`vote` return `Err(RaftError::Unreachable(...))`). Then add a re-export at the top:
```rust
pub use network::{ClusterTransport, ClusterClient, serve_cluster_rpc};
```
Update `create_single_node` to construct the network via `ClusterTransport::new()` (match whatever signature `network.rs` already exposes — read `network.rs` first and call its constructor). Add a public helper:
```rust
/// Read a snapshot of the applied metadata state (for tests / management).
pub async fn snapshot_state(raft: &Raft) -> MetaStateMachine {
    // openraft 0.9: raft.ensure_linearizable().await then read from store.
    // The MemStore holds the SM; expose a getter on MemStore if absent.
    unimplemented_in_task_body() // see note below
}
```
Note: `snapshot_state` requires `MemStore` to expose its last-applied SM. If `MemStore` (in `lib.rs`) doesn't have a getter, add `pub fn snapshot(&self) -> MetaStateMachine { self.sm.read().unwrap().clone() }` to it (assuming `MetaStateMachine: Clone`; add `#[derive(Clone)]` if missing).

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test -p rabbit-cluster --test two_node_metadata`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add rabbit-cluster/src/lib.rs rabbit-cluster/src/network.rs rabbit-cluster/tests/two_node_metadata.rs
git commit -m "wire real ClusterTransport for multi-node Raft metadata replication"
```

---

## Phase 2 — `rabbit-quorum-queue` state machine + priority (single node, pure)

Build the crate and its in-memory state machine with the three priority features. No network yet — every test drives `QuorumStateMachine::apply` directly.

### Task 2.1: Scaffold crate + core types

**Files:**
- Create: `rabbit-quorum-queue/Cargo.toml`, `src/lib.rs`, `src/types.rs`
- Modify: workspace `Cargo.toml` (add member)

**Interfaces:**
- Produces: `Msg`, `MsgId` (= `u64`), `ConsumerId` (`u64`), `EnqueuerId` (`u64`), `Priority` (`u8`), `QueueConfig`.

- [ ] **Step 1: Add to workspace**

Edit root `Cargo.toml` `members = [...]`, add `"rabbit-quorum-queue"` and later `"rabbit-ctl"`.

- [ ] **Step 2: Create `rabbit-quorum-queue/Cargo.toml`**

```toml
[package]
name = "rabbit-quorum-queue"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
description = "Quorum queue: Raft-replicated FIFO/priority queue state machine"

[dependencies]
amqp-codec = { path = "../amqp-codec" }
rabbitmq-common = { path = "../rabbitmq-common" }
serde = { workspace = true }
openraft = { version = "0.9.23", features = ["serde", "storage-v2"] }
bytes.workspace = true
tokio = { workspace = true, features = ["sync"] }
tracing.workspace = true

[dev-dependencies]
tempfile = "3"
```

- [ ] **Step 3: Create `src/types.rs` with the type aliases and `Msg`**

```rust
//! Quorum queue core types.
//! 对位: deps/rabbit/src/rabbit_fifo.hrl (msg + command records).

use bytes::Bytes;

pub type MsgId = u64;
pub type ConsumerId = u64;
pub type EnqueuerId = u64;
pub type Priority = u8;

/// A message stored in the quorum queue state machine.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Msg {
    pub id: MsgId,
    pub priority: Priority,
    pub body: Bytes,
    pub properties: amqp_codec::generated::BasicProperties,
    /// Absolute expiry timestamp in ms since epoch; None = no expiry.
    pub expiry_ts: Option<u64>,
    /// Increments only on consumer-side failure (Return), not on leader-change
    /// redelivery. Drives the AMQP `redelivered` flag (`> 0`).
    pub delivery_count: u64,
}

/// Max supported priority (bitmap fits in one u64). 对位: rabbit_fifo_pq ?MAX_PRIORITY.
pub const MAX_PRIORITY: u8 = 31; // buckets indexed 0..=31

pub const DEFAULT_PRIORITY: u8 = 4; // 对位: rabbit_fifo ?DEFAULT_PRIORITY
pub const DEFAULT_DELIVERY_LIMIT: u32 = 20; // 对位: rabbit_quorum_queue ?DEFAULT_DELIVERY_LIMIT
```

- [ ] **Step 4: Create `src/lib.rs`**

```rust
//! Quorum queue: Raft-replicated FIFO / strict-priority queue state machine.
//! 对位: deps/rabbit/src/rabbit_fifo.erl + rabbit_fifo_pq.erl.

pub mod priority;
pub mod types;
// pub mod storage;   // Task 3.x
// pub mod raft_node; // Task 4.x

pub use types::*;
```

- [ ] **Step 5: Build (no tests yet — just compiles)**

Run: `cargo build -p rabbit-quorum-queue`
Expected: compiles (with an empty `priority.rs` placeholder — create `src/priority.rs` containing just `//! Priority bucket storage. ` so the module compiles).

- [ ] **Step 6: Commit**

```bash
git add Cargo.toml rabbit-quorum-queue/
git commit -m "scaffold rabbit-quorum-queue crate with core Msg/types"
```

### Task 2.2: `PriorityBuckets` — push/pop/counts (TDD)

**Files:**
- Create: `rabbit-quorum-queue/src/priority.rs` (replace placeholder)
- Test: inline `#[cfg(test)] mod tests`

**Interfaces:**
- Produces: `struct PriorityBuckets { buckets: Vec<std::collections::VecDeque<Msg>>, bitmap: u64, counts: Vec<usize> }`, methods: `new(max_priority: u8)`, `push(&mut self, msg)`, `pop(&mut self) -> Option<Msg>`, `counts(&self) -> &[(u8, usize)]` (only non-zero), `len(&self)`, `requeue_tail(&mut self, msg)`, `is_empty()`.

- [ ] **Step 1: Write failing tests** (append to `priority.rs` test module)

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn msg(id: u64, p: u8) -> Msg {
        Msg { id, priority: p, body: Bytes::new(), properties: Default::default(),
              expiry_ts: None, delivery_count: 0 }
    }

    #[test]
    fn pops_highest_priority_first() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 1)); pq.push(msg(2, 5)); pq.push(msg(3, 3));
        assert_eq!(pq.pop().unwrap().id, 2); // priority 5
        assert_eq!(pq.pop().unwrap().id, 3); // priority 3
        assert_eq!(pq.pop().unwrap().id, 1); // priority 1
        assert!(pq.pop().is_none());
    }

    #[test]
    fn same_priority_is_fifo() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 5)); pq.push(msg(2, 5)); pq.push(msg(3, 5));
        assert_eq!(pq.pop().unwrap().id, 1);
        assert_eq!(pq.pop().unwrap().id, 2);
        assert_eq!(pq.pop().unwrap().id, 3);
    }

    #[test]
    fn requeue_goes_to_tail_of_its_priority() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 5)); pq.push(msg(2, 5));
        let mut m = pq.pop().unwrap(); // id 1
        pq.push(msg(3, 5));            // queue now: [2, 3]
        pq.requeue_tail(m);            // requeue id 1 to tail → [2, 3, 1]
        assert_eq!(pq.pop().unwrap().id, 2);
        assert_eq!(pq.pop().unwrap().id, 3);
        assert_eq!(pq.pop().unwrap().id, 1);
    }

    #[test]
    fn counts_track_per_priority() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 5)); pq.push(msg(2, 5)); pq.push(msg(3, 1));
        let c: std::collections::HashMap<u8, usize> = pq.counts().iter().copied().collect();
        assert_eq!(c[&5], 2);
        assert_eq!(c[&1], 1);
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p rabbit-quorum-queue priority::`
Expected: FAIL — `PriorityBuckets` undefined.

- [ ] **Step 3: Implement `PriorityBuckets`**

```rust
//! Priority bucket storage: Vec<VecDeque<Msg>> + u64 bitmap.
//! 对位: deps/rabbit/src/rabbit_fifo_pq.erl.
//!
//! Bit ordering: priority p sets bit (31 - p). trailing_zeros() then yields
//! the highest non-empty priority first.

use crate::types::*;
use std::collections::VecDeque;

pub struct PriorityBuckets {
    pub buckets: Vec<VecDeque<Msg>>,
    pub bitmap: u64,
    pub counts: Vec<usize>,
}

impl PriorityBuckets {
    pub fn new(max_priority: u8) -> Self {
        let n = (max_priority as usize) + 1;
        PriorityBuckets { buckets: vec![VecDeque::new(); n], bitmap: 0, counts: vec![0; n] }
    }

    fn bit_for(p: u8) -> u64 { 1u64 << (31u32.saturating_sub(p as u32)) }

    fn set_bit(&mut self, p: u8) { self.bitmap |= Self::bit_for(p); }
    fn clear_bit_if_empty(&mut self, p: usize) {
        if self.buckets[p].is_empty() { self.bitmap &= !Self::bit_for(p as u8); }
    }

    pub fn push(&mut self, msg: Msg) {
        let p = msg.priority as usize;
        self.set_bit(msg.priority);
        self.counts[p] += 1;
        self.buckets[p].push_back(msg);
    }

    /// Requeue to the TAIL of the message's own priority bucket (strict-priority
    /// behavior — diverges from Erlang QQ's flat `returns` queue).
    pub fn requeue_tail(&mut self, msg: Msg) { self.push(msg); }

    pub fn pop(&mut self) -> Option<Msg> {
        if self.bitmap == 0 { return None; }
        let bit = self.bitmap.trailing_zeros() as usize; // lowest set bit
        let p = 31usize.saturating_sub(bit);
        let m = self.buckets[p].pop_front();
        self.counts[p] -= 1;
        self.clear_bit_if_empty(p);
        m
    }

    /// (priority, count) for every non-empty bucket, descending by priority.
    pub fn counts(&self) -> Vec<(u8, usize)> {
        (0..self.buckets.len())
            .map(|i| (31 - i as u8, &self.buckets[31 - i]))
            .filter(|(_, q)| !q.is_empty())
            .map(|(p, q)| (p, q.len()))
            .collect()
    }

    pub fn len(&self) -> usize { self.counts.iter().sum() }
    pub fn is_empty(&self) -> bool { self.bitmap == 0 }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rabbit-quorum-queue priority::`
Expected: PASS (4 tests).

- [ ] **Step 5: Commit**

```bash
git add rabbit-quorum-queue/src/priority.rs
git commit -m "PriorityBuckets: bitmap-indexed strict-priority storage"
```

### Task 2.3: `QueueConfig` + `QuorumCommand` enum

**Files:**
- Modify: `rabbit-quorum-queue/src/types.rs`

- [ ] **Step 1: Add to `types.rs`**

```rust
/// Persisted queue configuration (replicated via UpdateConfig).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
pub struct QueueConfig {
    pub max_priority: Option<u8>,
    pub message_ttl: Option<u64>,       // ms; x-message-ttl
    pub delivery_limit: Option<u32>,    // default 20 if None when max_priority set
    pub dlx_exchange: Option<String>,
    pub dlx_routing_key: Option<String>,
}

/// Raft command payload. 对位: rabbit_fifo #command{} records.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum QuorumCommand {
    Enqueue { enqueuer: EnqueuerId, seq: u64, msg: Msg },
    Checkout { consumer: ConsumerId, credit: u16 },
    Settle { consumer: ConsumerId, msg_ids: Vec<MsgId> },     // ack
    Return { consumer: ConsumerId, msg_ids: Vec<MsgId> },     // nack requeue=true
    Discard { consumer: ConsumerId, msg_ids: Vec<MsgId> },    // nack requeue=false
    Credit { consumer: ConsumerId, credit: u16 },
    Purge,
    UpdateConfig { config: QueueConfig },
    /// Read-only: returns priority_lengths snapshot (applied as a no-op command
    /// so the read goes through raft linearizable read / apply path).
    QueryStats,
}

/// Result of applying a command (what the SM hands back to the raft layer).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum ApplyOutcome {
    Ok,
    Enqueued { msg_id: MsgId },
    Duplicate,
    OutOfSequence,
    Delivered { msg_id: MsgId, priority: Priority, redelivered: bool },
    Stats { priority_lengths: Vec<(u8, usize)>, len: usize },
    DeadLettered { msg_id: MsgId, reason: String },
}
```

- [ ] **Step 2: Build**

Run: `cargo build -p rabbit-quorum-queue`
Expected: compiles.

- [ ] **Step 3: Commit**

```bash
git add rabbit-quorum-queue/src/types.rs
git commit -m "QuorumCommand + QueueConfig + ApplyOutcome types"
```

### Task 2.4: `QuorumStateMachine` — enqueue/dedup/deliver/settle (TDD)

**Files:**
- Create: `rabbit-quorum-queue/src/state.rs`
- Modify: `src/lib.rs` (add `pub mod state;`)

**Interfaces:**
- Produces: `struct QuorumStateMachine { config, buckets, checked_out, consumers, enqueuer_seq, next_msg_id, dead_letter_sink }`, methods: `new(config)`, `apply(&mut self, cmd) -> ApplyOutcome`, `priority_lengths() -> Vec<(u8,usize)>`.
- The SM does NOT do network/IO. Dead-lettered msgs are pushed to an internal `dead_letter: Vec<Msg>` the host drains (keeps SM pure).

- [ ] **Step 1: Write failing tests** (inline)

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::*;
    use bytes::Bytes;

    fn cfg() -> QueueConfig { QueueConfig { max_priority: Some(9), ..Default::default() } }
    fn msg(id: u64, p: u8) -> Msg {
        Msg { id, priority: p, body: Bytes::new(), properties: Default::default(),
              expiry_ts: None, delivery_count: 0 }
    }

    #[test]
    fn enqueue_dedups_by_enqueuer_seq() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(10, 5) });
        assert!(matches!(sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(10, 5) }),
                         ApplyOutcome::Duplicate));
    }

    #[test]
    fn deliver_higher_priority_first_and_mark_redelivered() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 1) });
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 2, msg: msg(2, 5) });
        sm.apply(QuorumCommand::Checkout { consumer: 1, credit: 10 });
        // Deliver one (highest priority first). For testability SM exposes
        // `deliver_one(consumer)` returning ApplyOutcome::Delivered.
        let o = sm.deliver_one(1);
        assert!(matches!(o, ApplyOutcome::Delivered { msg_id: 2, redelivered: false, .. }));
    }

    #[test]
    fn settle_removes_from_checked_out() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 5) });
        sm.apply(QuorumCommand::Checkout { consumer: 1, credit: 10 });
        sm.deliver_one(1);
        let o = sm.apply(QuorumCommand::Settle { consumer: 1, msg_ids: vec![1] });
        assert!(matches!(o, ApplyOutcome::Ok));
        assert!(sm.checked_out(&1).is_empty());
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p rabbit-quorum-queue state::`
Expected: FAIL — `QuorumStateMachine` undefined.

- [ ] **Step 3: Implement the SM (core ops; expiry in Task 2.5, return/delivery_limit in Task 2.6)**

```rust
//! Quorum queue Raft state machine (pure — no IO).
//! 对位: deps/rabbit/src/rabbit_fifo.erl apply_/3.

use crate::priority::PriorityBuckets;
use crate::types::*;
use std::collections::{HashMap, HashSet};

pub struct QuorumStateMachine {
    pub config: QueueConfig,
    pub buckets: PriorityBuckets,
    /// consumer → checked-out (msg_id, msg)
    pub checked_out: HashMap<ConsumerId, HashMap<MsgId, Msg>>,
    pub consumers: HashMap<ConsumerId, ConsumerState>,
    pub enqueuer_seq: HashMap<EnqueuerId, u64>,
    pub next_msg_id: MsgId,
    /// Dead-lettered messages the host must route to the DLX. Drained by host.
    pub dead_letter: Vec<(Msg, String)>,
}

#[derive(Debug, Clone, Default)]
pub struct ConsumerState {
    pub delivery_count: u64, // baseline; per-msg count lives on the msg
    pub credit: u16,
}

impl QuorumStateMachine {
    pub fn new(config: QueueConfig) -> Self {
        let max = config.max_priority.unwrap_or(0);
        QuorumStateMachine {
            config, buckets: PriorityBuckets::new(max),
            checked_out: HashMap::new(), consumers: HashMap::new(),
            enqueuer_seq: HashMap::new(), next_msg_id: 1, dead_letter: Vec::new(),
        }
    }

    pub fn priority_lengths(&self) -> Vec<(u8, usize)> { self.buckets.counts() }

    pub fn checked_out(&self, c: &ConsumerId) -> &HashMap<MsgId, Msg> {
        self.checked_out.get(c).map(|m| m as &HashMap<MsgId, Msg>).unwrap_or(&EMPTY)
    }
    static EMPTY: once_cell_empty() {} // placeholder — see note
    // NOTE: replace the `checked_out` helper; Rust doesn't allow static HashMap
    // easily. Implement as: `self.checked_out.get(c).cloned().unwrap_or_default()`
    // OR have the test call `sm.checked_out.get(&1).map(|m| m.len()).unwrap_or(0)`.

    pub fn apply(&mut self, cmd: QuorumCommand) -> ApplyOutcome {
        match cmd {
            QuorumCommand::Enqueue { enqueuer, seq, mut msg } => {
                let next = self.enqueuer_seq.entry(enqueuer).or_insert(0);
                if seq <= *next { return ApplyOutcome::Duplicate; }
                if seq != *next + 1 { return ApplyOutcome::OutOfSequence; }
                *next = seq;
                if msg.expiry_ts.is_none() {
                    if let Some(ttl) = self.config.message_ttl {
                        msg.expiry_ts = Some(now_ms().saturating_add(ttl));
                    }
                }
                msg.id = self.next_msg_id; self.next_msg_id += 1;
                let id = msg.id;
                self.buckets.push(msg);
                ApplyOutcome::Enqueued { msg_id: id }
            }
            QuorumCommand::Checkout { consumer, credit } => {
                self.consumers.entry(consumer).or_default().credit = credit;
                self.checked_out.entry(consumer).or_default();
                ApplyOutcome::Ok
            }
            QuorumCommand::Settle { consumer, msg_ids } => {
                if let Some(co) = self.checked_out.get_mut(&consumer) {
                    for id in &msg_ids { co.remove(id); }
                }
                ApplyOutcome::Ok
            }
            QuorumCommand::QueryStats => ApplyOutcome::Stats {
                priority_lengths: self.priority_lengths(), len: self.buckets.len(),
            },
            QuorumCommand::Credit { consumer, credit } => {
                self.consumers.entry(consumer).or_default().credit += credit;
                ApplyOutcome::Ok
            }
            QuorumCommand::Purge => {
                self.buckets = PriorityBuckets::new(self.config.max_priority.unwrap_or(0));
                ApplyOutcome::Ok
            }
            QuorumCommand::UpdateConfig { config } => {
                self.config = config;
                ApplyOutcome::Ok
            }
            QuorumCommand::Return { .. } | QuorumCommand::Discard { .. } => {
                ApplyOutcome::Ok // implemented in Task 2.6
            }
        }
    }

    /// Deliver one message to `consumer` (priority order). Called by the host
    /// actor outside the raft apply path is NOT allowed — but for unit-testing
    /// the SM we expose it; the actor uses `deliver_batch`.
    pub fn deliver_one(&mut self, consumer: ConsumerId) -> ApplyOutcome {
        let cs = self.consumers.entry(consumer).or_default();
        if cs.credit == 0 { return ApplyOutcome::Ok; }
        let co_len = self.checked_out.get(&consumer).map(|m| m.len()).unwrap_or(0);
        let _ = co_len;
        let Some(mut msg) = self.buckets.pop() else { return ApplyOutcome::Ok; };
        cs.credit -= 1;
        let redelivered = msg.delivery_count > 0;
        let id = msg.id; let priority = msg.priority;
        self.checked_out.entry(consumer).or_default().insert(id, msg);
        ApplyOutcome::Delivered { msg_id: id, priority, redelivered }
    }
}

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}
```

**IMPORTANT — fix the placeholder before running:** delete the `static EMPTY` line and the `checked_out()` helper's body; replace the test's `sm.checked_out(&1).is_empty()` with:
```rust
assert!(sm.checked_out.get(&1).map(|m| m.is_empty()).unwrap_or(true));
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rabbit-quorum-queue state::`
Expected: PASS (3 tests).

- [ ] **Step 5: Commit**

```bash
git add rabbit-quorum-queue/src/state.rs rabbit-quorum-queue/src/lib.rs
git commit -m "QuorumStateMachine: enqueue dedup, deliver, settle"
```

### Task 2.5: Cross-priority message expiry (TDD)

**Files:**
- Modify: `rabbit-quorum-queue/src/state.rs`

**Interfaces:**
- Produces: `QuorumStateMachine::expire_now(&mut self) -> Vec<MsgId>` — scans all bucket heads, removes expired msgs, pushes them to `dead_letter`, returns expired ids.

- [ ] **Step 1: Write failing test**

```rust
#[test]
fn expiry_scans_all_priority_heads() {
    let mut sm = QuorumStateMachine::new(cfg());
    let past = Some(now_ms_checked(1)); // 1 = 1ms after epoch → already expired
    // High-priority head NOT expired; low-priority head expired.
    let mut hi = msg(0, 9); hi.expiry_ts = Some(now_ms_checked(0).saturating_add(60_000));
    let mut lo = msg(0, 1); lo.expiry_ts = past;
    sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: hi });
    sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 2, msg: lo });
    let expired = sm.expire_now();
    assert_eq!(expired.len(), 1, "low-priority expired msg must be found despite fresh high-priority head");
    assert_eq!(sm.dead_letter.len(), 1);
}
```
Add helper `fn now_ms_checked(_: u64) -> u64 { now_ms() }` (or just use `now_ms()` and set `expiry_ts = Some(1)` directly — simpler: in the test, set `lo.expiry_ts = Some(1)` literal).

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test -p rabbit-quorum-queue state::tests::expiry_scans_all_priority_heads`
Expected: FAIL — `expire_now` undefined.

- [ ] **Step 3: Implement `expire_now`**

```rust
impl QuorumStateMachine {
    /// Remove every expired message across ALL priority bucket heads.
    /// 对位: rabbit_fifo expire_batch (take_while across all priorities).
    pub fn expire_now(&mut self) -> Vec<MsgId> {
        let now = now_ms();
        let mut expired = Vec::new();
        for p in 0..self.buckets.buckets.len() {
            while let Some(front) = self.buckets.buckets[p].front() {
                if front.expiry_ts.map(|t| t <= now).unwrap_or(false) {
                    let m = self.buckets.buckets[p].pop_front().unwrap();
                    self.buckets.counts[p] -= 1;
                    if self.buckets.buckets[p].is_empty() {
                        self.buckets.bitmap &= !PriorityBuckets::bit_for(p as u8);
                    }
                    let id = m.id;
                    self.dead_letter.push((m, "expired".into()));
                    expired.push(id);
                } else {
                    break;
                }
            }
        }
        expired
    }
}
```
Make `bit_for` `pub(crate)` on `PriorityBuckets` so `state.rs` can call it.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rabbit-quorum-queue state::`
Expected: PASS (4 tests).

- [ ] **Step 5: Commit**

```bash
git add rabbit-quorum-queue/src/state.rs rabbit-quorum-queue/src/priority.rs
git commit -m "QuorumStateMachine: cross-priority expiry scan"
```

### Task 2.6: Return (requeue to tail) + delivery_limit (TDD)

**Files:**
- Modify: `rabbit-quorum-queue/src/state.rs`

- [ ] **Step 1: Write failing tests**

```rust
#[test]
fn return_requeues_to_priority_tail_and_increments_count() {
    let mut sm = QuorumStateMachine::new(cfg());
    sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 5) });
    sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 2, msg: msg(2, 5) });
    sm.apply(QuorumCommand::Checkout { consumer: 1, credit: 10 });
    sm.deliver_one(1); // delivers msg id 1
    sm.deliver_one(1); // delivers msg id 2
    // Return id 1 → requeue to TAIL (behind nothing, since id 2 is checked out).
    sm.apply(QuorumCommand::Return { consumer: 1, msg_ids: vec![1] });
    // Next delivery must be id 1 again, now redelivered=true.
    let o = sm.deliver_one(1);
    assert!(matches!(o, ApplyOutcome::Delivered { msg_id: 1, redelivered: true, .. }));
}

#[test]
fn delivery_limit_dead_letters_after_exceeding() {
    let cfg = QueueConfig { max_priority: Some(9), delivery_limit: Some(2), ..Default::default() };
    let mut sm = QuorumStateMachine::new(cfg);
    sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 5) });
    sm.apply(QuorumCommand::Checkout { consumer: 1, credit: 10 });
    for _ in 0..3 {
        sm.deliver_one(1);
        sm.apply(QuorumCommand::Return { consumer: 1, msg_ids: vec![1] });
    }
    // After exceeding limit (2), the msg should be dead-lettered, not re-enqueued.
    assert!(sm.dead_letter.iter().any(|(m, r)| m.id == 1 && r == "delivery_limit"));
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test -p rabbit-quorum-queue state::tests::return_requeues priority`
Expected: FAIL — Return currently returns Ok.

- [ ] **Step 3: Implement `Return` + `Discard` in `apply`**

Replace the `Return { .. } | Discard { .. }` arm:
```rust
QuorumCommand::Return { consumer, msg_ids } => {
    let co = self.checked_out.entry(consumer).or_default();
    let limit = self.config.delivery_limit.map(|l| l as u64);
    for id in msg_ids {
        let mut m = match co.remove(&id) { Some(m) => m, None => continue };
        m.delivery_count += 1;
        if limit.map(|l| m.delivery_count > l).unwrap_or(false) {
            self.dead_letter.push((m, "delivery_limit".into()));
                        return ApplyOutcome::DeadLettered { msg_id: id, reason: "delivery_limit".into() };
        }
        // increment consumer credit back (msg returns to queue)
        self.consumers.entry(consumer).or_default().credit = self.consumers.entry(consumer).or_default().credit.saturating_add(1);
        self.buckets.requeue_tail(m);
    }
    ApplyOutcome::Ok
}
QuorumCommand::Discard { consumer, msg_ids } => {
    let co = self.checked_out.entry(consumer).or_default();
    for id in msg_ids {
        if let Some(m) = co.remove(&id) {
            self.dead_letter.push((m, "rejected".into()));
        }
    }
    ApplyOutcome::Ok
}
```
Note: the `return DeadLettered` inside the loop returns on the first DL — acceptable; the test checks the DL sink. If you prefer collecting all, push outcomes to a Vec and return at the end. Keep it simple: return on first DL.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rabbit-quorum-queue state::`
Expected: PASS (6 tests).

- [ ] **Step 5: Commit**

```bash
git add rabbit-quorum-queue/src/state.rs
git commit -m "QuorumStateMachine: priority-preserving Return + delivery_limit DLX"
```

### Task 2.7: Leader-change redelivery (does NOT bump delivery_count) (TDD)

**Files:**
- Modify: `rabbit-quorum-queue/src/state.rs`

- [ ] **Step 1: Write failing test**

```rust
#[test]
fn leader_change_requeue_does_not_mark_redelivered() {
    let mut sm = QuorumStateMachine::new(cfg());
    sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 5) });
    sm.apply(QuorumCommand::Checkout { consumer: 1, credit: 10 });
    sm.deliver_one(1); // checked_out: id 1
    // Simulate leader change: checked_out msgs return WITHOUT bumping count.
    sm.requeue_checked_out_for_failover();
    let o = sm.deliver_one(1);
    assert!(matches!(o, ApplyOutcome::Delivered { msg_id: 1, redelivered: false, .. }),
            "failover redelivery must not set redelivered");
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test -p rabbit-quorum-queue leader_change`
Expected: FAIL — `requeue_checked_out_for_failover` undefined.

- [ ] **Step 3: Implement**

```rust
impl QuorumStateMachine {
    /// On leader change / consumer disconnect: return all checked-out msgs to
    /// their priority tails WITHOUT incrementing delivery_count.
    /// 对位: rabbit_fifo return_all (DeliveryFailed=false path).
    pub fn requeue_checked_out_for_failover(&mut self) {
        for (_consumer, co) in std::mem::take(&mut self.checked_out).into_iter() {
            for (_id, m) in co { self.buckets.requeue_tail(m); }
        }
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rabbit-quorum-queue state::`
Expected: PASS (7 tests).

- [ ] **Step 5: Commit**

```bash
git add rabbit-quorum-queue/src/state.rs
git commit -m "QuorumStateMachine: failover redelivery preserves redelivered=false"
```

---

## Phase 3 — openraft storage + `QuorumRaft` (single node)

Wire the pure SM into openraft as a `RaftStateMachine`, with a simple on-disk `RaftLogStorage`. Single-node bootstrap; commands submit via `client_write`.

### Task 3.1: Disk-backed log + state-machine storage (TDD)

**Files:**
- Create: `rabbit-quorum-queue/src/storage.rs`
- Modify: `src/lib.rs` (add `pub mod storage;`)

**Interfaces:**
- Produces: `QuorumStore` implementing `openraft::storage::RaftLogStorage<TypeConfig>` AND `RaftStateMachine<TypeConfig>`. A `TypeConfig` with `D=QuorumCommand`, `R=ApplyOutcome`, `NodeId=u64`.

- [ ] **Step 1: Define `TypeConfig` + sketch `QuorumStore`**

openraft 0.9 `storage-v2` splits log and SM. This task implements both in one struct backed by a temp dir. Read `openraft::storage::v2` trait signatures from the openraft docs (the `RaftLogStorage` and `RaftStateMachine` traits) before coding — they require `LogState`, `get_log_state`, `save_committed`, `read_committed`, `append`, `truncate`, `purge`, `apply`, `build_snapshot`, `get_snapshot_builder`, `install_snapshot`, `finalize_snapshot`, `begin_receiving_snapshot`. Use `Vec<Entry<...>>` in memory for the log (persisted via `serde_json` to `<dir>/log.json` on each append) and `QuorumStateMachine` for the SM (snapshotted to `<dir>/sm.json`).

- [ ] **Step 2: Write failing test**

```rust
#[tokio::test]
async fn store_applies_and_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = QuorumStore::new(dir.path().to_path_buf());
    // Append a no-op entry list, apply an Enqueue, read back SM state.
    // (Exact API depends on openraft 0.9 Entry/EntryPayload shapes.)
    // Minimal: store.log.append(...); store.apply(...); assert store.sm priority_lengths non-empty.
    todo!("implement against actual openraft 0.9 trait signatures in the step-3 body")
}
```

- [ ] **Step 3: Implement `QuorumStore`**

Because openraft 0.9's exact trait signatures are version-specific, implement iteratively against the compiler:
1. `impl RaftLogStorage<TypeConfig> for QuorumStore { ... }` — store entries in a `Vec<LogEntry>`, persist to `log.json`.
2. `impl RaftStateMachine<TypeConfig> for QuorumStore { ... }` — `apply(entries)` calls `self.sm.apply(cmd)` per entry, returns last `ApplyOutcome`; snapshot = `serde_json::to_vec(&self.sm)`.
3. Use `openraft::storage::v2::RaftLogStorage` / `RaftStateMachine` (NOT the v1 `RaftStorage` trait).

Validate by running the test, iterating on signature mismatches until it compiles and passes.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rabbit-quorum-queue storage::`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add rabbit-quorum-queue/src/storage.rs rabbit-quorum-queue/src/lib.rs
git commit -m "QuorumStore: openraft v2 log + state-machine storage"
```

### Task 3.2: `QuorumRaft` — bootstrap + command submit (TDD)

**Files:**
- Create: `rabbit-quorum-queue/src/raft_node.rs`
- Modify: `src/lib.rs` (add `pub mod raft_node;`)

**Interfaces:**
- Produces:
  - `pub struct QuorumRaft { raft: openraft::Raft<TypeConfig> }`
  - `QuorumRaft::bootstrap_single(node_id, addr, dir) -> Result<Self>` (single-member init)
  - `QuorumRaft::submit(&self, cmd: QuorumCommand) -> Result<ApplyOutcome>` (via `raft.client_write(EntryPayload::Normal(cmd))`)

- [ ] **Step 1: Write failing test**

```rust
#[tokio::test]
async fn submit_enqueue_then_stats() {
    let dir = tempfile::tempdir().unwrap();
    let raft = QuorumRaft::bootstrap_single(1, "127.0.0.1:0".into(), dir.path().into()).await.unwrap();
    let cfg = QueueConfig { max_priority: Some(9), ..Default::default() };
    raft.submit(QuorumCommand::UpdateConfig { config: cfg }).await.unwrap();
    raft.submit(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: /* priority 5 */ }).await.unwrap();
    let o = raft.submit(QuorumCommand::QueryStats).await.unwrap();
    assert!(matches!(o, ApplyOutcome::Stats { len: 1, .. }));
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test -p rabbit-quorum-queue raft_node::`
Expected: FAIL — `QuorumRaft` undefined.

- [ ] **Step 3: Implement**

```rust
//! Quorum queue Raft node wrapper.
//! 对位: deps/rabbit/src/rabbit_quorum_queue.erl start/2.
use crate::storage::{QuorumStore, TypeConfig};
use crate::types::*;
use openraft::{Config, Raft};

pub struct QuorumRaft {
    pub raft: Raft<TypeConfig>,
}

impl QuorumRaft {
    pub async fn bootstrap_single(node_id: u64, addr: String, dir: std::path::PathBuf) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config = Config { heartbeat_interval: 500, election_timeout_min: 1500, election_timeout_max: 3000, ..Default::default() };
        let config = Arc::new(config.validate()?);
        let store = Arc::new(QuorumStore::new(dir));
        let network = /* reuse rabbit-cluster ClusterTransport, OR a local impl — see note */;
        let raft = Raft::new(node_id, config, network, store.clone(), store).await?;
        let mut nodes = std::collections::BTreeMap::new();
        nodes.insert(node_id, openraft::Node::new(addr));
        raft.initialize(nodes).await?;
        Ok(QuorumRaft { raft })
    }

    pub async fn submit(&self, cmd: QuorumCommand) -> Result<ApplyOutcome, Box<dyn std::error::Error + Send + Sync>> {
        let resp = self.raft.client_write(openraft::EntryPayload::Normal(cmd)).await?;
        // resp.data holds the ApplyOutcome (per QuorumStore::apply return).
        Ok(resp.data)
    }
}
```
**Note on network:** openraft needs a `RaftNetwork` impl. The metadata `ClusterTransport` in `rabbit-cluster/src/network.rs` is keyed to that crate's `ClusterConfig`. For quorum queues you need a `RaftNetwork<QuorumTypeConfig>`. The simplest path: make `ClusterTransport` generic over the `TypeConfig` (or accept JSON frames), OR copy a minimal quorum-queue network impl that reuses the same TCP framing. Decide during implementation; the single-node test passes with any network because there's no peer. For single-node, a network returning `Unreachable` for all peers is fine (no peer RPCs issued).

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rabbit-quorum-queue raft_node::`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add rabbit-quorum-queue/src/raft_node.rs rabbit-quorum-queue/src/lib.rs
git commit -m "QuorumRaft: single-node bootstrap + command submit"
```

---

## Phase 4 — Broker integration: `QuorumQueue` actor + declaration

### Task 4.1: Parse `x-queue-type` / `x-delivery-limit`

**Files:**
- Modify: `rabbit-server/src/queue_policy.rs`

- [ ] **Step 1: Write failing test** in `queue_policy.rs` test module:
```rust
#[test]
fn parses_queue_type_and_delivery_limit() {
    let mut t = FieldTable::default();
    t.push("x-queue-type", FieldValue::LongString(b"quorum".to_vec()));
    t.push("x-delivery-limit", FieldValue::UnsignedInt(5));
    let p = QueuePolicy::parse(&t);
    assert_eq!(p.queue_type, QueueType::Quorum);
    assert_eq!(p.delivery_limit, Some(5));
}
```

- [ ] **Step 2: Run to verify it fails.** Expected: `QueueType` undefined.

- [ ] **Step 3: Implement.** Add to `queue_policy.rs`:
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QueueType { #[default] Classic, Quorum }
```
Add fields `pub queue_type: QueueType` and `pub delivery_limit: Option<u32>` to `QueuePolicy`; parse them in `parse()` (mirror existing `x-queue-mode` parsing).

- [ ] **Step 4: Run tests, verify pass.** `cargo test -p rabbit-server queue_policy`

- [ ] **Step 5: Commit.** `git commit -m "queue_policy: parse x-queue-type + x-delivery-limit"`

### Task 4.2: `QuorumQueue` actor (declaration branch + AMQP→Raft)

**Files:**
- Create: `rabbit-server/src/quorum/mod.rs`, `rabbit-server/src/quorum/actor.rs`
- Modify: `rabbit-server/src/broker.rs` (`declare_queue` branch), `rabbit-server/src/lib.rs` (add `pub mod quorum;`)

- [ ] **Step 1: Sketch the actor's message type** mirroring `QueueMessage` (Publish/AddConsumer/CancelConsumer/Get/Ack/Nack/Delete/Purge/Sync) so the broker can route to it identically. Reuse the same `Consumer`/`ContentMessage` types from `crate::queue`.

- [ ] **Step 2: Implement `QuorumQueue` actor** — on each message, translate to a `QuorumCommand` and call `raft.submit(...)`. Hold a `ractor::ActorRef<WriterMessage>` per consumer for delivery. On `Publish`: build `Msg`, `submit(Enqueue)`, then drain SM `deliver_one` for eligible consumers and write `Basic.Deliver` frames (with `redelivered` from `ApplyOutcome::Delivered`). On `Ack`: `submit(Settle)`. On `Nack{requeue:true}`: `submit(Return)`. Maintain consumer prefetch like `queue.rs`.

- [ ] **Step 3: Branch in `broker.rs` `declare_queue`** — when `policy.queue_type == Quorum`, call `quorum::spawn_quorum_queue(...)` instead of spawning the classic queue actor; insert into the same `queue_actors` map.

- [ ] **Step 4: Wire `redelivered`** — `channel.rs` currently hardcodes `redelivered: false` at lines 698 and 837. The quorum actor sends `Basic.Deliver` with the correct flag directly; for the classic path leave behavior unchanged. (Quorum actor builds the deliver frame itself, bypassing the hardcoded path.)

- [ ] **Step 5: Commit.** `git commit -m "QuorumQueue actor + x-queue-type=quorum declaration"`

### Task 4.3: Single-node integration test

**Files:**
- Create: `rabbit-server/tests/quorum_priority.rs`

- [ ] **Step 1: Write the test** using the in-tree AMQP client (mirror `tests/messaging.rs`):
  - Declare `q1` with `x-queue-type=quorum`, `x-max-priority=9`.
  - Publish 3 messages priorities [1, 9, 5]; consume → assert order [9, 5, 1].
  - Publish 1 msg, consume (no ack), `basic.nack{requeue:true}`, consume again → assert `redelivered=true`.
  - Publish 2 msgs: one priority-1 with `expiration=1`, one priority-9 fresh. Wait 50ms, consume → assert the expired priority-1 was dropped (only priority-9 arrives).

- [ ] **Step 2: Run, iterate until green.** `cargo test -p rabbit-server --test quorum_priority`

- [ ] **Step 3: Commit.** `git commit -m "integration: quorum queue strict-priority + requeue + TTL"`

---

## Phase 5 — Multi-node: dynamic join CLI + per-queue raft groups

### Task 5.1: `join-cluster` CLI + management endpoint

**Files:**
- Create: `rabbit-ctl/Cargo.toml`, `src/main.rs`
- Modify: `rabbit-server/src/management.rs` (add `POST /cluster/join`)

- [ ] **Step 1: Add `rabbit-ctl` to workspace members.**

- [ ] **Step 2: Add management endpoint** `POST /cluster/join` body `{node_id, addr}` → calls the metadata raft `add_learner` + `change_membership`.

- [ ] **Step 3: Implement `rabbit-ctl/src/main.rs`** with clap: `join-cluster --target <addr> --node-id <u64> --self-addr <addr>` → POSTs to `target` and exits 0 on 200.

- [ ] **Step 4: Test manually** (2 broker processes, join, verify `/cluster/status` shows 2 members) — write a `rabbit-ctl/tests/join.rs` that does this with temp data dirs.

- [ ] **Step 5: Commit.** `git commit -m "rabbit-ctl join-cluster + POST /cluster/join"`

### Task 5.2: Per-queue raft group spans all cluster members

**Files:**
- Modify: `rabbit-server/src/quorum/actor.rs`, `rabbit-quorum-queue/src/raft_node.rs`

- [ ] **Step 1: On quorum queue declaration**, read current cluster membership from the metadata raft; bootstrap the per-queue raft group with ALL members (not just self).

- [ ] **Step 2: Leader tracking** — the actor reads `raft.metrics().current_leader`; on `submit`, if `self` is not leader, forward via the network to the leader node's `/quorum/<queue>/cmd` endpoint (add it), or let openraft forward and retry on `NotLeader`.

- [ ] **Step 3: Add failover hook** — subscribe to `raft.metrics()`; on leader gain, call `sm.requeue_checked_out_for_failover()` via a `Failover` command, then pump deliveries.

- [ ] **Step 4: Commit.** `git commit -m "per-queue raft group spans cluster + leader routing + failover hook"`

---

## Phase 6 — Multi-node integration test + hardening

### Task 6.1: 3-node kill-leader test

**Files:**
- Create: `rabbit-server/tests/quorum_cluster.rs`

- [ ] **Step 1: Write the test:**
  - Spawn 3 broker processes (distinct ports + data dirs).
  - Node 1 bootstrap; `rabbit-ctl join-cluster` → nodes 2, 3.
  - Declare quorum queue `cq` on node 1 (3 replicas).
  - Publish 5 msgs; consume some, leave others unacked.
  - Kill the leader process.
  - Verify: remaining majority elects a new leader; unacked msgs redelivered; no committed msg lost (re-publish/consume round-trip succeeds).

- [ ] **Step 2: Run, iterate.** `cargo test -p rabbit-server --test quorum_cluster -- --nocapture`

- [ ] **Step 3: Commit.** `git commit -m "integration: 3-node quorum kill-leader failover"`

### Task 6.2: Policy persistence via Raft + management `priority_lengths`

**Files:**
- Modify: `rabbit-server/src/quorum/actor.rs` (issue `UpdateConfig` on declare), `rabbit-server/src/management.rs` (`/queues/<name>` includes `priority_lengths` via `QueryStats`).

- [ ] **Step 1: On declare**, submit `UpdateConfig` with the parsed policy → survives restart (fixes `recovery.rs:120`).
- [ ] **Step 2: `/queues/<name>`** returns `priority_lengths` from `submit(QueryStats)`.
- [ ] **Step 3: Test** restart-recovery + management response.
- [ ] **Step 4: Commit.** `git commit -m "quorum: persist policy via Raft + expose priority_lengths"`

### Task 6.3: clippy + final full-workspace green

- [ ] **Step 1:** `cargo clippy --workspace --all-targets --fix --allow-dirty`
- [ ] **Step 2:** `cargo clippy --workspace --all-targets` → 0 warnings.
- [ ] **Step 3:** `cargo test --workspace` → all green.
- [ ] **Step 4:** Commit. `git commit -m "quorum queue: clippy clean + full test suite"`

---

## Self-Review (run after writing)

**Spec coverage:**
- §1 Goal / 3 features → Tasks 2.2 (counts), 2.6 (requeue+redelivered), 2.5 (expiry). ✓
- §2 Scope — multi-node: Phases 1, 5, 6. ✓ Sync publish: Task 3.2. ✓ per-queue raft groups: Task 5.2. ✓ delivery_limit: Task 2.6. ✓ policy persistence: Task 6.2. ✓
- §3 Architecture (new crate, per-queue groups, declaration wiring) → Tasks 2.1, 4.2, 5.2. ✓
- §4 SM (commands, state, apply rules) → Tasks 2.3–2.7, 3.1. ✓
- §5 Priority buckets → Task 2.2. ✓
- §6 Three features → Tasks 2.5, 2.6, 2.7. ✓
- §7 Multi-node (network fix, join CLI, leader routing, reconciliation) → Tasks 1.1, 5.1, 5.2. ✓ (membership reconciliation as learner-add: Task 5.2 step 1.)
- §8 Persistence/recovery → Tasks 3.1, 6.2. ✓
- §9 Testing → Tasks 2.x unit, 4.3 single-node, 6.1 multi-node. ✓
- §11 Phasing → Phases 1–6 map directly. ✓

**Placeholder scan:** Tasks 2.4, 3.1, 3.2 flag openraft-version-specific signatures — these are explicitly marked as "iterate against the compiler / openraft docs," which is honest given openraft 0.9's churn. The pure-SM tasks (2.2, 2.5, 2.6, 2.7) have complete code.

**Type consistency:** `Msg`, `MsgId`, `ConsumerId`, `EnqueuerId`, `Priority`, `QuorumCommand`, `ApplyOutcome`, `QueueConfig`, `PriorityBuckets` used consistently. `bit_for` made `pub(crate)` for cross-file use in 2.5.

**Known risk carried into execution:** openraft 0.9 `RaftLogStorage`/`RaftStateMachine` trait shapes (Tasks 3.1–3.2) — implementer must read the actual trait defs; the plan provides structure + test, not byte-exact impl.
