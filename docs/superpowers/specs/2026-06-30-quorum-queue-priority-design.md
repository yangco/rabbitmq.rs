# Quorum Queue + Strict Priority — Design Spec

Date: 2026-06-30
Status: Draft (pending review)
Refs: `rabbit_quorum_queue.erl`, `rabbit_fifo.erl`, `rabbit_fifo_pq.erl`,
`rabbit_priority_queue.erl`, `rabbit_variable_queue.erl` (read-only Erlang
reference under `rabbitmq-server/`).

## 1. Goal

Implement **Quorum Queue** (Raft-replicated, multi-node) with **strict priority**
semantics for rabbitmq.rs. Three concrete features are required:

1. **按优先级统计消息数** — track and expose per-priority message counts
   (`priority_lengths`).
2. **修正重投递顺序** — nack/reject `requeue=true` must NOT break priority
   ordering; reintroduce a `redelivered` flag via a persisted `delivery_count`.
3. **优先级感知的消息过期** — TTL/`expiration` expiry scans across all
   priority buckets so low-priority expired messages are not starved by
   high-priority non-expired ones.

This combination (Quorum Queue + strict priority) was **never shipped by
RabbitMQ** — `rabbit_quorum_queue.erl` explicitly lists `max-priority` as
unsupported, and QQ's requeue path (`returns` queue) deliberately breaks
priority. We therefore diverge from Erlang on requeue semantics (see §6.2).

## 2. Scope

### In scope
- Multi-node Raft replication (real TCP transport), per-quorum-queue Raft
  groups, dynamic cluster join via CLI, replicate to all current members.
- Sync publish: every `Enqueue`/`Settle`/`Return`/`Discard` goes through
  `raft.client_write`; publisher confirm fires only after commit (majority).
- Strict priority: per-priority bucket storage with O(1) max-priority lookup,
  same-priority FIFO, persisted `delivery_count` + `redelivered`.
- Per-priority counts (`priority_lengths`), cross-priority expiry scan,
  requeue-to-original-bucket.
- Leader failover: `checked_out` messages redelivered on leader change.
- Queue policy persistence (`x-max-priority`, `x-message-ttl`,
  `x-delivery-limit`, DLX args) via Raft metadata (fixes current
  `recovery.rs:120` policy-loss bug).
- `x-delivery-limit` (default 20, QQ-faithful): dead-letter on too-many
  redeliveries.
- Cluster CLI + 3-node integration test (form cluster, kill leader, verify
  failover + redelivery + no loss).

### Out of scope (YAGNI)
- Snapshot streaming engineering / cross-zone affinity / superstream / lazy
  queue.
- Automatic rebalancing on scale-out: membership reconciliation only adds new
  cluster nodes as **learners** to existing quorum queue groups; promotion
  follows openraft's standard catch-up. Full active rebalance is deferred.
- Full AMQP 1.0 credit-flow rewrite — we reuse the existing channel-level
  prefetch machinery (`simple_prefetch`-equivalent), and reject global QoS
  (QQ-faithful).

## 3. Architecture

### 3.1 New crate: `rabbit-quorum-queue`

Holds the Raft state machine and priority logic, independent of the broker
actor plumbing.

```
channel.basic.publish ──► broker.queue_actor(name)   [QuorumQueue actor]
                              │
                              ▼  (leader? handle locally : forward to leader)
                     raft.client_write(QuorumCommand::Enqueue{ ... })
                              │  majority commit (all nodes for MVP)
                              ▼
                     QuorumStateMachine.apply()
                       ├─ bucket[priority].push_back(msg)
                       ├─ counts[priority] += 1 ; set bitmap bit
                       └─ (reply) → publisher confirm
```

Contents:
- `QuorumStateMachine` — openraft `RaftLogStorage` + `RaftStateMachine` impl.
- `QuorumCommand` — the `EntryPayload` enum (§4.1).
- `PriorityQueue` — the in-SM priority bucket structure (§5).
- `Msg` / `Consumer` / persisted records.

### 3.2 Per-quorum-queue Raft group (RabbitMQ-faithful)

Each quorum queue is its **own** openraft consensus group, members = all
current cluster nodes. The existing metadata Raft group (`rabbit-cluster`)
stays separate. So a cluster with K quorum queues has 1 metadata Raft group +
K queue Raft groups.

On-disk: `<data_dir>/quorum_data/<queue_name>/` per node holds that group's
raft log + snapshot.

### 3.3 Declaration wiring

- `x-queue-type=quorum` on `queue.declare` → broker spawns a `QuorumQueue` actor
  (instead of the classic `Queue` actor) and registers it in `queue_actors`.
  Routing (`broker.route_actors`) is unchanged — the actor just speaks a
  superset of `QueueMessage`.
- `x-max-priority=N` (clamped to 32) enables strict priority buckets in the SM.
- Other args (`x-message-ttl`, `x-delivery-limit`, DLX) stored as the queue's
  persisted config inside the SM.

## 4. Raft state machine

### 4.1 Commands (`QuorumCommand`)

```text
Enqueue   { enqueuer: EnqueuerId, seq: u64, msg: Msg, priority: u8 }
Settle    { consumer: ConsumerId, msg_ids: [MsgId] }            // basic.ack
Return    { consumer: ConsumerId, msg_ids: [MsgId] }            // basic.nack requeue=true
Discard   { consumer: ConsumerId, msg_ids: [MsgId], dead_letter_reason } // basic.nack requeue=false
Checkout  { consumer: ConsumerId, credit: u16 }                 // basic.consume
Credit    { consumer: ConsumerId, credit: u16, delivery_count: u64 }     // credit replenish
Purge
UpdateConfig { policy: QueuePolicy }                            // arg changes
QueryStats                                                    // read priority_lengths
```

`Enqueue` carries an `(enqueuer, seq)` pair for **deduplication** (Erlang's
`next_seqno`): the SM tracks `enqueuer_seq[enqueuer]` and ignores any
`seq <= last_applied`, returning `{out_of_sequence}` for gaps. This gives
idempotent re-publish after a leader redirect.

### 4.2 State machine state

```text
struct QuorumStateMachine {
    buckets: Vec<VecDeque<Msg>>,       // len = max_priority + 1; index = priority
    priority_bitmap: u64,              // bit p set iff buckets[p] non-empty
    counts: Vec<usize>,                // counts[p] = len(buckets[p])
    checked_out: HashMap<MsgId, (Msg, ConsumerId, u8 /*priority*/)>,
    consumers: HashMap<ConsumerId, ConsumerState>, // incl. delivery_count
    enqueuer_seq: HashMap<EnqueuerId, u64>,
    policy: QueuePolicy,               // persisted — fixes recovery.rs:120
    last_applied: Option<u64>,
}
```

`ConsumerState { delivery_count: u64, outstanding: HashSet<MsgId>, credit: u16 }`.

```text
struct Msg {
    id: MsgId,
    priority: u8,
    body: Bytes,
    properties: BasicProperties,
    expiry_ts: Option<u64>,     // absolute ms; None = no expiry
    delivery_count: u64,        // increments only on consumer-side failure (§6.2)
}
```

### 4.3 Apply rules

- `Enqueue`: dedup by `(enqueuer, seq)`; else push to `buckets[priority]`,
  set bit, `counts[priority] += 1`. Store absolute `expiry_ts` on the msg
  (`now + min(policy.message_ttl, msg.expiration)`).
- `Checkout`/`Credit`: update consumer credit; record `delivery_count` baseline
  on checkout (QQ: `credited` mode initial count = credit;
  `simple_prefetch` → 0).
- `Settle`: drop from `checked_out`, free consumer credit, no count change
  (already dequeued at delivery time).
- `Return` (requeue): for each id, increment the msg's `delivery_count`; if
  `delivery_count > policy.delivery_limit` → dead-letter (`"delivery_limit"`)
  and drop; else move msg from `checked_out` back to `buckets[msg.priority]`
  **tail**; free credit. (Order: increment first, then decide — matches Erlang's
  failure-path check.)
- `Discard`: dead-letter the msg; drop from `checked_out`.
- `Purge`: clear all buckets + counts + bitmap.
- `QueryStats`: pure read of `counts` (or a snapshot field; see §5.2).

## 5. Priority queue (in SM)

### 5.1 Structure

`Vec<VecDeque<Msg>>` indexed by priority, plus a `u64` non-empty bitmap.
Max-priority clamp = **32** (matches `rabbit_fifo_pq.erl`'s 32-slot design,
keeps the bitmap in a single `u64`).

- `push(p, msg)`: `buckets[p].push_back`; `bitmap |= 1 << p`; `counts[p] += 1`.
- `pop()`: `let p = priority_bitmap.trailing_zeros()` (highest set bit =
  highest priority, since we store user priority directly and scan LSB→MSB by
  reversing; see note); pop `buckets[p].front`; clear bit when drained.

**Bit ordering**: store bit `(31 - p)` set for non-empty priority `p`
(`1 << (31 - p)`). Then `priority_bitmap.trailing_zeros()` returns the lowest
set bit number = the **highest** non-empty user priority. Mirrors
`rabbit_fifo_pq`'s `Priority = 31 - Priority0` inversion, giving O(1)
max-priority lookup. Same-priority order is strict FIFO via the `VecDeque`.

### 5.2 Per-priority counts

Maintained incrementally on every mutating command (push/pop/expire/return).
Exposed via `QueryStats` → `priority_lengths: [(u8, usize)]`. The
`QuorumQueue` actor aggregates and serves this to the management API
(`/queues/<name>` gains a `priority_lengths` field, matching the public
RabbitMQ convention).

## 6. The three required features

### 6.1 按优先级统计消息数
`counts: Vec<usize>` incremented/decremented on every mutation; `QueryStats`
returns the per-priority list; management API exposes `priority_lengths`.

### 6.2 修正重投递顺序 (requeue ordering — diverges from Erlang QQ)
- Current bug: classic `Nack{requeue:true}` does `messages.push_front(qm)`
  (`queue.rs:391`), which **jumps the queue regardless of priority**. Erlang QQ
  is worse: a separate `returns` FIFO is drained **before** the priority
  queue, flattening priority entirely.
- **Fix**: `Return` reintroduces the msg at `buckets[msg.priority]` **tail**
  (same-priority FIFO, no head-jump). The msg's persisted `delivery_count`
  increments; the next delivery sets `redelivered = delivery_count > 0`
  (fixing the hardcoded `false` at `channel.rs:698,837`).
- **Leader-change redelivery** (consumer disconnect / leader failover):
  `checked_out` msgs return to their bucket tails but **do NOT** increment
  `delivery_count` (Erlang's `DeliveryFailed=false` semantics — preserves
  `redelivered=false` for "never really attempted" deliveries). Only explicit
  `Return`/`Discard` from a consumer that actually received the msg counts.

### 6.3 优先级感知的消息过期
- At enqueue: `expiry_ts = now_ms() + min(policy.message_ttl, msg.expiration)`.
  Missing both → no expiry. `expiration` (per-msg) overrides queue TTL when
  smaller (Erlang: `min`).
- `expire_batch()` scans **all non-empty priority buckets' heads** via
  `take_while(now >= expiry_ts)` and dead-letters the expired prefix of each;
  decrements `counts[p]`. Crucially this is **cross-priority**: a non-expired
  high-priority head does not block expiry of a low-priority bucket's head.
- Next-expiry timer = `min` over all bucket heads' `expiry_ts`; drives the
  periodic `expire_batch`. (MVP: periodic tick every `sync_interval_ms`;
  min-heap optional optimization deferred.)

### 6.4 Delivery limit (companion to delivery_count)
`x-delivery-limit` (default **20**). On `Return`, if the msg's
`delivery_count > limit` → dead-letter with reason `"delivery_limit"` instead
of re-enqueuing. Stored in `policy`.

## 7. Cluster (multi-node)

### 7.1 Network fix (prerequisite)
- Delete the stub `ClusterNetwork`/`ClusterNetClient` in `rabbit-cluster/src/lib.rs`
  (its `append_entries`/`install_snapshot`/`vote` return `Unreachable`).
- Wire `create_single_node` to the real `ClusterTransport` in `network.rs`
  (TCP + 4-byte length prefix + JSON). Verify all three RPCs satisfy openraft
  0.9's `RaftNetwork` trait. A 2-node `append_entries` round-trip test gates
  this.

### 7.2 Cluster formation (dynamic join, CLI)
- New binary `rabbit-ctl` (and mirrored management endpoint) with:
  - `rabbit-ctl join-cluster --target <existing-node-addr>`
- Flow:
  1. New node boots standalone (single-member raft group for metadata).
  2. `join-cluster` calls target's `POST /cluster/join` with `{node_id, addr}`.
  3. Target runs `metadata_raft.add_learner(new_node)` then
     `change_membership(all_nodes ∪ {new_node}, promote=true)`.
  4. New node rejoins as voter; metadata group + every existing quorum-queue
     group add the node (queues add it as **learner**, catch up, then promote
     via membership reconciliation — see §7.4).
- Node identity: `RABBITMQ_RS_NODE_ID` (u64) + `RABBITMQ_RS_CLUSTER_BIND` (addr).

### 7.3 Leader routing
- Each `QuorumQueue` actor tracks its queue group's current leader
  (`raft.ensure_linearizable()` / `raft.metrics()`).
- Client publish/consume landing on a non-leader: the actor forwards the
  `client_write` to the leader (openraft leader-forwarding) and retries on
  `NotLeader`. MVP: forward at the actor layer; do not require clients to
  reconnect.

### 7.4 Membership reconciliation
Background task per quorum queue: if the cluster's metadata-member set differs
from the queue group's members, `add_learner` the missing nodes and
`change_membership` once caught up. MVP scope: learner-add + promote; no
active message rebalancing.

### 7.5 Failover redelivery
On leader change (openraft role transition), the new leader's
`QuorumStateMachine` already holds `checked_out`; a post-transition hook
re-runs delivery for those msgs (without incrementing `delivery_count` — §6.2).
Consumers connected to the old leader reconnect/rediscover; outstanding msgs
are redelivered with `redelivered=true` **only if** they had previously
reached a consumer (i.e. `delivery_count > 0`).

## 8. Persistence & recovery

- Each node: `<data_dir>/quorum_data/<queue_name>/` for that group's raft log
  + snapshot (openraft built-in storage, adapted to disk).
- Startup recovery: replay log (or load snapshot + tail) to rebuild
  `QuorumStateMachine`. Because `delivery_count`, `checked_out`, and `policy`
  live in the SM, they survive restart and leader change — the core quorum
  guarantee.
- Policy persistence: `UpdateConfig` is a raft command, so
  `x-max-priority`/`x-message-ttl`/`x-delivery-limit`/DLX survive restart
  (fixes `recovery.rs:120` defaulting policy on recovery).

## 9. Testing

### 9.1 State machine unit tests (pure, no network)
- Priority pop order (high → low); same-priority FIFO.
- `Enqueue` dedup by `(enqueuer, seq)`.
- `Return` reintroduces at original-priority tail, does not jump head.
- `delivery_count` increments on `Return`, not on leader-change redelivery.
- Cross-priority `expire_batch` (low-priority expired msg cleared while
  high-priority head is fresh).
- `delivery_limit` dead-letter.
- Counts (`priority_lengths`) accurate after each op.

### 9.2 Single-node integration tests (real AMQP, in-tree client)
- Mixed-priority publish → high priority consumed first.
- `nack requeue` → message returns to original-priority position (regresses
  current `push_front` bug).
- TTL with mixed priorities → low-priority expired msg cleared.
- Restart → `delivery_count`/messages restored.

### 9.3 Multi-node integration test (3 broker processes)
- 3 processes (distinct ports + data dirs).
- Node 1 bootstrap; `rabbit-ctl join-cluster` adds nodes 2, 3.
- Create a quorum queue (3 replicas), publish mixed-priority msgs → verify
  high-priority-first delivery.
- **Kill leader** → verify majority elects new leader, no message loss,
  `checked_out` msgs redelivered with correct `redelivered`.
- nack requeue + cross-priority TTL regress under multi-node.

## 10. Risks & open questions

- **R1 (network)**: `network.rs` JSON transport must satisfy openraft 0.9
  `RaftNetwork` exactly. If the existing impl is incomplete, this is the first
  plan milestone (gated by a 2-node append_entries round-trip test).
- **R2 (perf)**: sync `client_write` per publish across all nodes is the real
  QQ latency cost. Accepted (user decision). Single-node-then-multi phasing
  keeps early iteration fast.
- **R3 (requeue divergence)**: We intentionally diverge from Erlang QQ's
  `returns` queue to honor strict priority. Document in code comments + spec.
- **R4 (bitmap cap)**: 32-priority cap. `x-max-priority > 32` clamps with a
  warning. Sufficient for all real workloads (RabbitMQ classic caps at 255 but
  documents >10 as rarely useful).
- **R5 (CLI form)**: `rabbit-ctl` binary vs management-API-only. Decision: ship
  `rabbit-ctl` thin wrapper over the same management endpoint, so the cluster
  can be driven either way.

## 11. Phasing (implementation plan will detail)

1. Network fix + 2-node raft round-trip (metadata group).
2. `rabbit-quorum-queue` crate: SM + priority buckets + three features (single
   node, pure SM tests).
3. `QuorumQueue` actor + declaration wiring + single-node integration tests.
4. Dynamic join CLI + per-queue raft group across the cluster.
5. Leader routing/failover + 3-node integration test (kill leader).
6. Policy persistence + membership reconciliation (learner add).
