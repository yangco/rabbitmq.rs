# Performance — Quorum Read Offload + Stream Read-Ahead — Design Spec

Date: 2026-07-04
Status: Draft (pending review)
Refs: gap-analysis §6; openraft read semantics; RabbitMQ quorum queue
`rabbit_amqqueue:set_amqp_record`/delivery, stream `read_ahead`.

## 1. Goal

Close two §6 performance gaps honestly:

1. **Quorum read-path separation** — stats reads (`StatsQuery`, `Delete`/`Purge`
   counts) currently submit a `QueryStats` command through raft, paying a full
   commit + blocking the actor mailbox. The SM is directly readable; offload
   these reads off the raft path.
2. **Stream read-ahead** — the CREDIT handler reads synchronously from the
   store per credit and (incidentally) advances the subscriber offset past the
   entire scan window, dropping messages for low-credit/no-filter subscribers.
   Add a per-subscriber prefetch buffer + fix the offset-skip bug.

## 2. Scope

### In scope

- `QuorumStore` read accessors (`stats()`, `len()`) reading the SM under its
  read lock, no raft round-trip.
- `ForwardingRaft` surfaces `stats()` (local-SM read; non-leader reads slightly
  stale — acceptable for monitoring).
- `QuorumQueue` actor: `StatsQuery`, `Delete`, `Purge` use direct SM reads.
- `QuorumCommand::QueryStats` removed from the hot stats path (kept for any
  replicated-stats caller; the SM `apply` arm stays).
- Stream per-subscriber prefetch buffer (`prefetch: Vec<StreamRecord>` +
  `next_scan_offset`) with inline refill on CREDIT when low.
- Fix the CREDIT offset-skip bug (advance to last **delivered**, not last
  scanned; keep scanned-but-not-delivered in the prefetch buffer).
- `stream.read_ahead` config (default 200).

### Out of scope (deferred)

- **Quorum write batching** (pipelining multiple `Enqueue` into one raft
  `client_write`) — the bigger publish-throughput win, but a separate project
  with ordering/partial-failure concerns.
- **`Deliver` off raft** — `Deliver` is a replicated mutation recording
  checkout state for failover redelivery; keeping it on raft is a correctness
  requirement, not a bug. Not changed.
- **Stream background prefetch task** — inline refill on CREDIT is simpler and
  avoids connection-lifetime task management.
- **Lease reads / read-index** for strongly-consistent quorum reads.

## 3. Architecture

### 3.1 Quorum direct-SM reads

`QuorumStore` already reads the SM under `Arc<tokio::sync::RwLock<QuorumStoreInner>>`
(`storage.rs:106`); `priority_lengths()` proves the pattern. Add:

```rust
impl QuorumStore {
    /// (total len, per-priority counts) read directly from the SM (no raft
    /// round-trip). 对位: the SM is the source of truth for applied state.
    pub async fn stats(&self) -> (usize, Vec<(u8, usize)>) { ... }
    pub async fn len(&self) -> usize { ... }
}
```

Returns a tuple (no new shared type / no cross-crate lift — `QueueStats` stays
in `rabbit-server/src/queue.rs`; the actor wraps the tuple into it). The store
reads `inner.sm.priority_lengths()` + computes `len` (sum of priority counts).

`ForwardingRaft` (the leader-forwarding wrapper in `node_rpc.rs`) gains:

```rust
pub async fn stats(&self) -> (usize, Vec<(u8, usize)>) {
    // Read the local SM. On a follower this is the last-applied state (slightly
    // stale) — acceptable for monitoring; strongly-consistent reads still go
    // through submit().
    self.raft.store().stats().await
}
```

`QuorumRaft` already exposes `store()` (`raft_node.rs:222`).

### 3.2 QuorumQueue actor changes

In `quorum/actor.rs` `handle`:

- `StatsQuery { reply }` → `let s = state.raft.stats().await; reply.send(s)`
  instead of `state.raft.submit(QueryStats).await` + matching `ApplyOutcome::Stats`.
- `Delete`/`Purge` pre-count → `state.raft.stats().await.len` instead of
  `raft.submit(QueryStats)` for the count returned to the client. (`Purge` still
  submits the `Purge` write; only the pre-count read changes.)
- Everything else (`Publish`→`Enqueue`, `Deliver`, `Settle`, `CheckoutOne`,
  `Return`, `Discard`, `ExpireAndDrain`, `Failover`) unchanged — they are writes.

Net: stats reads no longer append to the raft log or block behind in-flight
writes via `client_write`.

### 3.3 Stream prefetch + offset-skip fix

`Subscriber` (`stream/mod.rs`) gains:

```rust
struct Subscriber {
    stream: String,
    offset: Offset,            // last DELIVERED + 1 (advance only on deliver)
    next_scan_offset: Offset,  // how far we've scanned into the log
    filter: ...,
    global_id, group: ...,
    /// Prefetched, filter-matching records ready for the next CREDIT.
    prefetch: Vec<StreamRecord>,
}
```

CREDIT handler (revised):

1. Ensure the prefetch buffer holds at least `read_ahead` matching records:
   while `prefetch.len() < read_ahead` and `next_scan_offset < next_offset`:
   read a window `W = max(read_ahead, credit*4)` from
   `raft.store().read_from(next_scan_offset, W)`, apply the filter, append
   matches to `prefetch`, advance `next_scan_offset` past the window.
2. Deliver up to `credit` records FROM `prefetch` (drain from front). Advance
   `offset` to the last delivered record's offset + 1.
3. Send the DELIVER frame with the drained bodies.

Key correctness change: `offset` advances only by the number **delivered**;
`next_scan_offset` tracks scanning. No message is skipped.

### 3.4 Config

- `stream.read_ahead` (u32, default 200) — prefetch window floor. Parsed in
  `config.rs`.

## 4. Data flow (stream CREDIT, post-change)

```
CREDIT(sub_id, credit=N) arrives
  → ensure_prefetch(sub, read_ahead):
       while prefetch.len() < read_ahead && next_scan_offset < next_offset:
          window = read_from(store, next_scan_offset, W)
          prefetch.extend(window.into_iter().filter(|r| matches(sub.filter, r)))
          next_scan_offset += W
  → drain = prefetch.drain(..min(N, prefetch.len()))
  → last_delivered = drain.last().offset
  → sub.offset = last_delivered + 1     // ← fix: was records.last() (skipped)
  → DELIVER(drain bodies)
```

For a no-filter subscriber, `prefetch` grows to `read_ahead`, every CREDIT
drains `min(N, prefetch.len())`, `offset` advances exactly by drained count —
no skips.

## 5. Files to modify

| File | Change |
|---|---|
| `rabbit-quorum-queue/src/storage.rs` | `QuorumStore::stats()`, `len()` |
| `rabbit-server/src/node_rpc.rs` | `ForwardingRaft::stats()` |
| `rabbit-server/src/quorum/actor.rs` | StatsQuery/Delete/Purge use direct reads |
| `rabbit-server/src/stream/mod.rs` | `Subscriber` prefetch + revised CREDIT + offset-skip fix |
| `rabbit-server/src/config.rs` | `stream.read_ahead` |

## 6. Testing

- **Unit** (inline):
  - `QuorumStore::stats()` agrees with a fresh SM after a sequence of applies.
  - Stream `Subscriber` prefetch: a no-filter subscriber with credit=1 over 10
    messages receives all 10 in order across 10 CREDITs (regression for the
    skip bug); a filtered subscriber only receives matches; prefetch refill
    respects `next_offset`.
- **Integration**: existing `stream_e2e`, `stream_replication`, quorum suites
  stay green. New `stream_readahead` (publish N, consume with small credit over
  many rounds, assert all received in order). Management `list_queues` stats
  path unchanged externally (same JSON).

## 7. MVP trade-offs (restated)

1. Quorum offload is stats-reads only; write batching deferred.
2. `Deliver` stays on raft (failover correctness).
3. Stream prefetch is inline-on-CREDIT (no background task).
4. `ForwardingRaft::stats()` reads local SM (stale-ok for monitoring).
