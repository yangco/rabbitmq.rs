# Stream Queue — Design Spec

Date: 2026-07-02
Status: Draft (pending review)
Refs: `rabbit_stream.erl`, `rabbit_stream_coordinator.erl`,
`rabbit_stream_manager.erl`, `osiris` (read-only Erlang reference under
`rabbitmq-server/`); the existing `stream-codec` crate +
`rabbit-server/src/stream/mod.rs`.

## 1. Goal

Implement **Stream Queue** — an append-only, replicated, retention-managed
log queue type — faithful to RabbitMQ's Stream implementation. Streams
become a real queue type: shared across connections, persisted, Raft-
replicated across the cluster, with server-side offset tracking and
retention.

This fixes the current `stream/mod.rs` core bug: each connection builds
its own in-memory log (`Arc::new(HashMap::new())` inside
`handle_connection`), so a publisher on one connection and a subscriber
on another never share a log.

Phase 1 + 2 of the stream roadmap (per the gap analysis at
`docs/gap-analysis-vs-rabbitmq-4.2.md`): the `osiris`-core raft state
machine **and** the coordinator/manager that place each stream's raft
group across the cluster and route clients to its leader.

## 2. Scope

### In scope
- New crate `rabbit-stream`: `StreamStateMachine` (append-only log SM) +
  `StreamStore` (disk-backed openraft v2 storage), mirroring
  `rabbit-quorum-queue`'s shape.
- One raft group per stream (members = all cluster nodes), reusing the
  unified `node_rpc` transport (new `NodeRpc::Stream { stream, rpc }`
  variant, mirroring `NodeRpc::Quorum`).
- Stream declarations replicated via the existing metadata raft
  (`MetaRequest::DeclareStream`), so every node spawns a local replica
  via reconciliation — the coordinator/manager, mirroring how quorum
  queues already work.
- Protocol rewiring: `stream/mod.rs` reads a process-wide
  `StreamRegistry` (raft handles keyed by stream name) instead of a
  per-connection log; all connections share the same replicated log.
- Server-side offset tracking; retention (`max-length-bytes`, `max-age`);
- Disk-backed restart recovery (per-stream `StreamStore::open`, metadata
  raft replay of `DeclareStream`, reconciliation reopens each stream).
- Leader auto-forwarding (reuse `node_rpc`'s forward wrapper, mirrored
  for the stream type config).

### Out of scope (Phase 3, a later spec)
- Stream filter expressions (SQL / Bloom) — 4.2 high-selectivity filtering.
- Single active consumer.
- Dead-letter streams.
- `stream.read_ahead` prefetch tuning (the protocol-level read path uses
  a simple credit-gated push).

## 3. Architecture

Mirrors the proven quorum-queue pattern; RabbitMQ-faithful in
decomposition (osiris = per-stream raft SM; coordinator/manager = replica
placement + leader routing; Khepri = stream metadata — we reuse the
existing metadata raft as the Khepri analog, exactly as quorum does).

```
stream client (:5552) ──► stream/mod.rs (per-connection protocol loop)
                              │  reads a process-wide StreamRegistry
                              ▼  (raft handles, keyed by stream name)
                     submit(StreamCommand)   [leader? local : forward]
                              │
                     StreamStateMachine.apply()
                       ├─ dedup by (publisher, publishing_id); else append
                       ├─ assign offset = first_offset + log.len()
                       ├─ retention trim (max-length-bytes / max-age)
                       └─ offsets table for server-side offset tracking
```

## 4. `StreamStateMachine` + `StreamStore` (osiris core)

New crate `rabbit-stream`. Pure SM (no IO). 对位: osiris writer.

### 4.1 Records + state

```text
struct StreamRecord {
    offset: u64,
    publisher: u64,         // enqueuer identity for dedup
    publishing_id: u64,     // per-publisher monotonic id
    body: Bytes,
    properties: Bytes,      // AMQP-encoded BasicProperties (opaque to SM)
    timestamp_ms: u64,      // for max-age retention
}

struct StreamConfig {
    max_length_bytes: Option<u64>,   // x-max-length-bytes
    max_age_ms: Option<u64>,          // x-max-age
}

struct StreamStateMachine {
    log: Vec<StreamRecord>,                  // a record's offset = first_offset + (its 0-based index); the first record has offset = first_offset
    seen: HashSet<(u64, u64)>,               // (publisher, publishing_id) dedup
    offsets: HashMap<(String, String), u64>, // (consumer_name, stream) server-side offset
    first_offset: u64,                       // retention window start (monotonic)
    config: StreamConfig,
}
```

### 4.2 Commands (`StreamCommand`)

- `Append { publisher, publishing_id, body, properties }` — 对位 osiris `append/3`.
  Dedup by `(publisher, publishing_id)` (idempotent re-publish after leader
  redirect); else append with `offset = first_offset + log.len()` (log.len()
  counted before the append, so the first record gets `first_offset`), trim head
  per `max_length_bytes`. Returns `Appended { offset }` (duplicates return
  the original offset).
- `StoreOffset { name, stream, offset }` — 对位 rabbit_stream server-side
  offset; writes `offsets[(name, stream)] = offset`.
- `QueryOffset { name, stream }` — read-side; apply returns the stored offset
  (or 0). Goes through raft apply so the read is linearizable.
- `Expire` — periodic tick: trim head records older than `max_age`, advancing
  `first_offset`. 对位 osiris retention tick.

### 4.3 `StreamStore`

对位 `QuorumStore` (`rabbit-quorum-queue/src/storage.rs`):
- openraft v2 `RaftLogStorage` + `RaftStateMachine` impls, backed by
  `StreamStateMachine`.
- Disk persistence at `<data>/stream/<name>/store.json` (write-through on
  every mutation, tmp + rename), `open(dir)` reloads on restart.
- `is_empty()` + `configured()` (for the `bootstrap_group_with`/
  `join_group_with` skip-initialize-on-restart + seed-UpdateConfig-once
  pattern already established for quorum).

Key invariant: **append-only; ack does not delete.** Consumers read by
offset and may replay; retention only advances `first_offset`, never
removes middle records.

## 5. Per-stream raft group + transport + Registry

### 5.1 Per-stream raft group
Each stream is its own consensus group, members = all cluster nodes. Same
shape as quorum queues. `StreamRaft::bootstrap_group_with` /
`join_group_with` carry an optional persistence dir and skip `initialize`
on restart.

### 5.2 Unified transport (reuse `node_rpc`)
New envelope variant mirroring the existing `Quorum` variant:

```text
enum NodeRpc {
    ClusterMeta(...),
    Quorum { queue, rpc },
    Stream { stream: String, rpc: StreamRpc },   // NEW
}
```

`StreamRpc` = `AppendEntriesRequest<StreamTypeConfig>` / `VoteRequest` /
`InstallSnapshotRequest`, with typed replies — same shape as `QuorumRpc`.

`rabbit-stream` exposes `StreamFactory { stream: String }`
(`RaftNetworkFactory<StreamTypeConfig>`) + a `submit_with_forward` /
`ForwardingRaft` mirror of `node_rpc`'s quorum forward path, so a client
connected to any node can publish/subscribe.

### 5.3 Process-wide `StreamRegistry`
`Arc<RwLock<BTreeMap<String, Raft<StreamTypeConfig>>>>` — the stream analog
of `QuorumRaftRegistry`. `serve_node_rpc` dispatches inbound `Stream` RPCs
to the local handle for that stream. Held by the broker (alongside
`quorum_registry`) and threaded through `NodeSupArgs` / `serve_stream`.

## 6. Coordinator / manager (reuse metadata raft)

### 6.1 Stream declarations replicated
New `MetaRequest::DeclareStream { name, max_length_bytes, max_age_ms }`
(+ `DeleteStream { name }`). `MetaStateMachine.streams:
BTreeMap<String, StreamConfig>` + `MemStore::get_streams()` — the exact
pattern already used for `queue_types`.

### 6.2 Replica placement + reconciliation
On `CREATE_STREAM`, the broker submits `DeclareStream` (replicated). Each
node's reconciliation loop (the stream analog of
`reconcile_quorum_queues`, 250ms) sees a stream in the replicated
metadata without a local actor and spawns one: `min(voter)` seeds
(`bootstrap_group_with`), others join (`join_group_with`). Registration
into the `StreamRegistry` lets inbound RPCs dispatch.

### 6.3 Leader routing
`submit_with_forward` resolves `current_leader` from the per-stream raft
metrics and forwards — same mechanism as quorum.

## 7. Protocol rewiring (`stream/mod.rs`)

The per-connection log is removed. `handle_connection` instead holds a
reference to a process-wide `SharedStreams` (an `Arc` injected by
`serve_stream`) that resolves stream name → `StreamRaft` handle (via the
`StreamRegistry`) + per-connection subscriber cursors.

Protocol command → SM mapping:

| Stream protocol command | Action | Result |
|---|---|---|
| `CREATE_STREAM { stream, args }` | broker submits `DeclareStream`; seed/join per-stream raft group | `CreateStreamOk` |
| `DELETE_STREAM` | metadata raft `DeleteStream` + stop local actor | `DeleteStreamOk` |
| `DECLARE_PUBLISHER { publisher, stream }` | record mapping (dedup key source) | `PublisherOk`; `QueryPublisherSequence` returns the publisher's max `publishing_id` |
| `PUBLISH { publisher, publishing_id, body }` | `submit(Append)` → dedup + append | implicit `PublishConfirm` keyed by `publishing_id` |
| `SUBSCRIBE { stream, offset_spec, consumer_name? }` | register subscriber; if `consumer_name`, `submit(QueryOffset)` for start | `SubscribeOk` |
| `CREDIT` | unlock `Deliver` push for this subscriber (flow control) | — |
| `STORE_OFFSET { name, stream, offset }` | `submit(StoreOffset)` | persisted silently (no explicit reply) |
| `QUERY_OFFSET { name, stream }` | `submit(QueryOffset)` | `QueryOffsetResponse(offset)` |

### 7.1 Delivery driving
Each subscriber keeps a cursor `next_offset`. `offset_spec` resolves the
start: `FIRST` = `first_offset`, `NEXT` = `first_offset + log.len()`,
`OFFSET n` = `n`, `LAST` = `log.len() - 1`. On `CREDIT`, read forward
from `next_offset` out of the `StreamStore` log, emit `Deliver` frames,
advance `next_offset`. Reads do not delete — subscribers can replay by
re-`SUBSCRIBE` at an earlier offset. A read before `first_offset` returns
`OffsetOutOfRange` (对位 rabbit_stream).

## 8. Retention

- On `Append`: if `max_length_bytes` is set and the cumulative body size
  exceeds it, drop head records (advance `first_offset`) until under the
  cap.
- Periodic `Expire` tick (every 200ms, reusing the Sync-tick cadence):
  drop head records whose `timestamp_ms` is older than `max_age`, advancing
  `first_offset`.
- `first_offset` is monotonic; it never moves backward.

## 9. Restart recovery

- `StreamStore::open(dir)` reloads each stream's log +
  offsets + `first_offset` from `<data>/stream/<name>/store.json`.
- The metadata raft replays `DeclareStream` on restart (disk-backed
  `MemStore` + log replay rebuilds the SM, the established pattern).
- The reconciliation loop re-spawns each stream's actor
  (`StreamRaft::bootstrap_group_with`/`join_group_with`, skip `initialize`
  when the store is non-empty).
- `recovery.rs` gains a `Stream` branch mirroring the quorum branch:
  `<data>/stream/<name>/` exists → reopen the stream actor.

## 10. Testing (TDD)

1. **Pure SM unit tests** (no network): append dedup; `max_length_bytes`
   head-trim; `max_age` `Expire` head-trim; `StoreOffset`/`QueryOffset`
   round-trip; `first_offset` monotonic + out-of-range detection.
2. **2-node stream replication** (mirror `quorum_replication.rs`): A
   seeds, B joins; A `Append` → B's store sees the record.
3. **Protocol end-to-end** (mirror `quorum_priority.rs`): publish on one
   connection, subscribe on another (the per-connection-isolation bug
   assertion); offset store/query; retention head-trim.
4. **Restart recovery** (mirror `quorum_restart.rs`): publish → drop
   broker → `recover()` reopens → subscribe replays surviving records.

## 11. Risks / open questions

- **R1 (transport):** the new `NodeRpc::Stream` variant must not disturb
  the existing `ClusterMeta`/`Quorum` dispatch — same enum-extension
  pattern that already added `Quorum`, low risk.
- **R2 (perf):** sync `submit` per publish across the cluster is the real
  RabbitMQ stream latency cost (accepted, as for quorum). The
  `publishing_id` dedup makes leader-redirect retries idempotent.
- **R3 (delivery driving):** a subscriber's `Deliver` push reads from the
  local `StreamStore`; on a follower the log is only eventually-consistent
  with the leader. MVP: subscribers connect to the leader (the
  reconciliation + `submit_with_forward` model implies leader-side
  handling); follower-subscribe staleness is a known Raft-read nuance noted
  here, not solved.
- **R4 (offset semantics):** `Offset`/`QueryOffset` go through raft apply
  for linearizability — heavier than RabbitMQ's offset-tracking stream but
  simpler and correct for MVP.

## 12. Phasing (implementation plan will detail)

1. `rabbit-stream` crate: `StreamStateMachine` + `StreamStore` + pure SM
   tests (single-node).
2. `node_rpc`: `NodeRpc::Stream` + `StreamFactory` + forward wrapper;
   `StreamRegistry`; 2-node replication test.
3. Metadata raft `DeclareStream`/`DeleteStream` + `streams` map +
   reconciliation; protocol rewiring (`stream/mod.rs` shared log +
   command mapping); end-to-end + restart tests.
