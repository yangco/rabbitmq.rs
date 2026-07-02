# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Rust port of RabbitMQ's AMQP 0-9-1 broker core (`rabbitmq-server/deps/rabbit` in Erlang). The reference Erlang source is under `rabbitmq-server/` (read-only, git-ignored from this repo). Every Rust module that ports an Erlang module has a `// 对位: <Erlang module>` citation comment. Comments and identifiers are in English.

**Status:** MVP + multi-node quorum. Quorum queue is the only queue type (classic/mirrored queues removed) — Raft-replicated, disk-backed, with strict priority, leader auto-forwarding, kill-leader failover, and single- + multi-node restart recovery. Four exchange types, publisher confirms, per-consumer prefetch, basic.get. Real pika clients interoperate.

## Build / Test / Run

```bash
cargo build --workspace              # build all 5 crates
cargo test --workspace               # run all tests
cargo test -p rabbit-server --test messaging    # run one integration test file
cargo test -p amqp-codec -- --exact  # run a single crate's tests
cargo run -p rabbit-server           # start broker on 0.0.0.0:5672
RABBITMQ_RS_DATA=./data cargo run -p rabbit-server   # custom data dir
RUST_LOG=info cargo run -p rabbit-server             # with logging
```

pika smoke tests (require `pip install pika` + a running broker):
```bash
python rabbit-server/tests/pika_smoke.py            # handshake + channel
python rabbit-server/tests/pika_messaging.py         # publish/consume/ack
python rabbit-server/tests/pika_persistence.py publish  # then restart broker
python rabbit-server/tests/pika_persistence.py consume  # verify recovery
python rabbit-server/tests/pika_confirms_qos.py      # confirms + prefetch
```

Regenerate the AMQP codec (after spec changes — rare):
```bash
cargo run -p amqp-codec-gen    # reads rabbitmq-server/deps/rabbitmq_codegen/amqp-rabbitmq-0.9.1.json
```

## Architecture

**5-crate workspace** (resolver 2, edition 2021, Rust ≥1.80). Dependencies flow top-down: `rabbitmq-common` ← `amqp-codec` ← `rabbit-core`; `rabbit-quorum-queue` (Raft SM) and `rabbit-cluster` (metadata Raft) sit alongside; `rabbit-server` depends on all of them. **Quorum is the only queue type** — classic/mirrored queues were removed (the `rabbit-queue-classic` SegmentStore crate is gone).

| Crate | Role | Key files |
|---|---|---|
| `rabbitmq-common` | Shared types: `ExchangeType`, `AmqpError`, AMQP constants | `src/lib.rs` |
| `amqp-codec` | AMQP 0-9-1 frame + method codec (codegen-driven from RabbitMQ's JSON spec) | `src/{domain,error,frame,generated}.rs` |
| `amqp-codec-gen` | Build tool: reads `amqp-rabbitmq-0.9.1.json` → emits `amqp-codec/src/generated.rs` (66 methods, content-header properties, bit-packed arg encode/decode) | `src/main.rs` |
| `rabbit-core` | Pure routing: `Metadata` (exchanges/queues/bindings), `route()` / `route_with_headers()` for direct/fanout/topic/headers | `src/metadata.rs` |
| `rabbit-quorum-queue` | Quorum queue Raft state machine: `QuorumStateMachine` (priority buckets, delivery, TTL/DLX, basic.get), `QuorumStore` (disk-backed openraft log+SM storage) | `src/{types,priority,state,storage,raft_node}.rs` |
| `rabbit-cluster` | Khepri: Raft-replicated metadata store (KhepriStore, 对位 RabbitMQ 4.2 Khepri) — exchanges/queues/bindings/streams declarations, disk-backed + log replay | `src/{lib,network}.rs` |
| `rabbit-server` | The broker binary + lib: supervision tree, TCP listener, connection/channel actors, the `QuorumQueue` actor, unified node-RPC transport, startup recovery | `src/{broker,channel,queue,node_sup,recovery,storage,content,node_rpc,management}.rs`, `src/quorum/{mod,actor}.rs`, `src/connection/{mod,auth,reader,writer,heartbeat}.rs` |

### Actor topology (ractor + tokio)

```
NodeSup (top actor)
 └─ serve_listener(TcpListener, SharedBroker)
     └─ per connection: ConnectionReader actor + ConnectionWriter actor
         └─ per channel: Channel actor(s)
 └─ per queue: Queue actor(s)  (spawned lazily on queue.declare)
```

- **ConnectionReader** (`connection/reader.rs`): owns `OwnedReadHalf`; read-loop task feeds `ProtocolHeader` / `InboundFrame` / `ConnectionClosed` messages; handshake state machine (`WaitingHeader→Starting→Securing→Tuning→Opening→Running`); forwards content frames to channels; heartbeat sender + watchdog.
- **ConnectionWriter** (`connection/writer.rs`): owns `OwnedWriteHalf`; serializes all outbound `WriteFrame` messages through a single actor (prevents socket interleaving).
- **Channel** (`channel.rs`): AMQP method dispatch (declare/bind/publish/consume/get/ack/nack/reject/delete/purge/confirm.select/qos); content assembly state machine; per-channel `delivery_tag` + `publish_seq`; publisher-confirm tracking.
- **Queue** (`queue.rs`): in-memory backlog + consumers; round-robin delivery with per-consumer prefetch gating; `BackingQueue` delegation for durable persistent messages; auto_delete/exclusive lifecycle.
- **Broker** (`broker.rs`): `Arc<RwLock<Broker>>` shared across all connections; composes pure `Metadata` (rabbit-core) with live `HashMap<String, ActorRef<QueueMessage>>`; durable metadata WAL (`storage.rs`); `route_actors_with_headers`.
- **Recovery** (`recovery.rs`): async; replays `meta.wal` + `SegmentStore::open` per durable queue on startup, before the listener accepts connections.

### Content-header property flags

The AMQP 0-9-1 property-flags word maps property index `i` → bit `(15 - i)` with continuation at bit 0 (matching RabbitMQ/pika wire format). The codegen produces `BasicProperties::encode`/`decode` in `generated.rs`. **Do not change this mapping** — it was a hard-won fix (was `14-i` / bit-15, which silently broke all real clients).

### Key invariants

- `delivery_tag` is per-channel (1-based); `MsgId` is per-queue (1-based). They are decoupled. `Channel.unacked[delivery_tag] = (queue_actor, msg_id)` routes acks back.
- Publisher confirms: `publish_seq` is per-channel (1-based, separate from `delivery_tag`). The QuorumQueue actor replies `Confirmed(seq)` after the raft `Enqueue` commits; channel decrements `unconfirmed[seq]` → `basic.ack` when zero.
- **Quorum is the only queue type.** Every queue is raft-replicated + disk-backed (`<data>/quorum/<name>/store.json`); the `durable` flag and `delivery_mode` are accepted but every message survives restart (no transient/classic distinction). `x-queue-type=classic` is accepted but downgraded (warn); `exclusive` declares are rejected (406).
- Leader routing: a write landing on a non-leader node auto-forwards to `current_leader` via the unified node-RPC transport (`NodeRpc::QuorumCmd`). `submit_with_forward` waits out the post-bootstrap election window.
- The metadata raft (`<data>/cluster/`) is also disk-backed; on reopen its SM rebuilds by replaying the log. Queue declarations replicate so every node spawns a local replica via reconciliation.

### Testing

- **Unit tests**: inline `#[cfg(test)] mod tests` per module (routing, content assembly, auth, tune negotiation, heartbeat, MetaWal, quorum SM/storage/priority).
- **Integration tests** (`rabbit-server/tests/`): deterministic Rust AMQP clients that drive the real broker via `serve_listener` + temp data dirs. No external deps.
  - `handshake.rs`: connection + channel lifecycle.
  - `messaging.rs`: all 4 exchange types + publish/consume/get/ack/nack/prefetch/confirms/delete/purge/ttl/dlx/tx (all on quorum queues).
  - `persistence.rs`: restart recovery + auto_delete teardown + torn-WAL tolerance.
  - `quorum_*.rs`: quorum-specific — priority/requeue/TTL, leader forwarding, raft replication, 3-node kill-leader failover, stats, restart, basic.get.
- **pika smoke tests** (`.py`): real-client wire-compat verification, run manually.

### Design docs & plans

- `plan.md` — top-level roadmap (P0–P5 + hardening), all phases checked off.
- `docs/superpowers/specs/` — per-phase design specs.
- `docs/superpowers/plans/` — per-phase implementation plans.

## Conventions

- Every ported module: `// 对位: <Erlang module path>` citation.
- Per-phase: brainstorm → spec (`docs/superpowers/specs/`) → plan (`docs/superpowers/plans/`) → inline TDD + opus whole-branch review.
- Tests drive the design: write the failing test, implement, green, commit (atomic per-feature commits).
- `rabbitmq-server/` is read-only Erlang reference — never modify; it's git-ignored from this repo.
