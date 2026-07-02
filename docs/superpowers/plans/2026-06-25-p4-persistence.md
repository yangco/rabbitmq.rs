> **SUPERSEDED 2026-07:** This plan built the `rabbit-queue-classic` SegmentStore, which has been removed. Quorum is now the only queue type. Kept as a historical record.

# P4 Implementation Plan: Persistence + Recovery + Queue Lifecycle

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:subagent-driven-development or superpowers:executing-plans. Steps use `- [ ]` for tracking. Tasks are tightly coupled (shared `MessageStore`/`Queue`/`Broker`/`Channel` state); per the SDD decision tree, execute inline with TDD + a final whole-branch review.

**Goal:** durable exchanges/queues/bindings and persistent messages survive a broker restart; fully-acked message segments are garbage-collected; exclusive/auto_delete queues are torn down correctly.

**Architecture:** A per-durable-queue `SegmentStore` (segment `.msg` files + fixed-size `.idx` index, whole-segment GC) implements a `BackingQueue` trait the `Queue` actor delegates to. A `meta.wal` append-only log persists durable metadata, replayed on startup. Broker startup recovers metadata + replays each durable queue's segments before listening. Exclusive/auto_delete queues are torn down on connection close / last-consumer-cancel.

**Tech Stack:** Rust workspace, `tokio`, `ractor`, `amqp-codec` (`BasicProperties::encode/decode` reused), std `std::fs`/`std::io` for storage. New dep: `tempfile` (dev-only, for recovery tests).

**Design spec:** `docs/superpowers/specs/2026-06-25-rabbitmq-rs-p4-persistence-design.md`

## Global Constraints

- AMQP 0-9-1 wire compat preserved; no regression to P1/P2/P3 tests.
- Storage under `<data_dir>` (default `./data`, override `RABBITMQ_RS_DATA`); per durable queue: `data/queues/<queue>/seg_NNNNN.msg` + `.idx`; metadata: `data/meta.wal`.
- Only **persistent** messages (`BasicProperties.delivery_mode == Some(2)`) to **durable** queues are written; all else stays in memory. Matches RabbitMQ.
- Per-publish `fsync` (逐条). Big-endian fixed-width integers in all on-disk records.
- Reuse `amqp_codec::generated::BasicProperties::{encode, decode}` for content-header property bytes.
- Every new module gets a `// 对位: <Erlang module>` comment; English comments/identifiers.
- TDD: failing test → impl → green → commit; one logical change per commit.
- Scope cuts (do NOT build): partial-segment GC/dead-keys, cross-queue msg_store dedup, WAL compaction, queue.unbind persistence, batch fsync, multiple vhosts.

---

## File Structure

**New files:**
- `rabbit-queue-classic/src/lib.rs` (rewrite from P0 stub) — `BackingQueue` trait, `SegmentStore`, record codec, recovery. This is the natural home (crate exists, mirrors `rabbit_classic_queue*`).
- `rabbit-server/src/storage.rs` — `MetaWal` (durable metadata append + replay) + `DataDir` paths.
- `rabbit-server/src/recovery.rs` — broker startup recovery orchestration (replay meta → spawn queues → load messages).
- `rabbit-server/tests/persistence.rs` — recovery + GC integration tests.

**Modified files:**
- `rabbit-server/src/broker.rs` — `Broker` knows the data dir; durable declare/bind append to meta.wal; expose recovery entry + queue teardown (exclusive/auto_delete).
- `rabbit-server/src/queue.rs` — `Queue` holds `Option<Box<dyn BackingQueue>>`; publish/deliver/ack delegate when durable; passes `delivery_mode`.
- `rabbit-server/src/channel.rs` — durable-aware declare/bind (route meta.wal append); record exclusive/auto_delete ownership for teardown.
- `rabbit-server/src/connection/reader.rs` — on close, tear down exclusive/auto_delete queues owned by this connection's channels.
- `rabbit-server/src/node_sup.rs` / `main.rs` — run recovery before listening; thread `data_dir`.

---

## Task 1: SegmentStore record codec + open/append (TDD)

**Files:** `rabbit-queue-classic/src/lib.rs`, `rabbit-queue-classic/Cargo.toml` (add `tempfile` dev-dep).

**Interfaces (Produces):**
- `pub trait BackingQueue: Send { fn append(&mut self, msg_id: MsgId, props: &BasicProperties, body: &[u8]) -> io::Result<()>; fn mark_delivered(&mut self, msg_id: MsgId) -> io::Result<()>; fn mark_acked(&mut self, msg_id: MsgId) -> io::Result<()>; }`
- `pub struct SegmentStore { dir: PathBuf, current_seg: u32, seg_entries: u32, ack_counts: HashMap<u32, u32>, total_counts: HashMap<u32, u32>, }`
- `pub const SEGMENT_MAX_ENTRIES: u32 = 2048;`
- `impl SegmentStore { pub fn create(dir: PathBuf) -> io::Result<Self>; pub fn append(...) -> io::Result<()>; }`
- `type MsgId = u64;` (re-export so the crate is standalone; the server's `MsgId` aliases it.)

Record format on disk:
- `.msg` record: `[len:u32 BE][msg_id:u64][props_len:u32][props_bytes][body_len:u32][body_bytes]` where `props_bytes = BasicProperties::encode` output. `len` = bytes after itself (msg_id..end).
- `.idx` entry: `[msg_id:u64][offset:u64][state:u8]`, 17 bytes; state 0=available.

- [ ] **Step 1: Write failing tests** (`#[cfg(test)] mod tests`):
  - `append_then_count_messages`: `SegmentStore::create(tmp)`; append 3 messages (props default, distinct bodies). Assert the current segment `.msg` file contains 3 records (read it back, parse `len`, count). Assert `.idx` has 3×17 bytes.
  - `append_rolls_new_segment_at_threshold`: append `SEGMENT_MAX_ENTRIES + 1` messages; assert `seg_00000.msg` has SEGMENT_MAX_ENTRIES records and `seg_00001.msg` exists with 1.
  - `properties_round_trip_through_bytes`: encode a `BasicProperties{delivery_mode:Some(2),content_type:Some("text/plain")}`, decode the bytes back, assert equal.
- [ ] **Step 2:** Run `cargo test -p rabbit-queue-classic` → red.
- [ ] **Step 3: Implement** `BackingQueue` trait + `SegmentStore::create`/`append` + the `.msg`/`.idx` writers (open files in append mode, write record, `flush`+`sync_all`). Maintain `current_seg`/`seg_entries`; roll segment when `seg_entries == SEGMENT_MAX_ENTRIES`. Track `total_counts[seg]`.
- [ ] **Step 4:** green.
- [ ] **Step 5:** commit `feat(queue-classic): SegmentStore append + record codec`.

## Task 2: mark_delivered / mark_acked + whole-segment GC (TDD)

**Files:** `rabbit-queue-classic/src/lib.rs`.

**Interfaces:** `SegmentStore` gains `mark_delivered(msg_id)` / `mark_acked(msg_id)` + an index of `msg_id → (seg, idx_slot)` to locate the `.idx` entry; `mark_acked` deletes the segment files when `ack_counts[seg] == total_counts[seg]`.

- [ ] **Step 1: Failing tests:**
  - `mark_acked_updates_index_state`: append msg_id=7; `mark_acked(7)`; read `.idx` entry, assert state==2.
  - `whole_segment_gced_when_all_acked`: append exactly SEGMENT_MAX_ENTRIES messages into seg_0, ack all; assert `seg_00000.msg` and `seg_00000.idx` no longer exist. Ack only some → files remain.
  - `mark_delivered_sets_state_1`: append, mark_delivered, read state==1.
- [ ] **Step 2:** red.
- [ ] **Step 3: Implement:** keep `msg_id → (seg, slot_index)` map; mark_* seeks to `slot_index*17 + 16` in `.idx`, writes state byte, `sync_all`. On ack, `ack_counts[seg]+=1`; if equals total → remove both files, drop map entries for that seg.
- [ ] **Step 4:** green.
- [ ] **Step 5:** commit `feat(queue-classic): ack/delivered index updates + whole-segment GC`.

## Task 3: SegmentStore recovery (open + replay) (TDD)

**Files:** `rabbit-queue-classic/src/lib.rs`.

**Interfaces:**
- `pub struct RecoveredMessage { pub msg_id: MsgId, pub properties: BasicProperties, pub body: Vec<u8> }`
- `impl SegmentStore { pub fn open(dir: PathBuf) -> io::Result<(SegmentStore, Vec<RecoveredMessage>)>; }` — scans `seg_*.idx` in segment order, for entries with `state != 2` reads the message from `.msg` at offset, collects them in (seg, slot) order; returns the live store (rebuilds `msg_id→(seg,slot)`, `ack_counts`, `total_counts`) ready for further appends.

- [ ] **Step 1: Failing tests:**
  - `recover_skips_acked_messages`: create store, append 3, ack the middle one; drop store; `open(dir)` → recovered has 2 messages in order with the acked one missing.
  - `recover_redelivers_delivered_state`: append 2, mark_delivered(1); `open` → both recovered (state 1 treated as available).
  - `recover_handles_gced_segment`: append SEGMENT_MAX to seg_0, ack all (files deleted), append 1 to seg_1; `open` → recovered has 1.
  - `recover_empty_dir`: `open` on fresh empty dir → recovered empty, store usable (next append creates seg_0).
- [ ] **Step 2:** red.
- [ ] **Step 3: Implement** `open`: list `seg_*.idx`, sort by seg number, for each read 17-byte slots; rebuild maps; for state!=2 read `.msg` at offset (parse record: len, msg_id, props via `BasicProperties::decode`, body). Return store + recovered vec.
- [ ] **Step 4:** green.
- [ ] **Step 5:** commit `feat(queue-classic): SegmentStore recovery`.

## Task 4: MetaWal (durable metadata append + replay) (TDD)

**Files:** `rabbit-server/src/storage.rs`, `rabbit-server/src/lib.rs` (add `pub mod storage;`).

**Interfaces:**
- `pub struct DataDir { pub root: PathBuf }` with `pub fn queues_dir(&self) -> PathBuf`, `pub fn meta_wal(&self) -> PathBuf`, `pub fn from_env() -> Self` (`RABBITMQ_RS_DATA` or `./data`).
- `pub enum MetaOp { DeclareExchange{name, exchange_type: u8 (0=direct..), durable: bool}, DeleteExchange{name}, DeclareQueue{name, durable, exclusive, auto_delete}, DeleteQueue{name}, Bind{queue, exchange, routing_key, arguments: FieldTable} }`
- `pub struct MetaWal { path: PathBuf }` with `fn append(&self, op: &MetaOp) -> io::Result<()>` (tagged record: `[op_tag:u8][...]`, all strings length-prefixed u16) and `fn replay(&self) -> io::Result<Vec<MetaOp>>`.

- [ ] **Step 1: Failing tests** (`storage.rs #[cfg(test)]`, tempfile):
  - `declare_queue_round_trips`: append `DeclareQueue{name:"q", durable:true, exclusive:false, auto_delete:false}`; replay → one op equal.
  - `bind_round_trips_with_arguments`: append a Bind with an arguments table containing `x-match=all`; replay → equal (FieldTable compared via its entries).
  - `multiple_ops_in_order`: append declare_exchange + declare_queue + bind; replay → 3 ops in order.
- [ ] **Step 2:** red.
- [ ] **Step 3: Implement** serialization (u16 length-prefixed strings, u8 bools, `FieldTable` via the codec's `write_table`/`read_table` from `amqp_codec::domain`). Replay reads until EOF.
- [ ] **Step 4:** green.
- [ ] **Step 5:** commit `feat(server): MetaWal durable-metadata log`.

## Task 5: Wire durability into Broker + Channel (declare/bind persist)

**Files:** `rabbit-server/src/broker.rs`, `rabbit-server/src/channel.rs`.

**Behavior:**
- `Broker` holds `data_dir: DataDir` + `meta_wal: MetaWal`. `declare_exchange`/`declare_queue`/`bind` (in Channel handlers) — when the entity is durable (exchange durable; queue durable; binding where the exchange is durable) — append the `MetaOp` to the meta.wal.
- `QueueDeclare` spawns the `Queue` actor and, if durable, creates its `SegmentStore` dir and passes a `Box<SegmentStore>` into the `Queue` actor's startup args.

**Interfaces (Produces):** `Broker::shared_with_data(data_dir)`; channel handlers call `broker.record_durable_exchange(...)` etc. (thin wrappers that update meta + memory).

- [ ] **Step 1: Failing test** (broker unit test with a temp data dir): declare a durable exchange + durable queue + bind via the Broker API; assert meta.wal has 3 ops; assert the queue dir exists.
- [ ] **Step 2:** red.
- [ ] **Step 3: Implement** the durable-recording wrappers + channel handler changes (only append when durable).
- [ ] **Step 4:** green; rerun P2/P3 messaging tests (non-durable path unchanged) — all pass.
- [ ] **Step 5:** commit `feat(server): persist durable metadata on declare/bind`.

## Task 6: Queue actor durable publish/deliver/ack (TDD)

**Files:** `rabbit-server/src/queue.rs`, `rabbit-server/src/channel.rs` (passes delivery_mode; passes backing into Queue args).

**Behavior:**
- `Queue` state gains `backing: Option<Box<dyn BackingQueue>>`.
- `Publish`: if `message.properties.delivery_mode == Some(2)` and `backing.is_some()` → `backing.append(msg_id, &properties, &body)`. (The Publish payload must now carry the full `properties`; currently it carries `ContentMessage` which has them — good.)
- `deliver_to` (manual-ack path): `backing.mark_delivered(msg_id)`.
- `Ack(msg_id)`: `backing.mark_acked(msg_id)`.

- [ ] **Step 1: Failing test** (in-process: durable queue backed by a real SegmentStore in a temp dir): publish 2 persistent messages, ack 1, drop, `SegmentStore::open` → 1 recovered (the unacked one). Assert the durable path wrote records; a transient message (delivery_mode absent) wrote nothing.
- [ ] **Step 2:** red.
- [ ] **Step 3: Implement** the backing delegation in `Queue::handle`. Add `delivery_mode` awareness.
- [ ] **Step 4:** green; P2/P3 tests still pass.
- [ ] **Step 5:** commit `feat(server): durable queue publishes/acks via BackingQueue`.

## Task 7: Recovery orchestration on startup (TDD)

**Files:** `rabbit-server/src/recovery.rs`, `rabbit-server/src/node_sup.rs`, `rabbit-server/src/main.rs`.

**Behavior:** `pub fn recover(broker: &SharedBroker, data_dir: &DataDir) -> io::Result<()>`:
1. `meta_wal.replay()` → apply ops to `broker` (declare durable exchange; for durable queue: spawn `Queue` with `SegmentStore::open` → enqueue recovered messages; bind).
2. Idempotent: re-running on an empty data dir is a no-op.
`NodeSup::pre_start` runs recovery (creates the shared `Broker` from `data_dir`) before `serve_listener`. `main.rs` resolves `DataDir::from_env()` and passes it.

- [ ] **Step 1: Failing test** (`tests/persistence.rs`): using the real broker accept loop with a temp data dir — declare durable exchange+queue+bind, publish 2 persistent, ack none, drop the broker; spin a fresh broker on the same data dir; basic.get → 2 messages recovered with correct bodies; transient publishes → 0.
- [ ] **Step 2:** red.
- [ ] **Step 3: Implement** `recover` + wire `NodeSup`/`main` to run it before listening. Expose a test entry `serve_listener_with_data(listener, broker, data_dir)` (broker pre-populated by recovery) for the test.
- [ ] **Step 4:** green.
- [ ] **Step 5:** commit `feat(server): broker startup recovery (meta + messages)`.

## Task 8: Queue lifecycle — exclusive + auto_delete teardown (TDD)

**Files:** `rabbit-server/src/channel.rs`, `rabbit-server/src/connection/reader.rs`, `rabbit-server/src/broker.rs`.

**Behavior:**
- `Channel` records `(queue_name, exclusive, auto_delete)` for queues it declared, exposed via a `ChannelMessage::OwnedQueues` query or a field the reader can read on close. Simpler: the channel, on `Close`, sends the list of its exclusive/auto_delete queue names back to the reader → reader asks `Broker` to tear them down.
- `Broker::teardown_queue(name)`: stop the queue actor, remove from `queue_actors` + meta; if non-durable remove its dir; for durable, leave dir (persisted). Append `DeleteQueue` to meta.wal.
- auto_delete: when the queue's last consumer cancels, the queue actor signals teardown (the Channel's `CancelConsumer` path triggers it if consumer_count hits 0).

- [ ] **Step 1: Failing test:** declare an `exclusive` queue on a connection; close the connection; reconnect; `queue_declare(passive=true)` on that name → server returns NOT_FOUND (queue gone). And: auto_delete queue, consume then cancel → second consume fails.
- [ ] **Step 2:** red.
- [ ] **Step 3: Implement** ownership tracking + teardown. (Passive declare: add `passive` handling to `QueueDeclare` — lookup only, reply NOT_FOUND as channel.close(404) if absent.)
- [ ] **Step 4:** green; P2/P3 tests still pass.
- [ ] **Step 5:** commit `feat(server): exclusive/auto_delete queue teardown on close`.

## Task 9: Persistence integration tests + pika restart smoke

**Files:** `rabbit-server/tests/persistence.rs`, `rabbit-server/tests/pika_persistence.py`.

- [ ] **Step 1: Write** `persistence.rs`: (a) restart recovers persistent messages; (b) transient not recovered; (c) full-segment GC deletes a seg file (publish ≥SEGMENT_MAX persistent, ack all, restart, assert seg_00000 gone). Use the real accept loop with a temp data dir; "restart" = drop broker task + create a fresh one on the same dir.
- [ ] **Step 2: Write** `pika_persistence.py`: declare durable exchange+queue+bind; publish persistent; close; (operator restarts `cargo run` against same data dir); reconnect; consume → recovered.
- [ ] **Step 3:** Run `cargo test --workspace` (green) + the pika script against a manually-restarted broker (PASS).
- [ ] **Step 4:** commit `test(server): P4 persistence recovery + GC + pika restart smoke`.

---

## Verification (end-to-end)

```powershell
cargo build --workspace
cargo test --workspace
# pika restart smoke (two broker runs, same data dir):
$env:RABBITMQ_RS_DATA=".\pika-data"
cargo run -p rabbit-server        # run 1: a publish script populates; stop it
python rabbit-server/tests/pika_persistence.py consume   # run 2 (broker already restarted)
```

**P4 done when:** restart recovers persistent messages (not transient), full-segment GC deletes segment files, exclusive/auto_delete queues tear down, pika publish→restart→consume passes, `cargo test --workspace` green.

## Notes / risks
- `BasicProperties::encode/decode` operate on a `BufMut`/`&[u8]` cursor — wrap them to capture just the properties bytes (not the class-id/weight/body-size of a content-header frame). Verify the exact byte layout in `amqp-codec/src/generated.rs` Task 1.
- Per-publish `fsync` is correct but slow; acceptable for MVP tests. Batch fsync is a scope cut.
- Recovery spawns `Queue` actors synchronously at startup before listening; if a store dir is huge this blocks startup — acceptable for MVP, note for later async recovery.
- `MsgId` is per-queue monotonic and persists in the index; on recovery the queue's `next_msg_id` must continue past the max recovered id (set it = max recovered + 1).
- WAL has no compaction; a declare-then-delete loop grows it. Scope cut; note in ledger.
