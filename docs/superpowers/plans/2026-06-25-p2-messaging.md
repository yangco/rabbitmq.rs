# P2 Implementation Plan: Single-Node In-Memory Messaging

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:subagent-driven-development or superpowers:executing-plans. Steps use `- [ ]` for tracking. Tasks here are tightly coupled (shared Channel/Metadata/Queue state); per the SDD decision tree they are best executed inline with TDD + a final whole-branch review.

**Goal:** AMQP 0-9-1 single-node in-memory messaging — direct/fanout exchanges, queue declare/bind, basic.publish/consume/get/ack — so a real pika client can send and receive end-to-end.

**Architecture:** Each queue is a `ractor` actor (faithful to `rabbit_amqqueue_process`); exchange/queue/binding metadata is a shared `Arc<RwLock<Metadata>>` created once at the broker level and passed to every Channel. The Channel actor (extended from P1) assembles publish content, routes via the metadata, and coordinates consume/get/ack with Queue actors. `delivery_tag` is assigned per-channel (matches `rabbit_channel`); Queue tracks messages by its own `MsgId`.

**Tech Stack:** Rust workspace, `ractor` 0.15, `tokio` 1, `amqp-codec` (P0), `rabbit-core`/`rabbit-server`. Existing `Frame`/`AmqpMethod`/`*Args` types from `amqp_codec::generated`.

**Design spec:** `docs/superpowers/specs/2026-06-25-rabbitmq-rs-p2-messaging-design.md`

## Global Constraints

- AMQP 0-9-1 wire compatibility: real pika must work. All AMQP method structs come from `amqp_codec::generated` (`BasicPublishArgs`, `BasicConsumeArgs`, `QueueDeclareArgs`, etc.) — use their exact field names; do not redefine.
- Every new module gets a `// 对位: <Erlang module>` citation comment (project convention from P0/P1).
- Comments and identifiers in English (per `rabbitmq-server/AGENTS.md` style guide the project follows).
- TDD: write the failing test first, run it red, implement, run green, commit. One logical change per commit.
- Scope fence (do NOT implement in P2): basic.qos/prefetch (P5), mandatory/basic.return, durable/persistent (P4), tx, publisher confirms (P5), `amq.*` reserved-name enforcement, strict declare equivalence checking, topic/headers (P3).
- Concurrency: all outbound writes go through the connection's `ConnectionWriter` actor (single writer per connection) — never write to the `WriteHalf` from a Channel/Queue actor directly.

---

## File Structure

**New files:**
- `rabbit-core/src/metadata.rs` — `Exchange`, `Binding`, `QueueMeta`, `Metadata`, `route()` (pure).
- `rabbit-server/src/queue.rs` — `Queue` actor + `QueueMessage` + `Consumer` + `QueuedMessage`.
- `rabbit-server/src/content.rs` — pure content-assembly state machine (`ContentAssembler`).
- `rabbit-server/tests/messaging.rs` — deterministic integration tests.

**Modified files:**
- `rabbit-core/src/lib.rs` — `pub mod metadata;`, re-exports.
- `rabbit-server/src/channel.rs` — extend `ChannelMessage`, `Channel`/`ChannelState` with content frames, declare/bind/consume/get/ack; hold `Arc<RwLock<Metadata>>`.
- `rabbit-server/src/connection/reader.rs` — forward `Header`/`Body` frames to the channel actor in `Running`; pass `metadata` Arc to spawned channels.
- `rabbit-server/src/connection/mod.rs`, `node_sup.rs`, `main.rs` — create + thread the shared `Arc<RwLock<Metadata>>`.

---

## Task 1: Metadata + routing (pure, TDD)

**Files:**
- Create: `rabbit-core/src/metadata.rs`
- Modify: `rabbit-core/src/lib.rs` (add `pub mod metadata;`)

**Interfaces (Produces):**
- `pub struct Exchange { pub name: String, pub exchange_type: ExchangeType, pub durable: bool }`
- `pub struct Binding { pub queue: String, pub routing_key: String }`
- `pub struct QueueMeta { pub name: String, pub durable: bool, pub exclusive: bool, pub auto_delete: bool }`
- `pub struct Metadata { exchanges: HashMap<String, Exchange>, queues: HashMap<String, QueueMeta>, bindings: HashMap<String, Vec<Binding>> }`
  - methods: `new()`, `declare_exchange(e)`, `declare_queue(meta)`, `bind(queue, exchange, routing_key)`, `lookup_queue`, `queue_exists`
- `pub fn route(meta: &Metadata, exchange: &str, routing_key: &str) -> Vec<String>` — returns target queue names:
  - `exchange == ""` → `[routing_key]` if a queue named `routing_key` exists, else `[]`.
  - fanout → all distinct queue names bound to `exchange`.
  - direct → distinct queue names of bindings whose `routing_key == routing_key`.

(Consumes: `rabbitmq_common::ExchangeType`.)

- [ ] **Step 1: Write failing tests** in `rabbit-core/src/metadata.rs` `#[cfg(test)] mod tests`:
  - `direct_routes_exact_match`: declare exchange `x` (direct), queue `q`, bind(q, x, "rk"); `route(meta,"x","rk") == ["q"]`; `route(meta,"x","other") == []`.
  - `direct_two_queues_same_key`: two queues bound same key → both returned (dedup).
  - `fanout_routes_all_bindings`: fanout exchange, 2 queues bound with any keys → both returned.
  - `default_exchange_routes_by_queue_name`: declare queue `q` (no bind) → `route(meta,"","q") == ["q"]`; `route(meta,"","missing") == []`.
  - `unknown_exchange_returns_empty`: `route(meta,"nope","rk") == []`.
- [ ] **Step 2: Run tests, verify red** — `cargo test -p rabbit-core metadata` → compile error (module missing).
- [ ] **Step 3: Implement** `metadata.rs` with the structs/methods/`route()` above. `ExchangeType` already has `as_str()`/enum in `rabbitmq_common`; parse `exchange.exchange_type`.
- [ ] **Step 4: Run tests, verify green** — `cargo test -p rabbit-core metadata`.
- [ ] **Step 5: Commit** — `feat(core): metadata store + direct/fanout/default routing`.

---

## Task 2: Queue actor (TDD via actor integration test)

**Files:**
- Create: `rabbit-server/src/queue.rs`
- Modify: `rabbit-server/src/lib.rs` (add `pub mod queue;`)

**Interfaces (Produces):**
- `pub type MsgId = u64;`
- `pub struct QueuedMessage { pub msg_id: MsgId, pub message: amqp_codec::ContentMessage }`
- `pub enum QueueMessage { Publish(amqp_codec::ContentMessage), AddConsumer(Consumer), CancelConsumer(String), Get { reply: ActorRef<GetResponse> }, Ack(MsgId), Drain }`
- `pub struct GetResponse { pub result: Option<(MsgId, amqp_codec::ContentMessage, u32 /* message_count remaining */)> }`
- `pub struct Consumer { pub channel: ActorRef<crate::channel::ChannelMessage>, pub consumer_tag: String, pub no_ack: bool }`
- `pub struct Queue;` with `Actor` impl: `State = QueueState { messages: VecDeque<QueuedMessage>, consumers: Vec<Consumer>, unacked: HashMap<MsgId, QueuedMessage>, next_msg_id: MsgId }`.

**Behavior (对位 `rabbit_amqqueue_process`):**
- `Publish(msg)`: assign `msg_id`; if a consumer exists → pop a consumer (round-robin index), send `Deliver{consumer_tag, msg_id, message}` to that consumer's channel; else push to `messages`. If the consumer is `no_ack`, nothing is tracked. Else record `unacked[msg_id]` and re-queue the consumer to the back (round-robin).
- `AddConsumer(c)`: push to `consumers`; flush as many backlog messages to it as possible (one each, advancing the round-robin).
- `Get { reply }`: if `messages` non-empty → pop front, send `GetResponse{ Some((msg_id, msg, remaining)) }`; (no_ack ⇒ drop, else `unacked[msg_id]=msg`); else `GetResponse{ None }`.
- `Ack(msg_id)`: remove from `unacked`.
- `CancelConsumer(tag)` / `Drain`: remove consumer / clear.

**Consumes:** `crate::channel::ChannelMessage` (the `Deliver` variant, added in Task 4). To avoid a circular ordering problem, define `ChannelMessage::Deliver` in Task 4; here use `Consumer.channel.send_message(...)` against that variant — compile only after Task 4. So **run this task's tests against a local stub `DeliverMsg` trait or define `ChannelMessage` minimally first.** Concretely: do Task 4's `ChannelMessage` enum extension FIRST (Step 1 of Task 4), then this task's implementation, so both compile. (Tests below use a tiny in-file channel actor to receive deliveries.)

- [ ] **Step 1: Write failing tests** in `queue.rs` `#[cfg(test)]` — spawn a `Queue` actor + a throwaway receiver actor that collects `Deliver`/`GetResponse`:
  - `publish_then_get_returns_message`: Publish(m) then Get → GetResponse is `Some`.
  - `consume_receives_pushed_message`: AddConsumer then Publish → receiver gets one `Deliver`; message body matches.
  - `multiple_consumers_round_robin`: 2 consumers, 2 publishes → each consumer gets exactly one (alternating).
  - `ack_removes_from_unacked` (indirect): publish+consume with no_ack=false, ack the delivered msg_id, then assert queue can be drained without panic (unacked empty).
- [ ] **Step 2: Run, verify red.**
- [ ] **Step 3: Implement** the `Actor` impl as specified.
- [ ] **Step 4: Run, verify green.**
- [ ] **Step 5: Commit** — `feat(server): Queue actor (publish/consume/get/ack, round-robin)`.

---

## Task 3: Content assembly state machine (pure, TDD)

**Files:**
- Create: `rabbit-server/src/content.rs`
- Modify: `rabbit-server/src/lib.rs` (add `pub mod content;`)

**Interfaces (Produces):**
- `pub struct PendingPublish { pub exchange: String, pub routing_key: String, pub mandatory: bool, pub immediate: bool }`
- `pub struct Assembled { pub exchange: String, pub routing_key: String, pub message: amqp_codec::ContentMessage }`
- `pub enum ContentAssembler { Idle, AwaitingHeader(PendingPublish), AwaitingBody(PendingPublish, BasicProperties, u64 /*remaining*/, Vec<u8>) }`
  - `pub fn on_publish(&mut self, p: PendingPublish)`
  - `pub fn on_header(&mut self, props: BasicProperties, body_size: u64)`
  - `pub fn on_body(&mut self, chunk: &[u8]) -> Option<Assembled>` (returns assembled when body complete; resets to Idle)
  - handles misorders defensively: stray header/body in `Idle` is ignored.

**Consumes:** `amqp_codec::generated::BasicProperties`, `amqp_codec::ContentMessage`.

- [ ] **Step 1: Write failing tests** (`content.rs` `#[cfg(test)]`):
  - `assembles_publish_header_body`: Idle → on_publish → on_header(body_size=5) → on_body(b"hel") returns None → on_body(b"lo") returns `Some(Assembled)` with body `b"hello"`, assembler back to Idle.
  - `zero_body_size_assembles_on_header`: publish + header(body_size=0) → on_body(b"") returns Some immediately.
  - `ignores_body_when_idle`: Idle.on_body(b"x") → no panic, None.
- [ ] **Step 2: Run, verify red.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, verify green.**
- [ ] **Step 5: Commit** — `feat(server): content assembly state machine`.

---

## Task 4: Extend Channel actor — content frames + declare/bind/consume/get/ack

**Files:**
- Modify: `rabbit-server/src/channel.rs`
- Modify: `rabbit-server/src/lib.rs` if re-exports needed.

**Interfaces (Produces — extend `ChannelMessage`):**
```
pub enum ChannelMessage {
    MethodFrame(AmqpMethod),
    ContentHeader { body_size: u64, properties: BasicProperties },   // NEW
    ContentBody(bytes::Bytes),                                        // NEW
    Deliver { consumer_tag: String, msg_id: MsgId, message: ContentMessage }, // NEW (from Queue)
    GetResponse(GetResponse),                                         // NEW (from Queue)
    Close,
}
```
**ChannelState additions:** `metadata: Arc<RwLock<Metadata>>`, `assembler: ContentAssembler`, `next_delivery_tag: u64`, `unacked: HashMap<u64, (ActorRef<QueueMessage>, MsgId)>`.

**ChannelArgs additions:** `metadata: Arc<RwLock<Metadata>>`.

**Behavior (`handle`):**
- `ContentHeader`/`ContentBody`: feed `assembler`; when `Assembled` returned → `route_and_publish(meta, exchange, routing_key, message)`:
  - `let targets = rabbit_core::metadata::route(&meta.read(), &ex, &rk);`
  - for each queue name → `meta.read().queues.get(name).actor.send(Publish(message.clone()))`. (Need actor ref in metadata — see Task 5 changes the `queues` value to `QueueHandle { meta, actor }`. **Adjust Task 1's `Metadata` to store `QueueHandle` instead of bare `QueueMeta`.** Add this adjustment in Task 5 Step 1.)
- `MethodFrame(ExchangeDeclare(a))`: `meta.write().declare_exchange(Exchange{name:a.exchange, exchange_type: parse(a.type_), durable:a.durable})`; reply `ExchangeDeclareOk` (unit variant — confirm it's unit in `generated.rs`; if it has args, construct empty).
- `MethodFrame(QueueDeclare(a))`: if `a.queue` empty → generate server name `amq.gen.<n>`; if exists → leave as-is (no equivalence check per scope cut); else **spawn `Queue` actor**, store `QueueHandle{meta, actor}` in `meta.write().declare_queue(...)`; reply `QueueDeclareOk{queue, message_count:0, consumer_count:0}`.
- `MethodFrame(QueueBind(a))`: `meta.write().bind(a.queue, a.exchange, a.routing_key)`; reply `QueueBindOk` (unit).
- `MethodFrame(BasicConsume(a))`: consumer_tag = `a.consumer_tag` or server-gen; look up queue actor in meta; `queue.send(AddConsumer(Consumer{channel: myself, consumer_tag, no_ack: a.no_ack}))`; reply `BasicConsumeOk{consumer_tag}`.
- `MethodFrame(BasicCancel(a))`: look up queue by tag (P2: track `consumer_tag → queue_actor` in channel state), `queue.send(CancelConsumer(tag))`; reply `BasicCancelOk{consumer_tag}` unless nowait.
- `MethodFrame(BasicAck(a))`: if `a.multiple` ack all ≤ tag (P2: implement simple single + multiple-by-order); for tag → look up `unacked[tag]` → `queue.send(Ack(msg_id))`, remove entry.
- `MethodFrame(BasicGet(a))`: look up queue actor; `queue.send(Get{reply: myself})`; defer reply until `GetResponse` arrives (store nothing — reply sent when `GetResponse` message handled).
- `Deliver{consumer_tag, msg_id, message}`: `tag = next_delivery_tag++`; if not no_ack → `unacked.insert(tag,(sender_queue, msg_id))` (need sender_queue — pass it in the Deliver? Add `queue: ActorRef<QueueMessage>` field to `Deliver`). Encode `basic.deliver` method frame + content-header + content-body to writer.
- `GetResponse(gr)`: if `Some((msg_id, message, message_count))` → encode `BasicGetOk{delivery_tag: assign, redelivered:false, exchange, routing_key (from message? store on Get path: remember routing ctx) , message_count}` + content; track unacked. Else → `BasicGetEmpty`. **(Routing context for get-ok: store the get's queue + routing_key in a `pending_get` field so GetResponse can fill exchange/routing_key; or have GetResponse carry exchange/routing_key — simpler: extend `GetResponse` to carry exchange/routing_key strings.)**

- [ ] **Step 1: Extend `ChannelMessage` enum + `ChannelArgs`/`ChannelState`** (this unblocks Task 2's compile).
- [ ] **Step 2: Write failing test** — a unit test that drives the assembler path via actor messages against an in-memory Metadata with one queue, asserting the Queue actor receives a `Publish`. (Requires Tasks 1+2+3 done.)
- [ ] **Step 3: Implement** the handlers above. Use `AmqpMethod` variants: `ExchangeDeclareOk`, `QueueDeclareOk(QueueDeclareOkArgs{...})`, `QueueBindOk`, `BasicConsumeOk(BasicConsumeOkArgs{consumer_tag})`, `BasicCancelOk(...)`, `BasicDeliver(BasicDeliverArgs{...})`, `BasicGetOk(BasicGetOkArgs{...})`, `BasicGetEmpty(BasicGetEmptyArgs{cluster_id:String::new()})`.
- [ ] **Step 4: Run `cargo test -p rabbit-server`** — green.
- [ ] **Step 5: Commit** — `feat(server): channel content assembly + declare/bind/consume/get/ack`.

---

## Task 5: Reader forwards content frames + thread shared Metadata

**Files:**
- Modify: `rabbit-server/src/connection/reader.rs` (forward Header/Body; pass `metadata` to spawned channels)
- Modify: `rabbit-server/src/connection/mod.rs`, `connection/reader.rs` (`ReaderArgs`/`ReaderState` add `metadata`)
- Modify: `rabbit-server/src/node_sup.rs` (create `Arc<RwLock<Metadata>>`, pass into connection setup)
- Modify: `rabbit-core/src/metadata.rs` (change `queues` value to `QueueHandle { meta: QueueMeta, actor: ActorRef<QueueMessage> }`) — **this changes the type across tasks; do it here as Step 1 and update Task 1's route() to read `handle.meta` / return actor refs optionally.** Add `pub fn queue_actor(&self, name) -> Option<ActorRef<QueueMessage>>`.

**Behavior:**
- `ReaderState` gains `metadata: Arc<RwLock<Metadata>>`. `ReaderArgs` gains it too. `run_accept_loop`/`spawn_connection` create one `Arc` per broker (in `NodeSup::pre_start`) and clone it into every `ReaderArgs`.
- Reader `on_frame`: in `Running`, `Frame::Header{channel, body_size, properties}` → `channels[channel].send(ContentHeader{body_size, properties})`; `Frame::Body{channel, data}` → `channels[channel].send(ContentBody(data))`. (Both only after the channel actor exists; channel.open already created it.)
- Channel spawn (`on_channel_method`) now passes `metadata.clone()` in `ChannelArgs`.

- [ ] **Step 1: Change `Metadata.queues` to store `QueueHandle`**; update `route()` (still returns queue names) and add `queue_actor()`. Update Task 1 tests if needed (they assert on names — fine).
- [ ] **Step 2: Thread `metadata`** through `NodeSup` → `spawn_connection` → `ReaderArgs` → `ReaderState` → `ChannelArgs`.
- [ ] **Step 3: Implement reader content-frame forwarding.**
- [ ] **Step 4: Build + run existing tests** (`cargo test -p rabbit-server`) — green (P1 tests still pass).
- [ ] **Step 5: Commit** — `feat(server): thread shared metadata + forward content frames to channels`.

---

## Task 6: Integration tests + pika smoke

**Files:**
- Create: `rabbit-server/tests/messaging.rs`
- Create: `rabbit-server/tests/pika_messaging.py`

**Integration tests (deterministic Rust AMQP client, reuse the `AmqpClient` pattern from `tests/handshake.rs`):**
- `direct_publish_consume`: declare direct exchange `dx`, queue `q1`, bind(q1,dx,"rk"); basic.consume(q1, no_ack=false) → get consumer_tag; publish(dx,"rk", body=b"hello") → expect `basic.deliver` method + content header + body == b"hello"; send basic.ack(delivery_tag).
- `fanout_publish_consume`: fanout exchange `fx`, two queues bound → publish(fx,"ignored") → both queues' consumers receive.
- `default_exchange`: publish(exchange="", routing_key="q1") → consumer on q1 receives.
- `basic_get_pull`: publish then basic.get → get-ok with body + message_count; second get → get-empty.
- `multiple_consumers_round_robin`: two consumers on one queue, 4 publishes → each consumer gets 2.

**pika smoke (`pika_messaging.py`):** connect; declare direct exchange + queue + bind; publish; consume one + ack; assert body. Then fanout variant.

- [ ] **Step 1: Write integration tests.** Run `cargo test -p rabbit-server --test messaging` → green.
- [ ] **Step 2: Write `pika_messaging.py`.** Start broker (`cargo run -p rabbit-server`), run `python rabbit-server/tests/pika_messaging.py` → PASS.
- [ ] **Step 3: Full suite** — `cargo test --workspace` all green; `cargo clippy -p rabbit-server` clean.
- [ ] **Step 4: Commit** — `test(server): P2 messaging integration tests + pika smoke`.

---

## Verification (end-to-end)

```powershell
cargo build --workspace
cargo test --workspace                          # all green
cargo run -p rabbit-server                      # terminal 1
python rabbit-server/tests/pika_messaging.py    # terminal 2: PASS
```

**P2 done when:** integration tests pass (direct/fanout/default publish→consume→ack, basic.get, round-robin) AND pika end-to-end messaging works.

## Notes / risks
- `ExchangeDeclareOk` and `QueueBindOk` may be unit variants or have args — confirm against `generated.rs` when implementing Task 4 (search `struct ExchangeDeclareOkArgs`/`QueueBindOkArgs`); if no args struct exists, the enum variant is unit.
- `delivery_tag` is per-channel; the `Deliver` message from Queue must carry the originating `queue: ActorRef<QueueMessage>` so the Channel can record `unacked[tag]=(queue,msg_id)` for later ack routing.
- Reader content-frame forwarding must only happen after the channel actor exists (channel.open received) — the `channels` map guards this.
- No flow control in P2 (prefetch is P5): a fast publisher can overwhelm a slow consumer's Queue→Channel mailbox. Acceptable for MVP tests; note for P5.
