# AMQP 1.0 Completeness — Design Spec

Date: 2026-07-04
Status: Draft (pending review)
Refs: AMQP 1.0 core spec (OASIS) §2.3 (sessions/frames), §2.6 (handles/links),
§2.7 (flow), §3.2 (transfers), §3.4 (filter), §3.2.1 (message sections).
Read-only Erlang reference: `rabbitmq-server/deps/rabbit/src/rabbit_amqp1_0*`.

## 1. Goal

Close the four AMQP 1.0 gaps flagged in `docs/gap-analysis-vs-rabbitmq-4.2.md`
§1, advancing the protocol from 🟡 (functional publish/consume/settlement) to
✅ (complete):

1. **Message-section parsing** — Header/Properties/ApplicationProperties/
   AmqpValue/Data/Sequence/Footer; today only Data/AmqpValue body bytes are
   extracted, properties discarded.
2. **Credit-based flow control** — active link-credit driver + the
   `delivery_id ↔ msg_id` mapping bug fix (Disposition is currently dead code).
3. **Filter expressions** — SQL-92 selector + no-local on Attach.
4. **Per-frame session-window tracking** — max-frame-size fragmentation +
   inbound reassembly + session-level Flow.

## 2. Scope

### In scope

- Codec: message-section descriptors + typed structs + a `Message` parser/
  encoder. `encode_transfer_frame` gains a `more` field. Source-map `filter`
  parsing (selector-filter `0x468D`, no-local `0x468E`).
- `Message ↔ amqp_codec::ContentMessage` mapping both directions (interop with
  the quorum queue + 0-9-1 consumers).
- Per-link shared outbound state (`Arc<Mutex<LinkOutbound>>`) carrying credit,
  delivery-count, delivery_map, filter, no-local — shared between
  `Amqp10State` (Flow/Disposition) and `Amqp10Bridge` (Deliver).
- SQL-92 selector evaluator (tokenizer + recursive-descent parser + typed
  evaluator) over application-properties + standard AMQP/JMS properties.
- Session counters + outbound fragmentation + inbound multi-frame Transfer
  reassembly + session-level Flow.

### Out of scope (YAGNI — deferred)

- **Transactions** (txn frames).
- **Producer-side throttling** (broker still grants large credit to producer
  links; only consumer links are credit-gated).
- **SQL subqueries / JOIN / EXISTS** — the selector is the JMS/AMQP-shaped
  subset (comparison, AND/OR/NOT, LIKE, BETWEEN, IN, IS NULL, arithmetic).
- **no-local by publisher-link** — tracked per connection (MVP).
- **SASL over AMQP 1.0** — already deferred by the security spec; identity via
  mTLS CN.

## 3. Architecture

### 3.1 Message sections (codec + mapping)

New module `amqp10-codec/src/message.rs` + descriptor constants in
`performative.rs::desc`:

```
HEADER=0x70, DELIVERY_ANNOTATIONS=0x71, MESSAGE_ANNOTATIONS=0x72,
PROPERTIES=0x73, APPLICATION_PROPERTIES=0x74, DATA=0x75,
AMQP_SEQUENCE=0x76, AMQP_VALUE=0x77, FOOTER=0x78
```

Typed structs (decoded from their described `List`):

```rust
pub struct AmqpHeader { pub durable: bool, pub priority: u8,
    pub ttl: Option<u32>, pub first_acquirer: bool, pub delivery_count: u32 }
pub struct AmqpProperties { /* message_id, user_id, to, subject, reply_to,
    correlation_id, content_type, content_encoding, absolute_expiry_time,
    creation_time, group_id, group_sequence, reply_to_group_id — all Option */ }
pub enum AmqpBody { Data(Bytes), AmqpValue(Value), AmqpSequence(Vec<Value>), Empty }
pub struct AmqpMessage {
    pub header: Option<AmqpHeader>,
    pub delivery_annotations: Option<Map>, pub message_annotations: Option<Map>,
    pub properties: Option<AmqpProperties>,
    pub application_properties: Option<HashMap<String, Value>>,
    pub body: AmqpBody,
    pub footer: Option<Map>,
}
pub fn parse_message(buf: &[u8]) -> AmqpMessage;
pub fn encode_message(msg: &AmqpMessage, out: &mut Vec<u8>);
```

`parse_message` walks described sections in order (AMQP 1.0 §3.2.1 lays out
the fixed order); unknown sections are tolerated. Multi-`Data` sections
concatenate into one `AmqpBody::Data` (per spec).

Mapping (`amqp10/mod.rs::message_map`, both directions):

| AMQP 1.0 | BasicProperties |
|---|---|
| Header.durable / priority / ttl | delivery_mode / priority / expiration (ms) |
| Properties.content_type / content_encoding | content_type / content_encoding |
| Properties.correlation_id / reply_to / message_id / to | correlation_id / reply_to / message_id / (used for routing fallback) |
| Properties.creation_time / absolute_expiry_time | timestamp / (expiration fallback) |
| Properties.user_id / group_id / app-id analog | user_id / group_id (stored in headers) |
| ApplicationProperties (String→Value) | headers FieldTable (Value→FieldValue reuse from stream) |

### 3.2 Credit flow + delivery-map fix

Root cause today: `LinkState` (in `Amqp10State`) has no credit/delivery-count
fields, and `Amqp10Bridge` owns `next_delivery_id` privately without writing
`LinkState.delivery_map` → the Disposition handler at `mod.rs:352` finds
nothing and silently drops acks.

Fix: a shared per-consumer-link outbound cell:

```rust
struct LinkOutbound {
    remote_credit: u32,        // credit the client grants the broker (Flow)
    delivery_count: u32,       // per-link count (for Attach initial-delivery-count + Flow)
    delivery_map: HashMap<u32, MsgId>,  // delivery_id → msg_id (delivery_id is connection-global)
    filter: Option<Selector>,
    no_local: bool,
    publishing_conn: u64,      // for no-local (this connection's id)
}
type SharedLink = Arc<Mutex<LinkOutbound>>;
```

`delivery_id` is sourced from the connection-global `next_outgoing_id`
(§3.4), not from `delivery_count` — AMQP 1.0 requires delivery-id uniqueness
across the whole connection (one session). `delivery_count` is the per-link
counter used in the link's own Flow/Attach state; both increment together per
outbound Transfer.

`LinkState` carries `Arc<Mutex<LinkOutbound>>`; the bridge gets a clone. Flows:

- **Attach(receiver)** → consumer link. Allocate `SharedLink`, store in
  `LinkState`, hand clone to the bridge. Reply Attach with
  `initial_delivery_count`.
- **Bridge Deliver** → lock; if `remote_credit == 0`, hold off (rely on the
  queue's prefetch backpressure + a deferred retry on next Flow); else
  decrement `remote_credit`, pull `delivery_id` from the connection's
  `next_outgoing_id` (§3.4), insert `(delivery_id, msg_id)` into
  `delivery_map`, increment `delivery_count`, evaluate filter (skip if no
  match), emit Transfer.
- **Flow(handle=Some, link_credit=N)** → set `remote_credit = N`; handle
  `drain` (set 0, reply Flow with drain + link_credit=0); handle `echo`
  (reply Flow with our current state).
- **Flow(handle=None)** → session-level (see §3.4).
- **Disposition** → for each id in `first..=last`, look up `delivery_map`,
  remove, Ack/Nack per state. (Fixes dead code.)

The credit=0 hold-off: the queue actor already gates delivery on prefetch; the
bridge additionally stops emitting Transfers when out of credit. When a Flow
replenishes, a Sync-tick on the queue re-pumps. (MVP: no per-link deferred
queue — the queue’s existing pump retries.)

### 3.3 Filter expressions (SQL-92 selector)

**Codec parse** (`amqp10-codec`): `Attach.source` is a `Described(0x28, List)`
whose field index 7 is the `filter` map (`Described(0x468C, Map)`). Each entry
is `name → Described(filter_code, value)`. Recognize:

- `0x0000468D` `apache.org:selector-filter:1.0` → value is a SQL string.
- `0x0000468E` `no-local` → boolean true.

`extract_filter(source: &Value) -> (Option<String>, bool)`.

**Selector evaluator** (`rabbit-server/src/amqp10/selector.rs`, ~500 lines):

```
Tokenizer → Parser (recursive descent) → AST → Evaluator over Row
Row = { application_properties: HashMap<String,Value>,
        amqp_priority: u8, amqp_correlation_id: Option<String>, ... }
```

Grammar (JMS/AMQP subset):

```
expr     := or_expr
or_expr  := and_expr ( OR and_expr )*
and_expr := not_expr ( AND not_expr )*
not_expr := NOT not_expr | comparison
comparison := primary [ ( = | <> | != | < | > | <= | >= ) primary
                       | IS [ NOT ] NULL
                       | [ NOT ] LIKE string
                       | [ NOT ] BETWEEN primary AND primary
                       | [ NOT ] IN ( primary (, primary)* ) ]
primary  := number | string | bool | NULL | identifier | ( expr )
           | primary ( + | - | * | / ) primary
```

- Identifiers resolve against the Row (application-properties first, then
  standard AMQP props). Unknown identifier → NULL (SQL semantics).
- Type coercion: numbers widen (int↔float↔long); string `=` string; bool `=` bool;
  cross-type comparison is an error → row doesn't match.
- LIKE: `%` → `.*`, `_` → `.`, escape with `\`; compiled to a `Regex`.
- Evaluator returns a tri-state `Bool::True | Bool::False | Bool::Unknown`
  (NULL-propagation → Unknown, treated as no-match).

**Bridge application**: lock the SharedLink, evaluate `filter` against the
parsed `AmqpMessage.application_properties` + standard props; skip on
False/Unknown. `no_local`: skip if the message was published by the same
connection (track a per-connection publisher set; messages get a
message-annotation recording the publishing connection id).

### 3.4 Per-frame session-window tracking

`Amqp10State` gains session counters:

```rust
next_outgoing_id: u32,        // next Transfer delivery-id source (also fixes §3.2)
incoming_window: u32,         // frames we'll accept
outgoing_window: u32,
remote_incoming_window: u32,  // peer's window (from their Flow)
max_frame_size: u32,          // from client Open
```

(Note: `delivery_id` becomes a connection-global `next_outgoing_id`, not
per-bridge — also fixes the multi-link-shared-id bug.)

- **Open**: read client `max_frame_size` + `channel_max`; store; echo our own.
  Reject inbound frames whose declared size > `max_frame_size` (close with
  `frame-size-too-small`/`connection-framing-error`).
- **Outbound fragmentation**: before emitting a Transfer, if the encoded frame
  (performative + payload) > `max_frame_size`, split the payload across
  multiple Transfer frames carrying the same `delivery_id`/`delivery_tag` with
  `more=true` on all but the last. New `encode_transfer_frame(..., more: bool)`.
- **Inbound reassembly**: a Transfer with `more=true` accumulates its payload
  into a per-channel buffer; only when `more=false` is the buffer flushed to
  `parse_message`. `aborted=true` discards the buffer.
- **Session Flow**: periodically (or when `incoming_window` is half-consumed)
  emit a session-level `Flow(handle=None)` carrying `next_incoming_id`,
  `incoming_window`, `next_outgoing_id`, `outgoing_window`. Incoming
  session Flow updates `remote_incoming_window`.

## 4. Data flow (consumer path, post-change)

```
client Attach(receiver, source=/q1, filter={selector:"priority > 3"})
  → Amqp10State: parse filter, ensure_queue, spawn Amqp10Bridge(shared_link),
    AddConsumer(bridge), reply Attach(initial_delivery_count=0)
client Flow(handle=1, credit=10) → shared_link.remote_credit = 10
queue Sync tick → Deliver(msg) to bridge
  → bridge: lock shared_link; credit>0; decrement; delivery_id = next_outgoing_id++;
    delivery_map.insert(delivery_id, msg_id);
    parse ContentMessage → AmqpMessage (Header+Properties+AP+Data);
    if filter matches → encode (fragment by max_frame_size) → Transfer frames;
    else skip + return credit
client Disposition(Accepted, first=d) → look up delivery_map[d] → QueueMessage::Ack(msg_id)
```

## 5. Files to add / modify

| File | Change |
|---|---|
| `amqp10-codec/src/message.rs` (new) | `AmqpHeader/AmqpProperties/AmqpBody/AmqpMessage`, `parse_message`, `encode_message` |
| `amqp10-codec/src/performative.rs` | section descriptors in `desc`; `encode_transfer_frame` `more` field; `extract_filter` |
| `amqp10-codec/src/lib.rs` | `pub mod message;` |
| `rabbit-server/src/amqp10/mod.rs` | section mapping; `SharedLink`/`LinkOutbound`; credit gating + delivery_map fix; session counters; inbound reassembly; Open negotiation; outbound fragmentation |
| `rabbit-server/src/amqp10/selector.rs` (new) | SQL-92 tokenizer + parser + evaluator |
| `rabbit-server/src/amqp10.rs` (`pub mod amqp10`) | `pub mod selector;` if a module shim is needed |
| `rabbit-server/tests/amqp10_advanced.rs` (new) | e2e: properties round-trip, selector filter, large-message fragmentation, Disposition ack |

## 6. Testing

- **Unit** (inline `#[cfg(test)]`):
  - `parse_message` round-trips every section combo; multi-Data concatenation;
    unknown-section tolerance.
  - `encode_message` ↔ `parse_message` identity.
  - `ContentMessage ↔ AmqpMessage` mapping preserves fields.
  - `selector`: each operator; LIKE wildcards; BETWEEN; IN; IS NULL; NOT;
    NULL-propagation; arithmetic; precedence; type coercion; unknown-id→NULL.
  - `extract_filter`: selector + no-local parse; absent filter.
  - `LinkOutbound`: credit decrement + replenish; delivery_map insert/lookup;
    drain.
  - Session fragmentation: split + reassemble identity at boundary sizes.
- **Integration** (`amqp10_advanced.rs`): hand-built AMQP 1.0 client over a
  real listener — (a) publish a message with `content_type`/`correlation_id`/
  application-properties, consume and assert they arrive; (b) two consumers,
  one with `selector: priority > 3`, publish priority 1 + 5, assert only the
  selector consumer gets priority 5; (c) publish a body larger than
  `max_frame_size`, consume and assert it reassembles; (d) Disposition(Accepted)
  actually acks (queue depth drops — verifies the §3.2 fix).

## 7. MVP trade-offs (restated)

1. Selector is the JMS/AMQP subset (no subqueries/JOIN/EXISTS).
2. Producer links are not throttled (broker grants large credit).
3. `no-local` tracked per connection, not per publisher link.
4. No transactions.
5. Credit=0 hold-off relies on the queue’s existing prefetch pump (no separate
   per-link deferred queue).

## 8. Dependencies

None new. Selector is pure Rust; LIKE compiles to the existing `regex` crate.
