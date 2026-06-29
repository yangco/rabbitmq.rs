# P5 Implementation Plan: publisher confirms + basic.qos prefetch

**Goal:** confirm.select → persist-then-confirm basic.ack; basic.qos per-consumer prefetch limiting. Final MVP phase.

**Architecture:** Channel tracks confirm state (publish_seq 1-based, unconfirmed set) and qos prefetch; queue appends then replies Confirmed(seq) to the channel; queue enforces per-consumer prefetch (consumer_unacked, pump gating, ack-release). Faithful to rabbit_channel/rabbit_confirms/rabbit_amqqueue_process.

**Spec:** `docs/superpowers/specs/2026-06-29-rabbitmq-rs-p5-confirms-qos-design.md`. Execute inline with TDD + final review (tightly coupled).

## Global Constraints
- AMQP wire compat preserved; no P0–P4 regression.
- Confirm: 1-based publish_seq; persistent+durable confirms after `backing.append` (fsync); transient/non-durable on accept; `basic.ack(delivery_tag=seq, multiple=false)`.
- Prefetch: per-consumer (global=false); prefetch_count=0 = unlimited; auto-ack consumers unlimited; `global=true` accepted but treated as per-consumer (documented).
- `Confirm.SelectOk` / `Basic.QosOk` are unit variants; `ConfirmSelectArgs{nowait}`, `BasicQosArgs{prefetch_size, prefetch_count, global}`.
- New module comments `// 对位: <Erlang>`; English identifiers.

## Tasks

### T1: publisher confirms (channel + queue reply)
**Files:** `channel.rs`, `queue.rs`.
- `ChannelState`: add `confirm_mode: bool`, `next_publish_seq: u64`, `unconfirmed: HashMap<u64, u32>` (seq → remaining target count).
- `ChannelMessage::Confirmed(u64)` variant.
- handle `ConfirmSelect{nowait}` → set confirm_mode, next_publish_seq=1, reply ConfirmSelectOk.
- `route_and_publish`: if confirm_mode, seq = next_publish_seq++; count targets; if 0 targets → basic.ack(seq) now; else unconfirmed[seq]=N, pass `Some((myself, seq))` as `confirm` in each Publish.
- handle `Confirmed(seq)` → decrement unconfirmed[seq]; on 0 → basic.ack(seq, multiple=false), remove entry.
- `QueueMessage::Publish` gains `confirm: Option<(ActorRef<ChannelMessage>, u64)>`.
- `Queue::handle Publish`: after (persistent→append else immediate), if confirm=Some → send Confirmed(seq) to the channel.
- TDD: integration test (messaging.rs) — confirm.select, publish 3 persistent to durable queue, expect 3 basic.ack frames with delivery_tag 1,2,3; publish transient also acked.

### T2: basic.qos per-consumer prefetch
**Files:** `channel.rs`, `queue.rs`.
- `ChannelState`: add `prefetch_count: u16` (default 0).
- handle `BasicQos{prefetch_count, global, ..}` → store prefetch_count (ignore global for now → per-consumer), reply BasicQosOk.
- `BasicConsume` handler: pass `prefetch: state.prefetch_count` in AddConsumer.
- `Consumer` gains `prefetch: u16`; `QueueState` gains `consumer_unacked: HashMap<String, u32>`; `unacked: HashMap<msg_id, (String /*consumer_tag*/, QueuedMessage)>`.
- `deliver_to`: for manual-ack consumer, gate on `consumer_unacked[tag] < prefetch` (prefetch=0 unlimited); on deliver increment.
- `pump`: skip consumers at their prefetch limit; deliver round-robin among eligible.
- `Ack(msg_id)`: lookup consumer_tag, decrement consumer_unacked, remove unacked, then pump.
- TDD: integration test — qos(prefetch=1), consume manual-ack, publish 2 → only 1 delivered before ack; ack → 2nd delivered. prefetch=0 → both delivered.

### T3: pika smoke + final review
**Files:** `tests/pika_confirms_qos.py`, final whole-branch review.
- pika: confirm.select + publish persistent → wait_for_confirms; basic.qos(prefetch=1) + consume → flow control.
- Dispatch opus reviewer over P5 diff; fix findings; mark P5 + MVP done.

## Verification
`cargo test --workspace` green; pika confirms + prefetch smoke PASS. MVP acceptance (full handshake → 4 exchange types → durable publish/consume/ack → confirm → prefetch → restart-recover) met.
