//! Quorum queue Raft state machine (pure — no IO).
//! 对位: deps/rabbit/src/rabbit_fifo.erl apply_/3.

use crate::priority::PriorityBuckets;
use crate::types::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Reserved consumer id for basic.get checkouts (no real consumer uses it;
/// host consumer ids are assigned from 1). Lets `Ack`/`Nack` settle a basic.get
/// message via the normal `Settle`/`Return`/`Discard` path.
pub const CONSUMER_ID_GET: ConsumerId = u64::MAX;

/// Derives Serialize/Deserialize so Raft snapshots can capture and restore
/// the live SM state (storage.rs). `Default` is intentionally absent — use
/// `QuorumStateMachine::new(QueueConfig::default())` for the empty store.
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// Messages held back after Return, waiting for their backoff window to
    /// expire. `(msg, not_before_ms)` — the SM requeues them to the active
    /// buckets once `now >= not_before_ms`.
    pub held_back: Vec<(Msg, u64)>,
    /// Whether an `UpdateConfig` has ever been applied. The host uses this to
    /// seed config on first boot without clobbering the persisted config (and
    /// its messages) on restart. Persisted with the SM.
    pub configured: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConsumerState {
    pub delivery_count: u64, // baseline; per-msg count lives on the msg
    pub credit: u16,
}

impl QuorumStateMachine {
    pub fn new(config: QueueConfig) -> Self {
        let max = config.max_priority.unwrap_or(0);
        QuorumStateMachine {
            config,
            buckets: PriorityBuckets::new(max),
            checked_out: HashMap::new(),
            consumers: HashMap::new(),
            enqueuer_seq: HashMap::new(),
            next_msg_id: 1,
            dead_letter: Vec::new(),
            held_back: Vec::new(),
            configured: false,
        }
    }

    pub fn priority_lengths(&self) -> Vec<(u8, usize)> {
        self.buckets.counts()
    }

    pub fn apply(&mut self, cmd: QuorumCommand) -> ApplyOutcome {
        match cmd {
            QuorumCommand::Enqueue {
                enqueuer,
                seq,
                mut msg,
            } => {
                let next = self.enqueuer_seq.entry(enqueuer).or_insert(0);
                if seq <= *next {
                    return ApplyOutcome::Duplicate;
                }
                if seq != *next + 1 {
                    return ApplyOutcome::OutOfSequence;
                }
                *next = seq;
                if msg.expiry_ts.is_none() {
                    if let Some(ttl) = self.config.message_ttl {
                        msg.expiry_ts = Some(now_ms().saturating_add(ttl));
                    }
                }
                msg.id = self.next_msg_id;
                self.next_msg_id += 1;
                let id = msg.id;
                self.buckets.push(msg);
                ApplyOutcome::Enqueued { msg_id: id }
            }
            QuorumCommand::Checkout { consumer, credit } => {
                self.consumers.entry(consumer).or_default().credit = credit;
                self.checked_out.entry(consumer).or_default();
                ApplyOutcome::Ok
            }
            // Task 4.2: delivery is a raft-replicated command. Popping from
            // buckets + inserting into checked_out happens inside apply, so a
            // leader failover mid-checkout sees consistent state. The returned
            // `Delivered` carries the full content for the host to write the
            // AMQP frame without re-reading the SM.
            QuorumCommand::Deliver { consumer } => self.deliver(consumer),
            QuorumCommand::Settle { consumer, msg_ids } => {
                if let Some(co) = self.checked_out.get_mut(&consumer) {
                    for id in &msg_ids {
                        if co.remove(id).is_some() {
                            // Credit-based flow: settling a message credits the
                            // consumer back one (对位 rabbit_fifo #credit), so it can
                            // receive more after ack. Without this the consumer
                            // stalls once `credit` deliveries are outstanding.
                            let cs = self.consumers.entry(consumer).or_default();
                            cs.credit = cs.credit.saturating_add(1);
                        }
                    }
                }
                ApplyOutcome::Ok
            }
            QuorumCommand::QueryStats => ApplyOutcome::Stats {
                priority_lengths: self.priority_lengths(),
                len: self.buckets.len(),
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
                // Rebuild buckets at the new max_priority, preserving existing
                // queued messages in FIFO-within-priority order. Without this,
                // an Enqueue whose priority exceeds the previous bucket count
                // would index out of bounds. 对位: rabbit_fifo_pq resize on config.
                let mut new_buckets = PriorityBuckets::new(config.max_priority.unwrap_or(0));
                for q in self.buckets.buckets.iter() {
                    for m in q {
                        new_buckets.push(m.clone());
                    }
                }
                self.buckets = new_buckets;
                self.config = config;
                self.configured = true;
                ApplyOutcome::Ok
            }
            // Task 2.6: Return (requeue to own-priority tail + delivery_count
            // increment + delivery_limit DLX) and Discard (reject → DLX).
            QuorumCommand::Return { consumer, msg_ids } => {
                let co = self.checked_out.entry(consumer).or_default();
                let limit = self.config.delivery_limit.map(|l| l as u64);
                for id in msg_ids {
                    let Some(mut m) = co.remove(&id) else {
                        continue;
                    };
                    // The ONLY place delivery_count increments. 对位: rabbit_fifo Return.
                    m.delivery_count += 1;
                    if limit.map(|l| m.delivery_count > l).unwrap_or(false) {
                        self.dead_letter.push((m, "delivery_limit".into()));
                        return ApplyOutcome::DeadLettered {
                            msg_id: id,
                            reason: "delivery_limit".into(),
                        };
                    }
                    // Restore one consumer credit (msg goes back to the queue).
                    self.consumers
                        .entry(consumer)
                        .or_default()
                        .credit = self
                        .consumers
                        .entry(consumer)
                        .or_default()
                        .credit
                        .saturating_add(1);
                    // Incrementing backoff: if configured, hold the message until
                    // its backoff window expires instead of immediately requeuing.
                    // 对位: RabbitMQ quorum delayed retry.
                    match self.config.delivery_backoff_ms {
                        Some(0) | None => self.buckets.requeue_tail(m),
                        Some(initial) => {
                            let exp = (m.delivery_count - 1).min(10) as u32;
                            let delay = initial.saturating_mul(2u64.pow(exp));
                            self.held_back.push((m, now_ms().saturating_add(delay)));
                        }
                    }
                }
                // Release any held-back messages whose backoff has expired.
                self.release_held_back(now_ms());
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
            // Task 4.3-defect2: trigger TTL expiry across all priority heads,
            // then drain the accumulated dead_letter vec (filled by Return /
            // Discard / expire_now) into a single DeadLetters outcome the host
            // routes to the DLX. Idempotent: a repeat tick with empty state
            // returns DeadLetters(vec![]).
            QuorumCommand::ExpireAndDrain => {
                self.release_held_back(now_ms());
                self.expire_consumer_timeouts(now_ms());
                let _ = self.expire_now();
                let drained = std::mem::take(&mut self.dead_letter);
                let entries = drained
                    .into_iter()
                    .map(|(msg, reason)| DeadLetterEntry {
                        exchange: msg.exchange,
                        routing_key: msg.routing_key,
                        body: msg.body,
                        properties: msg.properties,
                        reason,
                    })
                    .collect();
                ApplyOutcome::DeadLetters(entries)
            }
            QuorumCommand::Failover => {
                self.requeue_checked_out_for_failover();
                ApplyOutcome::Ok
            }
            QuorumCommand::CheckoutOne { no_ack } => match self.buckets.pop() {
                Some(msg) => {
                    let msg_id = msg.id;
                    let redelivered = msg.delivery_count > 0;
                    let exchange = msg.exchange.clone();
                    let routing_key = msg.routing_key.clone();
                    let body = msg.body.clone();
                    let properties = msg.properties.clone();
                    let remaining = self.buckets.len() as u32;
                    if !no_ack {
                        // Track under the reserved get-consumer so a later
                        // Settle/Return/Discard can settle it.
                        self.checked_out
                            .entry(CONSUMER_ID_GET)
                            .or_default()
                            .insert(msg_id, msg);
                    }
                    ApplyOutcome::GotOne { msg_id, exchange, routing_key, body, properties, redelivered, remaining }
                }
                None => ApplyOutcome::Ok,
            },
        }
    }

    /// Deliver one message to `consumer` in priority order. Exposed for
    /// unit-testing the SM; the host actor drives delivery through
    /// `apply(QuorumCommand::Deliver { consumer })` (Task 4.2) so the checkout
    /// is raft-replicated. Both paths share `deliver()`.
    pub fn deliver_one(&mut self, consumer: ConsumerId) -> ApplyOutcome {
        self.deliver(consumer)
    }

    /// Shared delivery core: check credit, pop highest-priority msg, compute
    /// `redelivered`, decrement credit, insert into checked_out, return
    /// `Delivered` carrying the full content (consumer, routing fields, body,
    /// properties) cloned from the popped msg before insertion. Returns `Ok`
    /// when there is no credit or nothing to deliver.
    fn deliver(&mut self, consumer: ConsumerId) -> ApplyOutcome {
        // Release any held-back messages whose backoff has expired before
        // attempting a pop, so they're eligible for this delivery cycle.
        self.release_held_back(now_ms());
        let cs = self.consumers.entry(consumer).or_default();
        if cs.credit == 0 {
            return ApplyOutcome::Ok;
        }
        let Some(mut msg) = self.buckets.pop() else {
            return ApplyOutcome::Ok;
        };
        cs.credit -= 1;
        msg.checked_out_at = now_ms();
        // `redelivered` reflects prior failed deliveries (Return). The global
        // invariant is: `delivery_count` increments ONLY inside `Return` —
        // never here. A deliver→return cycle must count exactly once.
        // 对位: rabbit_fifo delivery_count.
        let redelivered = msg.delivery_count > 0;
        let id = msg.id;
        let priority = msg.priority;
        let exchange = msg.exchange.clone();
        let routing_key = msg.routing_key.clone();
        let body = msg.body.clone();
        let properties = msg.properties.clone();
        self.checked_out
            .entry(consumer)
            .or_default()
            .insert(id, msg);
        ApplyOutcome::Delivered {
            consumer,
            msg_id: id,
            priority,
            redelivered,
            exchange,
            routing_key,
            body,
            properties,
        }
    }

    /// On leader change / consumer disconnect: return all checked-out msgs to
    /// their priority tails WITHOUT incrementing delivery_count. The msgs are
    /// presumed never to have been "really attempted" by a consumer, so when
    /// re-delivered `redelivered` stays `false`. This contrasts with `Return`
    /// (consumer nack), which DOES increment the count. Consumer credit is
    /// intentionally not restored: the consumer is presumed gone/restarting.
    /// 对位: rabbit_fifo return_all (DeliveryFailed=false path).
    pub fn requeue_checked_out_for_failover(&mut self) {
        for (_consumer, co) in std::mem::take(&mut self.checked_out).into_iter() {
            for (_id, m) in co {
                self.buckets.requeue_tail(m);
            }
        }
    }

    /// Move held-back messages whose backoff has elapsed back to the active
    /// buckets. Called by `deliver` + `Return` + `ExpireAndDrain` so held-back
    /// Requeue or dead-letter messages checked out longer than
    /// `consumer_timeout_ms`. 对位: x-consumer-timeout.
    fn expire_consumer_timeouts(&mut self, now_ms: u64) {
        let Some(timeout) = self.config.consumer_timeout_ms else { return; };
        for (_consumer, co) in self.checked_out.iter_mut() {
            let expired_ids: Vec<MsgId> = co
                .iter()
                .filter(|(_, m)| {
                    m.checked_out_at > 0 && now_ms.saturating_sub(m.checked_out_at) > timeout
                })
                .map(|(id, _)| *id)
                .collect();
            for id in expired_ids {
                if let Some(mut m) = co.remove(&id) {
                    m.delivery_count += 1;
                    let limit = self.config.delivery_limit.map(|l| l as u64);
                    if limit.map(|l| m.delivery_count > l).unwrap_or(false) {
                        self.dead_letter.push((m, "delivery_limit".into()));
                    } else {
                        m.checked_out_at = 0;
                        self.buckets.requeue_tail(m);
                    }
                }
            }
        }
    }

    /// messages are released promptly regardless of which command fires.
    /// 对位: RabbitMQ quorum delayed retry release.
    fn release_held_back(&mut self, now_ms: u64) {
        let mut still_held = Vec::new();
        for (m, not_before) in std::mem::take(&mut self.held_back) {
            if now_ms >= not_before {
                self.buckets.requeue_tail(m);
            } else {
                still_held.push((m, not_before));
            }
        }
        self.held_back = still_held;
    }

    /// Remove every expired message across ALL priority bucket heads.
    /// A fresh (non-expired) high-priority head does NOT block expiry of a
    /// lower-priority bucket's expired head — this is what distinguishes
    /// priority-aware expiry from naive head-only `take_while`.
    /// 对位: rabbit_fifo expire_batch (across all priorities).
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

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn cfg() -> QueueConfig {
        QueueConfig {
            max_priority: Some(9),
            ..Default::default()
        }
    }
    fn msg(id: u64, p: u8) -> Msg {
        Msg {
            id,
            priority: p,
            body: Bytes::new(),
            properties: Default::default(),
            expiry_ts: None,
            delivery_count: 0,
            checked_out_at: 0,
            exchange: "".into(),
            routing_key: "".into(),
        }
    }

    #[test]
    fn checkout_one_pops_priority_head_and_tracks_when_acking() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 1) });
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 2, msg: msg(2, 5) });

        // Pull highest-priority head, manual-ack → tracked under CONSUMER_ID_GET.
        let o = sm.apply(QuorumCommand::CheckoutOne { no_ack: false });
        let got = match o {
            ApplyOutcome::GotOne { msg_id, remaining, .. } => {
                assert_eq!(msg_id, 2, "priority-5 head first");
                assert_eq!(remaining, 1, "one message remains");
                true
            }
            other => panic!("expected GotOne, got {other:?}"),
        };
        assert!(got);
        assert!(
            sm.checked_out.get(&CONSUMER_ID_GET).map(|m| m.contains_key(&2)).unwrap_or(false),
            "manual-ack basic.get must be tracked under CONSUMER_ID_GET"
        );

        // Settle it (Ack path).
        sm.apply(QuorumCommand::Settle { consumer: CONSUMER_ID_GET, msg_ids: vec![2] });
        assert!(
            sm.checked_out.get(&CONSUMER_ID_GET).map_or(true, |m| m.is_empty()),
            "Settle clears the basic.get checkout"
        );

        // no_ack pull removes immediately (not tracked).
        let o2 = sm.apply(QuorumCommand::CheckoutOne { no_ack: true });
        assert!(matches!(o2, ApplyOutcome::GotOne { msg_id: 1, remaining: 0, .. }));
        assert!(sm.buckets.is_empty(), "queue empty after pulling the last msg");

        // Empty queue → Ok (BasicGetEmpty at the actor).
        assert!(matches!(
            sm.apply(QuorumCommand::CheckoutOne { no_ack: true }),
            ApplyOutcome::Ok
        ));
    }

    #[test]
    fn enqueue_dedups_by_enqueuer_seq() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: msg(10, 5),
        });
        assert!(
            matches!(
                sm.apply(QuorumCommand::Enqueue {
                    enqueuer: 1,
                    seq: 1,
                    msg: msg(10, 5)
                }),
                ApplyOutcome::Duplicate
            )
        );
    }

    #[test]
    fn deliver_higher_priority_first_and_mark_redelivered() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: msg(1, 1),
        });
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 2,
            msg: msg(2, 5),
        });
        sm.apply(QuorumCommand::Checkout {
            consumer: 1,
            credit: 10,
        });
        // Deliver one (highest priority first). For testability SM exposes
        // `deliver_one(consumer)` returning ApplyOutcome::Delivered.
        let o = sm.deliver_one(1);
        assert!(matches!(
            o,
            ApplyOutcome::Delivered {
                msg_id: 2,
                redelivered: false,
                ..
            }
        ));
    }

    #[test]
    fn expiry_scans_all_priority_heads() {
        let mut sm = QuorumStateMachine::new(cfg());
        // High-priority head NOT expired; low-priority head already expired
        // (expiry_ts=1 is long in the past relative to now_ms()).
        let mut hi = msg(0, 9);
        hi.expiry_ts = Some(now_ms().saturating_add(60_000));
        let mut lo = msg(0, 1);
        lo.expiry_ts = Some(1);
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: hi,
        });
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 2,
            msg: lo,
        });
        let expired = sm.expire_now();
        assert_eq!(
            expired.len(),
            1,
            "low-priority expired msg must be found despite fresh high-priority head"
        );
        assert_eq!(sm.dead_letter.len(), 1);
        assert_eq!(sm.buckets.len(), 1, "fresh high-priority msg must remain");
    }

    #[test]
    fn return_requeues_to_priority_tail_and_increments_count() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: msg(1, 5),
        });
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 2,
            msg: msg(2, 5),
        });
        sm.apply(QuorumCommand::Checkout {
            consumer: 1,
            credit: 10,
        });
        sm.deliver_one(1); // delivers msg id 1
        sm.deliver_one(1); // delivers msg id 2
        // Return id 1 → requeue to TAIL (behind nothing, since id 2 is checked out).
        sm.apply(QuorumCommand::Return {
            consumer: 1,
            msg_ids: vec![1],
        });
        // Next delivery must be id 1 again, now redelivered=true.
        let o = sm.deliver_one(1);
        assert!(matches!(
            o,
            ApplyOutcome::Delivered {
                msg_id: 1,
                redelivered: true,
                ..
            }
        ));
    }

    #[test]
    fn delivery_limit_dead_letters_after_exceeding() {
        let cfg = QueueConfig {
            max_priority: Some(9),
            delivery_limit: Some(2),
            ..Default::default()
        };
        let mut sm = QuorumStateMachine::new(cfg);
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: msg(1, 5),
        });
        sm.apply(QuorumCommand::Checkout {
            consumer: 1,
            credit: 10,
        });
        for _ in 0..3 {
            sm.deliver_one(1);
            sm.apply(QuorumCommand::Return {
                consumer: 1,
                msg_ids: vec![1],
            });
        }
        // After exceeding limit (2), the msg should be dead-lettered, not re-enqueued.
        assert!(sm
            .dead_letter
            .iter()
            .any(|(m, r)| m.id == 1 && r == "delivery_limit"));
    }

    #[test]
    fn leader_change_requeue_does_not_mark_redelivered() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: msg(1, 5),
        });
        sm.apply(QuorumCommand::Checkout {
            consumer: 1,
            credit: 10,
        });
        sm.deliver_one(1); // checked_out: id 1, delivery_count == 0
        // Simulate leader change: checked_out msgs return WITHOUT bumping count.
        sm.requeue_checked_out_for_failover();
        let o = sm.deliver_one(1);
        assert!(
            matches!(o, ApplyOutcome::Delivered {
                msg_id: 1,
                redelivered: false,
                ..
            }),
            "failover redelivery must not set redelivered"
        );
    }

    #[test]
    fn settle_removes_from_checked_out() {
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: msg(1, 5),
        });
        sm.apply(QuorumCommand::Checkout {
            consumer: 1,
            credit: 10,
        });
        sm.deliver_one(1);
        let o = sm.apply(QuorumCommand::Settle {
            consumer: 1,
            msg_ids: vec![1],
        });
        assert!(matches!(o, ApplyOutcome::Ok));
        assert!(sm
            .checked_out
            .get(&1)
            .map(|m| m.is_empty())
            .unwrap_or(true));
    }

    #[test]
    fn expire_and_drain_returns_and_clears_dead_letters() {
        // Task 4.3-defect2: ExpireAndDrain must (a) trigger TTL expiry and
        // (b) drain the dead_letter vec into a DeadLetters outcome the host
        // can route to the DLX. A second tick must return empty (idempotent).
        let mut sm = QuorumStateMachine::new(cfg());
        let mut m = msg(0, 5);
        m.body = Bytes::from_static(b"payload");
        m.exchange = "amq.direct".into();
        m.routing_key = "rk".into();
        m.expiry_ts = Some(1); // already expired relative to now_ms()
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: m,
        });

        let o = sm.apply(QuorumCommand::ExpireAndDrain);
        let entries = match o {
            ApplyOutcome::DeadLetters(e) => e,
            other => panic!("expected DeadLetters, got {other:?}"),
        };
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].body.as_ref(), b"payload");
        assert_eq!(entries[0].exchange, "amq.direct");
        assert_eq!(entries[0].routing_key, "rk");
        assert_eq!(entries[0].reason, "expired");
        // Drain is destructive: dead_letter must now be empty.
        assert!(sm.dead_letter.is_empty());

        // Idempotent: a second tick finds nothing to expire or drain.
        let o2 = sm.apply(QuorumCommand::ExpireAndDrain);
        assert!(matches!(o2, ApplyOutcome::DeadLetters(ref e) if e.is_empty()));
    }

    #[test]
    fn deliver_via_command_returns_content() {
        // Task 4.2: delivery is a raft command; the apply outcome must carry
        // the full message content (consumer + routing fields + body +
        // properties) so the broker actor can build a Basic.Deliver frame
        // straight from the apply response.
        let mut sm = QuorumStateMachine::new(cfg());
        let mut m = msg(0, 5);
        m.body = Bytes::from_static(b"hi");
        m.exchange = "amq.direct".into();
        m.routing_key = "rk".into();
        sm.apply(QuorumCommand::Enqueue {
            enqueuer: 1,
            seq: 1,
            msg: m,
        });
        sm.apply(QuorumCommand::Checkout {
            consumer: 1,
            credit: 5,
        });
        let o = sm.apply(QuorumCommand::Deliver { consumer: 1 });
        let delivered_id = match o {
            ApplyOutcome::Delivered {
                consumer,
                msg_id,
                priority,
                redelivered,
                exchange,
                routing_key,
                body,
                properties,
            } => {
                assert_eq!(consumer, 1);
                assert!(msg_id >= 1, "msg_id assigned by SM on enqueue");
                assert_eq!(priority, 5);
                assert!(!redelivered);
                assert_eq!(exchange, "amq.direct");
                assert_eq!(routing_key, "rk");
                assert_eq!(body.as_ref(), b"hi");
                assert!(properties.is_empty());
                msg_id
            }
            other => panic!("expected Delivered, got {other:?}"),
        };
        // The msg must also be tracked in checked_out for the consumer (so a
        // later Settle/Return/Discard can find it).
        assert!(
            sm.checked_out
                .get(&1)
                .map(|co| co.contains_key(&delivered_id))
                .unwrap_or(false),
            "delivered msg must land in checked_out"
        );
    }

    #[test]
    fn delivery_backoff_holds_then_releases() {
        // Configure backoff: 1000ms initial, doubling each retry.
        let config = QueueConfig {
            max_priority: Some(0),
            delivery_backoff_ms: Some(1000),
            ..Default::default()
        };
        let mut sm = QuorumStateMachine::new(config);
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 0) });
        sm.apply(QuorumCommand::Checkout { consumer: 1, credit: 5 });

        // Deliver + return → held back for ~1s (first retry backoff).
        sm.apply(QuorumCommand::Deliver { consumer: 1 });
        sm.apply(QuorumCommand::Return { consumer: 1, msg_ids: vec![1] });
        assert_eq!(sm.held_back.len(), 1, "msg held back after first return");
        assert!(sm.buckets.is_empty(), "not in active buckets during backoff");

        // Immediately trying to deliver → nothing (still held).
        let o = sm.apply(QuorumCommand::Deliver { consumer: 1 });
        assert!(matches!(o, ApplyOutcome::Ok), "nothing to deliver during backoff");

        // Simulate time passing: call release_held_back with a far-future
        // timestamp so the held-back entry's not_before is in the past.
        sm.release_held_back(u64::MAX);
        assert!(!sm.buckets.is_empty(), "released to active buckets");
        let o2 = sm.apply(QuorumCommand::Deliver { consumer: 1 });
        assert!(matches!(o2, ApplyOutcome::Delivered { msg_id: 1, .. }), "delivered after backoff");
    }

    #[test]
    fn no_backoff_when_unset_requeues_immediately() {
        // delivery_backoff_ms = None → immediate requeue (current behavior).
        let mut sm = QuorumStateMachine::new(cfg());
        sm.apply(QuorumCommand::Enqueue { enqueuer: 1, seq: 1, msg: msg(1, 0) });
        sm.apply(QuorumCommand::Checkout { consumer: 1, credit: 5 });
        sm.apply(QuorumCommand::Deliver { consumer: 1 });
        sm.apply(QuorumCommand::Return { consumer: 1, msg_ids: vec![1] });
        assert!(sm.held_back.is_empty(), "no backoff → not held");
        assert!(!sm.buckets.is_empty(), "immediately in active buckets");
    }
}
