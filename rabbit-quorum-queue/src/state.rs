//! Quorum queue Raft state machine (pure — no IO).
//! 对位: deps/rabbit/src/rabbit_fifo.erl apply_/3.

use crate::priority::PriorityBuckets;
use crate::types::*;
use std::collections::HashMap;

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
            config,
            buckets: PriorityBuckets::new(max),
            checked_out: HashMap::new(),
            consumers: HashMap::new(),
            enqueuer_seq: HashMap::new(),
            next_msg_id: 1,
            dead_letter: Vec::new(),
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
            QuorumCommand::Settle { consumer, msg_ids } => {
                if let Some(co) = self.checked_out.get_mut(&consumer) {
                    for id in &msg_ids {
                        co.remove(id);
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
                self.config = config;
                ApplyOutcome::Ok
            }
            // Task 2.6: Return / Discard implement requeue + dead-letter here.
            QuorumCommand::Return { .. } | QuorumCommand::Discard { .. } => ApplyOutcome::Ok,
        }
    }

    /// Deliver one message to `consumer` in priority order. Exposed for
    /// unit-testing the SM; the host actor uses `deliver_batch` (Phase 4).
    pub fn deliver_one(&mut self, consumer: ConsumerId) -> ApplyOutcome {
        let cs = self.consumers.entry(consumer).or_default();
        if cs.credit == 0 {
            return ApplyOutcome::Ok;
        }
        let Some(mut msg) = self.buckets.pop() else {
            return ApplyOutcome::Ok;
        };
        cs.credit -= 1;
        // `redelivered` reflects prior failed deliveries (Return) — checked
        // before this delivery's own increment. 对位: rabbit_fifo delivery_count.
        let redelivered = msg.delivery_count > 0;
        msg.delivery_count += 1;
        let id = msg.id;
        let priority = msg.priority;
        self.checked_out
            .entry(consumer)
            .or_default()
            .insert(id, msg);
        ApplyOutcome::Delivered {
            msg_id: id,
            priority,
            redelivered,
        }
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
        }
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
}
