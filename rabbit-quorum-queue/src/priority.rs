//! Priority bucket storage: Vec<VecDeque<Msg>> + u64 bitmap.
//! 对位: deps/rabbit/src/rabbit_fifo_pq.erl.
//!
//! Bit ordering: priority p sets bit (31 - p). trailing_zeros() then yields
//! the highest non-empty priority first.

use crate::types::*;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Round-trips through serde for Raft snapshots. `Default` (empty, no
/// buckets) is used only when deserializing a snapshot into a freshly
/// constructed SM; real bucket counts come from the serialized payload.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PriorityBuckets {
    pub buckets: Vec<VecDeque<Msg>>,
    pub bitmap: u64,
    pub counts: Vec<usize>,
}

impl PriorityBuckets {
    pub fn new(max_priority: u8) -> Self {
        let n = (max_priority as usize) + 1;
        PriorityBuckets {
            buckets: vec![VecDeque::new(); n],
            bitmap: 0,
            counts: vec![0; n],
        }
    }

    pub(crate) fn bit_for(p: u8) -> u64 {
        1u64 << (31u32.saturating_sub(p as u32))
    }

    fn set_bit(&mut self, p: u8) {
        self.bitmap |= Self::bit_for(p);
    }
    fn clear_bit_if_empty(&mut self, p: usize) {
        if self.buckets[p].is_empty() {
            self.bitmap &= !Self::bit_for(p as u8);
        }
    }

    pub fn push(&mut self, mut msg: Msg) {
        // Clamp to the highest configured bucket (parity with RabbitMQ, which
        // caps message priority at x-max-priority). Also prevents an
        // out-of-bounds index when the queue's `max_priority` is small / None
        // (single bucket at index 0) — e.g. before a replicated UpdateConfig
        // arrives, or a queue declared without x-max-priority.
        let max = self.buckets.len().saturating_sub(1);
        if (msg.priority as usize) > max {
            msg.priority = max as u8;
        }
        let p = msg.priority as usize;
        self.set_bit(msg.priority);
        self.counts[p] += 1;
        self.buckets[p].push_back(msg);
    }

    /// Requeue to the TAIL of the message's own priority bucket (strict-priority
    /// behavior — diverges from Erlang QQ's flat `returns` queue).
    pub fn requeue_tail(&mut self, msg: Msg) {
        self.push(msg);
    }

    pub fn pop(&mut self) -> Option<Msg> {
        if self.bitmap == 0 {
            return None;
        }
        let bit = self.bitmap.trailing_zeros() as usize; // lowest set bit
        let p = 31usize.saturating_sub(bit);
        let m = self.buckets[p].pop_front();
        self.counts[p] -= 1;
        self.clear_bit_if_empty(p);
        m
    }

    /// (priority, count) for every non-empty bucket, descending by priority.
    pub fn counts(&self) -> Vec<(u8, usize)> {
        (0..self.buckets.len())
            .rev()
            .map(|i| (i as u8, &self.buckets[i]))
            .filter(|(_, q)| !q.is_empty())
            .map(|(p, q)| (p, q.len()))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.counts.iter().sum()
    }
    pub fn is_empty(&self) -> bool {
        self.bitmap == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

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
    fn pops_highest_priority_first() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 1));
        pq.push(msg(2, 5));
        pq.push(msg(3, 3));
        assert_eq!(pq.pop().unwrap().id, 2); // priority 5
        assert_eq!(pq.pop().unwrap().id, 3); // priority 3
        assert_eq!(pq.pop().unwrap().id, 1); // priority 1
        assert!(pq.pop().is_none());
    }

    #[test]
    fn same_priority_is_fifo() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 5));
        pq.push(msg(2, 5));
        pq.push(msg(3, 5));
        assert_eq!(pq.pop().unwrap().id, 1);
        assert_eq!(pq.pop().unwrap().id, 2);
        assert_eq!(pq.pop().unwrap().id, 3);
    }

    #[test]
    fn requeue_goes_to_tail_of_its_priority() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 5));
        pq.push(msg(2, 5));
        let m = pq.pop().unwrap(); // id 1
        pq.push(msg(3, 5)); // queue now: [2, 3]
        pq.requeue_tail(m); // requeue id 1 to tail → [2, 3, 1]
        assert_eq!(pq.pop().unwrap().id, 2);
        assert_eq!(pq.pop().unwrap().id, 3);
        assert_eq!(pq.pop().unwrap().id, 1);
    }

    #[test]
    fn counts_track_per_priority() {
        let mut pq = PriorityBuckets::new(9);
        pq.push(msg(1, 5));
        pq.push(msg(2, 5));
        pq.push(msg(3, 1));
        let c: std::collections::HashMap<u8, usize> = pq.counts().iter().copied().collect();
        assert_eq!(c[&5], 2);
        assert_eq!(c[&1], 1);
    }
}
