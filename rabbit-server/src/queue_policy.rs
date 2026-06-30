//! Queue declaration policy parsed from `x-*` arguments.
//!
//! 对位: deps/rabbit/src/rabbit_amqqueue.erl 的 `check_type_args` +
//! `rabbit_classic_queue` 的 args validation. P6: TTL / DLX / priority /
//! max-length / queue-mode / overflow.

use amqp_codec::domain::{FieldValue, FieldTable};

/// How overflow is handled when a queue exceeds its max length.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Overflow {
    /// Drop the oldest (head) message — the default.
    #[default]
    DropHead,
    /// Reject new publishes.
    RejectPublish,
}

/// Queue mode (normal vs lazy).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum QueueMode {
    /// Default: messages held in memory.
    #[default]
    Default,
    /// Lazy: messages written to disk eagerly. (P6: accepted, behaves like
    /// durable for now — true lazy needs SegmentStore read-by-id; deferred.)
    Lazy,
}

/// Queue type (`x-queue-type`). Mirrors RabbitMQ's classic vs quorum split;
/// a later task branches on `Quorum` to spawn a quorum queue.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum QueueType {
    /// Classic in-memory/durable queue — the default.
    #[default]
    Classic,
    /// Quorum queue (raft-replicated). P7: type accepted, behavior deferred.
    Quorum,
}

/// Policy extracted from a queue.declare `arguments` table.
#[derive(Debug, Clone, Default)]
pub struct QueuePolicy {
    /// `x-message-ttl` (milliseconds). Messages older than this on the queue
    /// are expired (dead-lettered or dropped).
    pub message_ttl: Option<u64>,
    /// `x-dead-letter-exchange`: exchange to route dead-lettered messages to.
    pub dlx_exchange: Option<String>,
    /// `x-dead-letter-routing-key`: override routing key for dead letters.
    pub dlx_routing_key: Option<String>,
    /// `x-max-priority`: maximum priority level the queue supports (0–255).
    pub max_priority: Option<u8>,
    /// `x-max-length`: max number of ready messages.
    pub max_length: Option<u64>,
    /// `x-max-length-bytes`: max total body bytes of ready messages.
    pub max_length_bytes: Option<u64>,
    /// `x-queue-mode`: `default` or `lazy`.
    pub queue_mode: QueueMode,
    /// `x-overflow`: `drop-head` (default) or `reject-publish`.
    pub overflow: Overflow,
    /// `x-queue-type`: `classic` (default) or `quorum`.
    pub queue_type: QueueType,
    /// `x-delivery-limit`: max delivery attempts before a message is dropped
    /// or dead-lettered (quorum queues). None = unlimited.
    pub delivery_limit: Option<u32>,
}

impl QueuePolicy {
    /// Parse policy from a queue.declare arguments field table. Unknown keys
    /// are silently ignored (RabbitMQ validates known keys; P6 is lenient).
    pub fn parse(args: &FieldTable) -> Self {
        let mut p = QueuePolicy::default();
        if let Some(v) = args.get("x-message-ttl") {
            if let FieldValue::UnsignedInt(n) = v {
                p.message_ttl = Some(*n as u64);
            } else if let FieldValue::SignedInt(n) = v {
                p.message_ttl = Some(*n as u64);
            }
        }
        if let Some(FieldValue::LongString(b)) = args.get("x-dead-letter-exchange") {
            p.dlx_exchange = String::from_utf8(b.clone()).ok();
        }
        if let Some(FieldValue::LongString(b)) = args.get("x-dead-letter-routing-key") {
            p.dlx_routing_key = String::from_utf8(b.clone()).ok();
        }
        if let Some(v) = args.get("x-max-priority") {
            if let FieldValue::UnsignedByte(n) = v {
                p.max_priority = Some(*n);
            } else if let FieldValue::SignedByte(n) = v {
                p.max_priority = Some(*n as u8);
            }
        }
        if let Some(v) = args.get("x-max-length") {
            if let FieldValue::UnsignedInt(n) = v {
                p.max_length = Some(*n as u64);
            } else if let FieldValue::SignedInt(n) = v {
                p.max_length = Some(*n as u64);
            }
        }
        if let Some(v) = args.get("x-max-length-bytes") {
            if let FieldValue::UnsignedInt(n) = v {
                p.max_length_bytes = Some(*n as u64);
            } else if let FieldValue::SignedInt(n) = v {
                p.max_length_bytes = Some(*n as u64);
            }
        }
        if let Some(FieldValue::LongString(b)) = args.get("x-queue-mode") {
            if b == b"lazy" {
                p.queue_mode = QueueMode::Lazy;
            }
        }
        if let Some(FieldValue::LongString(b)) = args.get("x-overflow") {
            if b == b"reject-publish" {
                p.overflow = Overflow::RejectPublish;
            }
        }
        if let Some(FieldValue::LongString(b)) = args.get("x-queue-type") {
            if b == b"quorum" {
                p.queue_type = QueueType::Quorum;
            }
        }
        if let Some(v) = args.get("x-delivery-limit") {
            if let FieldValue::UnsignedInt(n) = v {
                p.delivery_limit = Some(*n);
            } else if let FieldValue::SignedInt(n) = v {
                p.delivery_limit = Some(*n as u32);
            }
        }
        p
    }

    /// Whether this queue dead-letters expired/dropped messages.
    pub fn has_dlx(&self) -> bool {
        self.dlx_exchange.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(entries: &[(&str, FieldValue)]) -> FieldTable {
        let mut t = FieldTable::new();
        for (k, v) in entries {
            t.push(*k, v.clone());
        }
        t
    }

    #[test]
    fn parses_message_ttl() {
        let t = table(&[("x-message-ttl", FieldValue::UnsignedInt(1000))]);
        let p = QueuePolicy::parse(&t);
        assert_eq!(p.message_ttl, Some(1000));
    }

    #[test]
    fn parses_dlx() {
        let t = table(&[
            ("x-dead-letter-exchange", FieldValue::LongString(b"dlx".to_vec())),
            ("x-dead-letter-routing-key", FieldValue::LongString(b"rk".to_vec())),
        ]);
        let p = QueuePolicy::parse(&t);
        assert_eq!(p.dlx_exchange.as_deref(), Some("dlx"));
        assert_eq!(p.dlx_routing_key.as_deref(), Some("rk"));
        assert!(p.has_dlx());
    }

    #[test]
    fn parses_max_priority() {
        let t = table(&[("x-max-priority", FieldValue::UnsignedByte(5))]);
        let p = QueuePolicy::parse(&t);
        assert_eq!(p.max_priority, Some(5));
    }

    #[test]
    fn parses_max_length() {
        let t = table(&[("x-max-length", FieldValue::UnsignedInt(10))]);
        let p = QueuePolicy::parse(&t);
        assert_eq!(p.max_length, Some(10));
    }

    #[test]
    fn parses_queue_mode_lazy() {
        let t = table(&[("x-queue-mode", FieldValue::LongString(b"lazy".to_vec()))]);
        let p = QueuePolicy::parse(&t);
        assert_eq!(p.queue_mode, QueueMode::Lazy);
    }

    #[test]
    fn parses_overflow_reject_publish() {
        let t = table(&[("x-overflow", FieldValue::LongString(b"reject-publish".to_vec()))]);
        let p = QueuePolicy::parse(&t);
        assert_eq!(p.overflow, Overflow::RejectPublish);
    }

    #[test]
    fn defaults_are_sensible() {
        let p = QueuePolicy::parse(&FieldTable::new());
        assert_eq!(p.message_ttl, None);
        assert!(!p.has_dlx());
        assert_eq!(p.queue_mode, QueueMode::Default);
        assert_eq!(p.overflow, Overflow::DropHead);
    }

    #[test]
    fn parses_queue_type_and_delivery_limit() {
        let t = table(&[
            ("x-queue-type", FieldValue::LongString(b"quorum".to_vec())),
            ("x-delivery-limit", FieldValue::UnsignedInt(5)),
        ]);
        let p = QueuePolicy::parse(&t);
        assert_eq!(p.queue_type, QueueType::Quorum);
        assert_eq!(p.delivery_limit, Some(5));

        // Defaults when args absent.
        let empty = QueuePolicy::parse(&FieldTable::new());
        assert_eq!(empty.queue_type, QueueType::Classic);
        assert_eq!(empty.delivery_limit, None);
    }
}
