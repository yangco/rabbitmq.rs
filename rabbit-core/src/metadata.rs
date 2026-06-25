//! Broker metadata store + exchange routing (single-node, in-memory).
//!
//! 对位: deps/rabbit 的 rabbit_db_exchange / rabbit_db_queue / rabbit_db_binding
//! (metadata) + rabbit_exchange_type_{direct,fanout}.erl (routing). P2 holds
//! exchange/queue/binding metadata in-memory; persistence (Khepri/Raft) is a
//! later phase.

use std::collections::HashMap;

use rabbitmq_common::ExchangeType;

/// An exchange declaration.
#[derive(Debug, Clone)]
pub struct Exchange {
    pub name: String,
    pub exchange_type: ExchangeType,
    pub durable: bool,
}

/// Static queue metadata. The live queue state lives in the `Queue` actor; this
/// is just the declaration record.
#[derive(Debug, Clone)]
pub struct QueueMeta {
    pub name: String,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
}

/// A binding from an exchange to a queue under a routing key.
#[derive(Debug, Clone)]
pub struct Binding {
    pub queue: String,
    pub routing_key: String,
}

/// In-memory broker metadata. Read-heavy (routing on every publish) so callers
/// wrap it in `Arc<RwLock<Metadata>>`.
#[derive(Debug, Default)]
pub struct Metadata {
    pub exchanges: HashMap<String, Exchange>,
    pub queues: HashMap<String, QueueMeta>,
    /// exchange name -> bindings on that exchange.
    pub bindings: HashMap<String, Vec<Binding>>,
}

impl Metadata {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn declare_exchange(&mut self, exchange: Exchange) {
        self.exchanges.insert(exchange.name.clone(), exchange);
    }

    /// Insert/replace queue metadata. Returns the previous meta if any.
    pub fn declare_queue(&mut self, meta: QueueMeta) -> Option<QueueMeta> {
        self.queues.insert(meta.name.clone(), meta)
    }

    pub fn queue_exists(&self, name: &str) -> bool {
        self.queues.contains_key(name)
    }

    pub fn lookup_queue(&self, name: &str) -> Option<&QueueMeta> {
        self.queues.get(name)
    }

    pub fn bind(&mut self, queue: &str, exchange: &str, routing_key: &str) {
        self.bindings
            .entry(exchange.to_string())
            .or_default()
            .push(Binding {
                queue: queue.to_string(),
                routing_key: routing_key.to_string(),
            });
    }

    /// Resolve the target queue names for a publish to `exchange`/`routing_key`.
    ///
    /// 对位: rabbit_exchange_type_direct/fanout route/3 +
    /// rabbit_db_binding:match_routing_key.
    pub fn route(&self, exchange: &str, routing_key: &str) -> Vec<String> {
        if exchange.is_empty() {
            // Default exchange: implicit direct binding by queue name.
            return if self.queue_exists(routing_key) {
                vec![routing_key.to_string()]
            } else {
                Vec::new()
            };
        }
        let Some(ex) = self.exchanges.get(exchange) else {
            return Vec::new();
        };
        let bindings = self.bindings.get(exchange).cloned().unwrap_or_default();
        match ex.exchange_type {
            ExchangeType::Fanout => unique_queues(bindings.iter().map(|b| &b.queue)),
            ExchangeType::Direct => unique_queues(
                bindings
                    .iter()
                    .filter(|b| b.routing_key == routing_key)
                    .map(|b| &b.queue),
            ),
            // Topic/headers land in P3; treat as no-match here.
            ExchangeType::Topic | ExchangeType::Headers => Vec::new(),
        }
    }
}

/// Preserve order while dropping duplicate queue names (a queue may be bound
/// several times to the same exchange).
fn unique_queues<'a, I: Iterator<Item = &'a String>>(names: I) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    for n in names {
        if seen.insert(n.clone()) {
            out.push(n.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn direct(meta: &mut Metadata, name: &str) {
        meta.declare_exchange(Exchange {
            name: name.into(),
            exchange_type: ExchangeType::Direct,
            durable: false,
        });
    }
    fn fanout(meta: &mut Metadata, name: &str) {
        meta.declare_exchange(Exchange {
            name: name.into(),
            exchange_type: ExchangeType::Fanout,
            durable: false,
        });
    }
    fn queue(meta: &mut Metadata, name: &str) {
        meta.declare_queue(QueueMeta {
            name: name.into(),
            durable: false,
            exclusive: false,
            auto_delete: false,
        });
    }

    #[test]
    fn direct_routes_exact_match() {
        let mut m = Metadata::new();
        direct(&mut m, "x");
        queue(&mut m, "q");
        m.bind("q", "x", "rk");
        assert_eq!(m.route("x", "rk"), vec!["q".to_string()]);
        assert!(m.route("x", "other").is_empty());
    }

    #[test]
    fn direct_two_queues_same_key_are_deduped_and_preserved() {
        let mut m = Metadata::new();
        direct(&mut m, "x");
        queue(&mut m, "q1");
        queue(&mut m, "q2");
        m.bind("q1", "x", "rk");
        m.bind("q2", "x", "rk");
        let r = m.route("x", "rk");
        assert_eq!(r.len(), 2);
        assert!(r.contains(&"q1".to_string()));
        assert!(r.contains(&"q2".to_string()));
    }

    #[test]
    fn fanout_routes_all_bindings_regardless_of_key() {
        let mut m = Metadata::new();
        fanout(&mut m, "fx");
        queue(&mut m, "q1");
        queue(&mut m, "q2");
        m.bind("q1", "fx", "anything");
        m.bind("q2", "fx", "different");
        let r = m.route("fx", "ignored");
        assert_eq!(r.len(), 2);
    }

    #[test]
    fn default_exchange_routes_by_queue_name() {
        let mut m = Metadata::new();
        queue(&mut m, "q");
        assert_eq!(m.route("", "q"), vec!["q".to_string()]);
        assert!(m.route("", "missing").is_empty());
    }

    #[test]
    fn unknown_exchange_returns_empty() {
        let m = Metadata::new();
        assert!(m.route("nope", "rk").is_empty());
    }
}
