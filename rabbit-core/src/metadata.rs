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
///
/// `arguments` carries the headers-match table for headers exchanges
/// (`x-match`, the header predicates); ignored by direct/fanout/topic.
#[derive(Debug, Clone)]
pub struct Binding {
    pub queue: String,
    pub routing_key: String,
    pub arguments: amqp_codec::domain::FieldTable,
}

/// In-memory broker metadata. Read-heavy (routing on every publish) so callers
/// wrap it in `Arc<RwLock<Metadata>>`.
#[derive(Debug, Clone, Default)]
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

    pub fn bind(
        &mut self,
        queue: &str,
        exchange: &str,
        routing_key: &str,
        arguments: amqp_codec::domain::FieldTable,
    ) {
        self.bindings
            .entry(exchange.to_string())
            .or_default()
            .push(Binding {
                queue: queue.to_string(),
                routing_key: routing_key.to_string(),
                arguments,
            });
    }

    /// Resolve the target queue names for a publish to `exchange`/`routing_key`.
    /// For headers exchanges the caller must use [`Metadata::route_with_headers`].
    ///
    /// 对位: rabbit_exchange_type_direct/fanout/topic route/3 +
    /// rabbit_db_binding:match_routing_key / rabbit_db_topic_exchange:match.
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
            ExchangeType::Topic => unique_queues(bindings.iter().filter_map(|b| {
                if topic_match(&b.routing_key, routing_key) {
                    Some(&b.queue)
                } else {
                    None
                }
            })),
            // Headers exchanges need message headers; use route_with_headers.
            ExchangeType::Headers => Vec::new(),
        }
    }

    /// Like `route` but also takes the message's `headers` table, used by
    /// headers-exchange matching. Non-headers exchanges ignore the headers.
    ///
    /// 对位: rabbit_exchange_type_headers route/3 + match_all/match_any.
    pub fn route_with_headers(
        &self,
        exchange: &str,
        routing_key: &str,
        headers: &amqp_codec::domain::FieldTable,
    ) -> Vec<String> {
        // Default exchange and non-headers exchanges: delegate to the
        // headers-agnostic path (handles the default-exchange-by-name rule too).
        let is_headers = self
            .exchanges
            .get(exchange)
            .map(|e| matches!(e.exchange_type, ExchangeType::Headers))
            .unwrap_or(false);
        if !is_headers {
            return self.route(exchange, routing_key);
        }
        let bindings = self.bindings.get(exchange).cloned().unwrap_or_default();
        unique_queues(bindings.iter().filter_map(|b| {
            if headers_match(&b.arguments, headers) {
                Some(&b.queue)
            } else {
                None
            }
        }))
    }
}

/// AMQP topic match: does `pattern` (binding key) match `key` (routing key)?
/// Both are dot-separated words. `*` matches exactly one word; `#` matches zero
/// or more words.
///
/// 对位: rabbit_db_topic_exchange trie_match_v3 + trie_match_skip_any_v3.
fn topic_match(pattern: &str, key: &str) -> bool {
    let p: Vec<&str> = pattern.split('.').collect();
    let k: Vec<&str> = key.split('.').collect();
    topic_match_words(&p, &k)
}

fn topic_match_words(pattern: &[&str], key: &[&str]) -> bool {
    match (pattern.split_first(), key.split_first()) {
        (None, None) => true,
        (None, Some(_)) => false,
        (Some((p, prest)), key_rest) => {
            if *p == "#" {
                // # matches zero or more words.
                match key_rest {
                    None => topic_match_words(prest, &[]),
                    Some((_, krest)) => {
                        // Either consume one key word (keep #) or skip # here.
                        topic_match_words(prest, key) || topic_match_words(pattern, krest)
                    }
                }
            } else if let Some((k, krest)) = key_rest {
                if *p == "*" || p == k {
                    topic_match_words(prest, krest)
                } else {
                    false
                }
            } else {
                false
            }
        }
    }
}

/// Headers-exchange match for one binding. `args` is the binding's arguments
/// table (x-match + predicates); `headers` is the message's headers table.
///
/// 对位: rabbit_exchange_type_headers match_all/match_any/match/match_x.
fn headers_match(
    args: &amqp_codec::domain::FieldTable,
    headers: &amqp_codec::domain::FieldTable,
) -> bool {
    use amqp_codec::domain::FieldValue;
    let x_match = args
        .get("x-match")
        .and_then(|v| match v {
            FieldValue::LongString(b) => std::str::from_utf8(b).ok(),
            _ => None,
        })
        .unwrap_or("all");
    let with_x = x_match.ends_with("-with-x");
    let any = x_match.starts_with("any");

    let predicates: Vec<(&str, &FieldValue)> = args
        .entries
        .iter()
        .filter(|(k, _)| k.as_str() != "x-match" && (!with_x || k.starts_with("x-")))
        .map(|(k, v)| (k.as_str(), v))
        .collect();

    let one_matches = |(k, v): (&str, &FieldValue)| -> bool {
        match v {
            FieldValue::Void => headers.get(k).is_some(),
            other => headers.get(k).map(|hv| hv == other).unwrap_or(false),
        }
    };

    if any {
        predicates.iter().any(|p| one_matches(*p))
    } else {
        // `all` (and `all-with-x`): empty predicate set matches (per Erlang match_all([]) -> true).
        predicates.iter().all(|p| one_matches(*p))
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
    fn empty_table() -> amqp_codec::domain::FieldTable {
        amqp_codec::domain::FieldTable::new()
    }
    fn headers_exchange(meta: &mut Metadata, name: &str) {
        meta.declare_exchange(Exchange {
            name: name.into(),
            exchange_type: ExchangeType::Headers,
            durable: false,
        });
    }
    fn topic_exchange(meta: &mut Metadata, name: &str) {
        meta.declare_exchange(Exchange {
            name: name.into(),
            exchange_type: ExchangeType::Topic,
            durable: false,
        });
    }
    fn hdr(entries: &[(&str, amqp_codec::domain::FieldValue)]) -> amqp_codec::domain::FieldTable {
        let mut t = amqp_codec::domain::FieldTable::new();
        for (k, v) in entries {
            t.push(*k, v.clone());
        }
        t
    }

    // ---- topic ----

    #[test]
    fn topic_star_matches_one_word() {
        let mut m = Metadata::new();
        topic_exchange(&mut m, "tx");
        queue(&mut m, "q");
        m.bind("q", "tx", "logs.*", empty_table());
        assert_eq!(m.route("tx", "logs.error"), vec!["q".to_string()]);
        assert_eq!(m.route("tx", "logs.error.crit"), Vec::<String>::new());
        assert_eq!(m.route("tx", "logs"), Vec::<String>::new());
    }

    #[test]
    fn topic_hash_matches_zero_or_more_words() {
        let mut m = Metadata::new();
        topic_exchange(&mut m, "tx");
        queue(&mut m, "q");
        m.bind("q", "tx", "logs.#", empty_table());
        assert_eq!(m.route("tx", "logs"), vec!["q".to_string()]);
        assert_eq!(m.route("tx", "logs.error"), vec!["q".to_string()]);
        assert_eq!(m.route("tx", "logs.error.crit"), vec!["q".to_string()]);
        assert_eq!(m.route("tx", "warnings.error"), Vec::<String>::new());
    }

    #[test]
    fn topic_hash_alone_matches_everything() {
        let mut m = Metadata::new();
        topic_exchange(&mut m, "tx");
        queue(&mut m, "q");
        m.bind("q", "tx", "#", empty_table());
        assert_eq!(m.route("tx", ""), vec!["q".to_string()]);
        assert_eq!(m.route("tx", "a.b.c"), vec!["q".to_string()]);
    }

    #[test]
    fn topic_multiple_bindings_distinct_queues() {
        let mut m = Metadata::new();
        topic_exchange(&mut m, "tx");
        queue(&mut m, "errors");
        queue(&mut m, "all");
        m.bind("errors", "tx", "logs.error", empty_table());
        m.bind("all", "tx", "logs.#", empty_table());
        let r = m.route("tx", "logs.error");
        assert_eq!(r.len(), 2);
        let r = m.route("tx", "logs.info");
        assert_eq!(r, vec!["all".to_string()]);
    }

    // ---- headers ----

    #[test]
    fn headers_all_requires_every_predicate() {
        let mut m = Metadata::new();
        headers_exchange(&mut m, "hx");
        queue(&mut m, "q");
        m.bind(
            "q",
            "hx",
            "",
            hdr(&[
                ("x-match", amqp_codec::domain::FieldValue::LongString(b"all".to_vec())),
                ("format", amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec())),
                ("type", amqp_codec::domain::FieldValue::LongString(b"report".to_vec())),
            ]),
        );
        let both = hdr(&[
            ("format", amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec())),
            ("type", amqp_codec::domain::FieldValue::LongString(b"report".to_vec())),
        ]);
        assert_eq!(m.route_with_headers("hx", "", &both), vec!["q".to_string()]);

        let one = hdr(&[(
            "format",
            amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec()),
        )]);
        assert_eq!(m.route_with_headers("hx", "", &one), Vec::<String>::new());
    }

    #[test]
    fn headers_any_matches_on_one() {
        let mut m = Metadata::new();
        headers_exchange(&mut m, "hx");
        queue(&mut m, "q");
        m.bind(
            "q",
            "hx",
            "",
            hdr(&[
                ("x-match", amqp_codec::domain::FieldValue::LongString(b"any".to_vec())),
                ("format", amqp_codec::domain::FieldValue::LongString(b"pdf".to_vec())),
                ("type", amqp_codec::domain::FieldValue::LongString(b"report".to_vec())),
            ]),
        );
        let one = hdr(&[(
            "type",
            amqp_codec::domain::FieldValue::LongString(b"report".to_vec()),
        )]);
        assert_eq!(m.route_with_headers("hx", "", &one), vec!["q".to_string()]);
    }

    #[test]
    fn headers_void_predicate_matches_presence() {
        let mut m = Metadata::new();
        headers_exchange(&mut m, "hx");
        queue(&mut m, "q");
        m.bind(
            "q",
            "hx",
            "",
            hdr(&[
                ("x-match", amqp_codec::domain::FieldValue::LongString(b"any".to_vec())),
                ("flag", amqp_codec::domain::FieldValue::Void),
            ]),
        );
        let with = hdr(&[(
            "flag",
            amqp_codec::domain::FieldValue::LongString(b"anything".to_vec()),
        )]);
        assert_eq!(m.route_with_headers("hx", "", &with), vec!["q".to_string()]);
        let without = hdr(&[]);
        assert_eq!(m.route_with_headers("hx", "", &without), Vec::<String>::new());
    }

    #[test]
    fn direct_routes_exact_match() {
        let mut m = Metadata::new();
        direct(&mut m, "x");
        queue(&mut m, "q");
        m.bind("q", "x", "rk", empty_table());
        assert_eq!(m.route("x", "rk"), vec!["q".to_string()]);
        assert!(m.route("x", "other").is_empty());
    }

    #[test]
    fn direct_two_queues_same_key_are_deduped_and_preserved() {
        let mut m = Metadata::new();
        direct(&mut m, "x");
        queue(&mut m, "q1");
        queue(&mut m, "q2");
        m.bind("q1", "x", "rk", empty_table());
        m.bind("q2", "x", "rk", empty_table());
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
        m.bind("q1", "fx", "anything", empty_table());
        m.bind("q2", "fx", "different", empty_table());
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
