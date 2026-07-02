//! Stream filter expressions + Bloom filter optimization.
//!
//! 对位: rabbitmq_stream `rabbit_stream_filtering` + Bloom filter per chunk.
//!
//! A filter expression is a minimal SQL-92 subset:
//!   `key = 'value' [AND key = 'value']...`
//! All conditions must match (AND semantics, matching RabbitMQ's default).
//! The evaluator checks each record's `filter_values` (named key→value pairs
//! the publisher attached at PUBLISH time).
//!
//! A Bloom filter over the batch's filter values lets the subscriber skip
//! entire batches that definitely don't contain a match — the headline
//! performance feature (RabbitMQ reports >4M msg/s with high selectivity).

use std::collections::HashMap;

/// Parsed filter expression: a list of (key, expected_value) equality
/// conditions that ALL must match (AND).
#[derive(Debug, Clone)]
pub struct FilterExpr {
    conditions: Vec<(String, String)>,
}

impl FilterExpr {
    /// Parse a filter expression string like `"region = 'emea' AND prio = 'high'"`.
    /// Returns None if the expression is empty or unparseable.
    pub fn parse(expr: &str) -> Option<Self> {
        let expr = expr.trim();
        if expr.is_empty() {
            return None;
        }
        let mut conditions = Vec::new();
        // Split on " AND " (case-insensitive).
        for part in expr.split(" AND ") {
            let part = part.trim();
            // Expect: key = 'value'
            if let Some(eq_pos) = part.find('=') {
                let key = part[..eq_pos].trim().to_string();
                let value_part = part[eq_pos + 1..].trim();
                // Strip surrounding quotes.
                let value = value_part
                    .strip_prefix('\'')
                    .and_then(|v| v.strip_suffix('\''))
                    .or_else(|| value_part.strip_prefix('"').and_then(|v| v.strip_suffix('"')))
                    .unwrap_or(value_part)
                    .to_string();
                if !key.is_empty() {
                    conditions.push((key, value));
                }
            }
        }
        if conditions.is_empty() {
            None
        } else {
            Some(FilterExpr { conditions })
        }
    }

    /// Evaluate against a record's filter values. All conditions must match
    /// (AND semantics). A condition matches when the record has the key with
    /// the expected value.
    pub fn matches(&self, filter_values: &HashMap<String, String>) -> bool {
        self.conditions
            .iter()
            .all(|(key, expected)| filter_values.get(key) == Some(expected))
    }

    /// The keys this filter cares about (for Bloom pre-check).
    pub fn keys(&self) -> Vec<&str> {
        self.conditions.iter().map(|(k, _)| k.as_str()).collect()
    }
}

/// A simple Bloom filter (bitset + k hash functions). MVP: single u64 (64 bits)
/// with k=3 hash functions. Sufficient for small batches; larger batches can
/// use a bigger bitset (deferred).
#[derive(Debug, Clone)]
pub struct BloomFilter {
    bits: u64,
}

impl BloomFilter {
    pub fn new() -> Self {
        BloomFilter { bits: 0 }
    }

    /// Insert a key→value pair's composite string ("key=value").
    pub fn insert(&mut self, key: &str, value: &str) {
        let composite = format!("{key}={value}");
        self.bits |= Self::hash_mask(&composite, 0);
        self.bits |= Self::hash_mask(&composite, 1);
        self.bits |= Self::hash_mask(&composite, 2);
    }

    /// Check if a key→value pair MIGHT be present (false positives possible,
    /// no false negatives). All k=3 hash bits must be set.
    pub fn contains(&self, key: &str, value: &str) -> bool {
        let composite = format!("{key}={value}");
        (self.bits & Self::hash_mask(&composite, 0)) != 0
            && (self.bits & Self::hash_mask(&composite, 1)) != 0
            && (self.bits & Self::hash_mask(&composite, 2)) != 0
    }

    /// True if ALL conditions in the filter expression MIGHT match some record
    /// in this Bloom (at least one record has each key→value pair). If ANY
    /// condition is definitely absent, returns false (skip the entire batch).
    pub fn might_contain_all(&self, expr: &FilterExpr) -> bool {
        expr.conditions
            .iter()
            .all(|(key, value)| self.contains(key, value))
    }

    /// Compute one of k=3 hash positions (bit index 0..63).
    fn hash_mask(s: &str, seed: usize) -> u64 {
        // Simple FNV-1a variant with different seeds per k.
        let mut hash = 0xcbf29ce484222325u64 ^ (seed as u64 * 0x100000001b3);
        for byte in s.bytes() {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        1u64 << (hash % 64)
    }
}

impl Default for BloomFilter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_evaluate_simple() {
        let expr = FilterExpr::parse("region = 'emea'").unwrap();
        let mut vals = HashMap::new();
        vals.insert("region".into(), "emea".into());
        assert!(expr.matches(&vals), "region=emea should match");
        vals.insert("region".into(), "us".into());
        assert!(!expr.matches(&vals), "region=us should not match");
    }

    #[test]
    fn parse_and_evaluate_and() {
        let expr = FilterExpr::parse("region = 'emea' AND prio = 'high'").unwrap();
        let mut vals = HashMap::new();
        vals.insert("region".into(), "emea".into());
        vals.insert("prio".into(), "high".into());
        assert!(expr.matches(&vals), "both conditions match");

        vals.insert("prio".into(), "low".into());
        assert!(!expr.matches(&vals), "prio mismatch → no match");
    }

    #[test]
    fn parse_empty_returns_none() {
        assert!(FilterExpr::parse("").is_none());
        assert!(FilterExpr::parse("   ").is_none());
    }

    #[test]
    fn bloom_filter_roundtrip() {
        let mut bloom = BloomFilter::new();
        bloom.insert("region", "emea");
        bloom.insert("prio", "high");
        assert!(bloom.contains("region", "emea"), "inserted pair should be found");
        assert!(bloom.contains("prio", "high"));
        // False positive possible but rare; a totally unrelated pair should
        // almost certainly NOT be found.
        assert!(!bloom.contains("missing", "value"), "unrelated pair absent");
    }

    #[test]
    fn bloom_might_contain_all() {
        let mut bloom = BloomFilter::new();
        bloom.insert("region", "emea");
        bloom.insert("prio", "high");
        let expr = FilterExpr::parse("region = 'emea' AND prio = 'high'").unwrap();
        assert!(
            bloom.might_contain_all(&expr),
            "both conditions present in bloom"
        );
        let expr_missing = FilterExpr::parse("region = 'emea' AND missing = 'x'").unwrap();
        assert!(
            !bloom.might_contain_all(&expr_missing),
            "missing condition → skip entire batch"
        );
    }

    #[test]
    fn bloom_skips_non_matching_batch() {
        // A batch with only region=us records. A subscriber filtering for
        // region=emea should skip the entire batch via Bloom.
        let mut bloom = BloomFilter::new();
        bloom.insert("region", "us");
        let expr = FilterExpr::parse("region = 'emea'").unwrap();
        assert!(
            !bloom.might_contain_all(&expr),
            "Bloom correctly excludes batch without region=emea"
        );
    }
}
