//! Named / operator policies — regex-matched, priority-ordered sets of
//! `x-*` arguments applied to matching queues/exchanges at declare time.
//!
//! 对位: deps/rabbit/src/rabbit_policy.erl + rabbit_policy_recoder.erl. In-memory
//! this phase (not persisted; restorable via `POST /api/definitions`). Applied
//! by the channel at `queue.declare`: the effective policy's `definition` is
//! merged onto the declare `arguments` (explicit args win), then
//! [`QueuePolicy::parse`] consumes the result. Live re-application to running
//! queues is deferred (see management-api spec §7).

use std::sync::{Arc, RwLock};

use amqp_codec::domain::{FieldValue, FieldTable};
use regex::Regex;
use serde_json::Value;

/// Which resource type a policy applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApplyTo {
    Queues,
    Exchanges,
    All,
}

impl ApplyTo {
    pub fn matches(self, kind: ApplyTo) -> bool {
        match (self, kind) {
            (ApplyTo::All, _) => true,
            (a, b) => a == b,
        }
    }
}

/// One named or operator policy.
#[derive(Debug, Clone)]
pub struct Policy {
    pub vhost: String,
    pub name: String,
    /// Regex matched against the resource name. 对位: RabbitMQ policy pattern.
    pub pattern: String,
    pub apply_to: ApplyTo,
    pub priority: i32,
    /// e.g. `{"x-message-ttl": 60000, "x-dead-letter-exchange": "dlx"}`.
    pub definition: std::collections::HashMap<String, Value>,
    /// `true` for operator policies (override user policies at equal/higher
    /// priority). 对位: `rabbit_operator_policies`.
    pub operator: bool,
}

pub type PolicyRegistry = Arc<RwLock<Vec<Policy>>>;

pub fn new_policy_registry() -> PolicyRegistry {
    Arc::new(RwLock::new(Vec::new()))
}

/// A plugin-style runtime parameter. 对位: `runtime_parameters` in
/// `deps/rabbit/src/rabbit_runtime_parameters.erl`. Stored for API parity; no
/// plugin consumes them yet (no plugin mechanism).
#[derive(Debug, Clone)]
pub struct Parameter {
    pub component: String,
    pub name: String,
    pub vhost: String,
    pub value: Value,
}

pub type ParameterStore = Arc<RwLock<Vec<Parameter>>>;

pub fn new_parameter_store() -> ParameterStore {
    Arc::new(RwLock::new(Vec::new()))
}

pub fn list_parameters(store: &ParameterStore) -> Vec<Parameter> {
    store.read().unwrap().clone()
}

pub fn upsert_parameter(store: &ParameterStore, param: Parameter) {
    let mut s = store.write().unwrap();
    if let Some(existing) = s.iter_mut().find(|p| {
        p.component == param.component && p.name == param.name && p.vhost == param.vhost
    }) {
        *existing = param;
    } else {
        s.push(param);
    }
}

pub fn clear_parameter(store: &ParameterStore, component: &str, name: &str, vhost: &str) -> bool {
    let before = store.read().unwrap().len();
    store.write().unwrap().retain(|p| {
        !(p.component == component && p.name == name && p.vhost == vhost)
    });
    store.read().unwrap().len() != before
}

pub fn list_policies(reg: &PolicyRegistry) -> Vec<Policy> {
    reg.read().unwrap().clone()
}

/// Upsert by (vhost, name, operator). Replaces an existing entry with the
/// same triple; otherwise appends.
pub fn upsert_policy(reg: &PolicyRegistry, policy: Policy) {
    let mut store = reg.write().unwrap();
    if let Some(existing) = store.iter_mut().find(|p| {
        p.vhost == policy.vhost && p.name == policy.name && p.operator == policy.operator
    }) {
        *existing = policy;
    } else {
        store.push(policy);
    }
}

pub fn clear_policy(reg: &PolicyRegistry, vhost: &str, name: &str, operator: bool) -> bool {
    let before = reg.read().unwrap().len();
    reg.write().unwrap().retain(|p| {
        !(p.vhost == vhost && p.name == name && p.operator == operator)
    });
    reg.read().unwrap().len() != before
}

/// The resolved effective definition for one resource: the merged key set of
/// the highest-priority matching user policy + the highest-priority matching
/// operator policy (operator wins on conflicting keys). 对位:
/// `rabbit_policy:effective_definition/3`.
pub fn effective_definition(
    registry: &PolicyRegistry,
    vhost: &str,
    resource_name: &str,
    apply_to: ApplyTo,
) -> std::collections::HashMap<String, Value> {
    let store = registry.read().unwrap();
    let mut user_match: Option<&Policy> = None;
    let mut op_match: Option<&Policy> = None;
    for p in store.iter() {
        if p.vhost != vhost || !p.apply_to.matches(apply_to) {
            continue;
        }
        let Ok(re) = Regex::new(&p.pattern) else {
            continue;
        };
        if !re.is_match(resource_name) {
            continue;
        }
        let slot = if p.operator { &mut op_match } else { &mut user_match };
        match slot {
            None => *slot = Some(p),
            Some(cur) if p.priority > cur.priority => *slot = Some(p),
            _ => {}
        }
    }
    let mut merged = std::collections::HashMap::new();
    if let Some(u) = user_match {
        for (k, v) in &u.definition {
            merged.insert(k.clone(), v.clone());
        }
    }
    if let Some(o) = op_match {
        for (k, v) in &o.definition {
            merged.insert(k.clone(), v.clone());
        }
    }
    merged
}

/// Merge `policy_def` into `declare_args` for keys not already present —
/// explicit declare args always win. 对位: `rabbit_policy:merge_arguments/2`.
pub fn merge_into_args(
    declare_args: &FieldTable,
    policy_def: &std::collections::HashMap<String, Value>,
) -> FieldTable {
    let mut out = declare_args.clone();
    for (k, v) in policy_def {
        if out.get(k).is_some() {
            continue; // explicit arg wins
        }
        if let Some(fv) = json_to_field_value(k, v) {
            out.push(k, fv);
        }
    }
    out
}

/// Convert a JSON policy definition value into the AMQP field type the matching
/// `x-*` key expects. Targets only the keys [`QueuePolicy::parse`] reads; other
/// keys are dropped (lenient, like the parser).
fn json_to_field_value(key: &str, v: &Value) -> Option<FieldValue> {
    match key {
        // byte-typed
        "x-max-priority" => v.as_u64().map(|n| FieldValue::UnsignedByte(n as u8)),
        // u32-typed
        "x-message-ttl" | "x-max-length" | "x-max-length-bytes" | "x-delivery-limit"
        | "x-max-in-memory-length" | "x-max-in-memory-bytes" => {
            v.as_u64().map(|n| FieldValue::UnsignedInt(n as u32))
        }
        // string-typed
        "x-dead-letter-exchange" | "x-dead-letter-routing-key" | "x-queue-mode"
        | "x-overflow" | "x-queue-type" | "x-dead-letter-strategy" | "x-single-active-consumer" => {
            v.as_str()
                .map(|s| FieldValue::LongString(s.as_bytes().to_vec()))
        }
        // boolean (x-single-active-consumer is actually bool, but streams only)
        "x-quorum-initial-group-size" => v.as_u64().map(|n| FieldValue::UnsignedInt(n as u32)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn def(pairs: &[(&str, Value)]) -> HashMap<String, Value> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()
    }

    #[test]
    fn highest_priority_user_policy_wins() {
        let reg = new_policy_registry();
        upsert_policy(&reg, Policy {
            vhost: "/".into(), name: "lo".into(), pattern: "^hi.*".into(), apply_to: ApplyTo::Queues,
            priority: 1, definition: def(&[("x-message-ttl", json(100))]), operator: false,
        });
        upsert_policy(&reg, Policy {
            vhost: "/".into(), name: "hi".into(), pattern: "^hi.*".into(), apply_to: ApplyTo::Queues,
            priority: 5, definition: def(&[("x-message-ttl", json(500))]), operator: false,
        });
        let eff = effective_definition(&reg, "/", "hi-queue", ApplyTo::Queues);
        assert_eq!(eff.get("x-message-ttl").and_then(|v| v.as_u64()), Some(500));
    }

    #[test]
    fn operator_overrides_user_on_conflict() {
        let reg = new_policy_registry();
        upsert_policy(&reg, Policy {
            vhost: "/".into(), name: "u".into(), pattern: ".*".into(), apply_to: ApplyTo::Queues,
            priority: 10, definition: def(&[("x-message-ttl", json(100)), ("x-max-length", json(10))]),
            operator: false,
        });
        upsert_policy(&reg, Policy {
            vhost: "/".into(), name: "op".into(), pattern: ".*".into(), apply_to: ApplyTo::Queues,
            priority: 1, definition: def(&[("x-message-ttl", json(999))]), operator: true,
        });
        let eff = effective_definition(&reg, "/", "q", ApplyTo::Queues);
        // operator wins on x-message-ttl even at lower priority (any operator > user)
        assert_eq!(eff.get("x-message-ttl").and_then(|v| v.as_u64()), Some(999));
        // non-conflicting user key survives
        assert_eq!(eff.get("x-max-length").and_then(|v| v.as_u64()), Some(10));
    }

    #[test]
    fn pattern_does_not_match() {
        let reg = new_policy_registry();
        upsert_policy(&reg, Policy {
            vhost: "/".into(), name: "p".into(), pattern: "^secret\\.".into(), apply_to: ApplyTo::Queues,
            priority: 1, definition: def(&[("x-message-ttl", json(100))]), operator: false,
        });
        let eff = effective_definition(&reg, "/", "public-queue", ApplyTo::Queues);
        assert!(eff.is_empty());
        let eff2 = effective_definition(&reg, "/", "secret.q", ApplyTo::Queues);
        assert!(eff2.contains_key("x-message-ttl"));
    }

    #[test]
    fn merge_respects_explicit_args() {
        let mut args = FieldTable::new();
        args.push("x-message-ttl", FieldValue::UnsignedInt(50));
        let policy_def = def(&[("x-message-ttl", json(500)), ("x-max-priority", json(9))]);
        let merged = merge_into_args(&args, &policy_def);
        // explicit ttl kept, policy priority added
        assert!(matches!(merged.get("x-message-ttl"), Some(FieldValue::UnsignedInt(50))));
        assert!(matches!(merged.get("x-max-priority"), Some(FieldValue::UnsignedByte(9))));
    }

    #[test]
    fn clear_removes_only_matching() {
        let reg = new_policy_registry();
        upsert_policy(&reg, Policy {
            vhost: "/".into(), name: "a".into(), pattern: ".*".into(), apply_to: ApplyTo::Queues,
            priority: 1, definition: HashMap::new(), operator: false,
        });
        upsert_policy(&reg, Policy {
            vhost: "/".into(), name: "a".into(), pattern: ".*".into(), apply_to: ApplyTo::Queues,
            priority: 1, definition: HashMap::new(), operator: true,
        });
        assert_eq!(list_policies(&reg).len(), 2);
        assert!(clear_policy(&reg, "/", "a", false));
        assert_eq!(list_policies(&reg).len(), 1);
        assert!(list_policies(&reg)[0].operator);
    }

    fn json(n: u64) -> Value {
        Value::Number(n.into())
    }
}
