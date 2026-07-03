//! Access control: enforce per-(vhost, user) `configure`/`write`/`read` regex
//! grants on AMQP resource operations. 对位:
//! deps/rabbit/src/rabbit_access_control.erl `check_resource_access/3`.
//!
//! Semantics (simplified, documented in the security spec §3.5): missing grant
//! → deny; `.*` allows; `^$` denies; regex compile failure → deny.

use std::collections::HashMap;
use std::sync::Mutex;

use regex::Regex;

use crate::auth_store::{Permission, SharedPermissionStore};

/// The kind of access requested for a resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// Create/delete a resource (queue/exchange). 对位 `configure`.
    Configure,
    /// Publish to / bind-source on a resource. 对位 `write`.
    Write,
    /// Consume from / bind-destination on a resource. 对位 `read`.
    Read,
}

impl Op {
    fn field(self, p: &Permission) -> &str {
        match self {
            Op::Configure => &p.configure,
            Op::Write => &p.write,
            Op::Read => &p.read,
        }
    }
}

/// Process-wide regex cache, keyed by the regex source string. Compiles once
/// per unique grant string. 对位: rabbit_access_control compiles regexes per
/// request (with Erlang's regex cache); we use an explicit cache.
static REGEX_CACHE: Mutex<Option<HashMap<String, Option<Regex>>>> = Mutex::new(None);

fn cached_regex(src: &str) -> Option<Regex> {
    let mut cache = REGEX_CACHE.lock().unwrap();
    let cache = cache.get_or_insert_with(HashMap::new);
    if let Some(cached) = cache.get(src) {
        return cached.clone();
    }
    let compiled = Regex::new(src).ok();
    cache.insert(src.to_string(), compiled.clone());
    compiled
}

/// Check whether `user` may perform `op` on `resource` within `vhost`. No grant
/// for `(vhost, user)` → deny. 对位: `check_resource_access(User, Permission,
/// Resource)`.
pub fn check(
    perms: &SharedPermissionStore,
    user: &str,
    vhost: &str,
    op: Op,
    resource: &str,
) -> bool {
    let store = perms.read().unwrap();
    let Some(perm) = store.get(&(vhost.to_string(), user.to_string())) else {
        return false;
    };
    let pattern = op.field(perm);
    let Some(re) = cached_regex(pattern) else {
        return false;
    };
    re.is_match(resource)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth_store::{default_permissions, upsert_permission, Permission};

    #[test]
    fn allow_on_matching_regex() {
        let s = default_permissions();
        // guest has .*/.*/.* on / by default.
        assert!(check(&s, "guest", "/", Op::Configure, "myqueue"));
        assert!(check(&s, "guest", "/", Op::Write, "amq.fanout"));
        assert!(check(&s, "guest", "/", Op::Read, "q1"));
    }

    #[test]
    fn deny_when_no_grant() {
        let s = default_permissions();
        // "nobody" has no grant → denied on everything.
        assert!(!check(&s, "nobody", "/", Op::Read, "q1"));
    }

    #[test]
    fn deny_when_regex_excludes() {
        let s = default_permissions();
        upsert_permission(
            &s,
            "/",
            "readonly",
            Permission {
                configure: "^$".into(),
                write: "^$".into(),
                read: "^allow\\..*".into(),
            },
        );
        assert!(check(&s, "readonly", "/", Op::Read, "allow.q"));
        assert!(!check(&s, "readonly", "/", Op::Read, "deny.q"));
        assert!(!check(&s, "readonly", "/", Op::Configure, "x"));
    }

    #[test]
    fn deny_on_bad_regex() {
        let s = default_permissions();
        upsert_permission(
            &s,
            "/",
            "bad",
            Permission {
                configure: "(".into(), // invalid regex
                write: ".*".into(),
                read: ".*".into(),
            },
        );
        assert!(!check(&s, "bad", "/", Op::Configure, "x"));
    }
}
