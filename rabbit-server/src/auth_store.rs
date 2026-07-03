//! User database for authentication + vhost access control + per-vhost
//! permissions.
//!
//! 对位: deps/rabbit/src/rabbit_auth_backend_internal.erl +
//! deps/rabbit/src/rabbit_access_control.erl. In-memory user + permission
//! tables; persistence to Khepri is a later phase (restart resets to defaults,
//! restorable via `POST /api/definitions`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

/// A registered user.
#[derive(Debug, Clone)]
pub struct User {
    pub password: String,
    /// Allowed vhost patterns. `["*"]` = all vhosts. (In RabbitMQ this is
    /// derived from the permission table; we keep an explicit set for the
    /// existing `has_vhost_access` auth check.)
    pub vhosts: HashSet<String>,
    /// Role tags: `management`, `policymaker`, `monitoring`, `administrator`.
    /// 对位: RabbitMQ user tags. Drives `/api/whoami` + (later) management
    /// authorization.
    pub tags: Vec<String>,
}

/// Per-(vhost, user) permission grant. Each field is a regex matched against
/// the resource name (queue/exchange). `^$` = deny all, `.*` = allow all.
/// 对位: deps/rabbit/src/rabbit_auth_backend_internal permission record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Permission {
    pub configure: String,
    pub write: String,
    pub read: String,
}

pub type SharedUserStore = Arc<RwLock<HashMap<String, User>>>;
/// Key = (vhost, username).
pub type SharedPermissionStore = Arc<RwLock<HashMap<(String, String), Permission>>>;

/// Create a fresh user store seeded with the RabbitMQ default `guest/guest`
/// with access to all vhosts (`*`) + administrator tag. P8 relaxes the
/// localhost-only restriction to ease testing; enable it via
/// `check_guest_localhost`.
pub fn default_store() -> SharedUserStore {
    let mut users = HashMap::new();
    users.insert(
        "guest".to_string(),
        User {
            password: "guest".to_string(),
            vhosts: ["*".to_string()].into_iter().collect(),
            tags: ["administrator".to_string()].into_iter().collect(),
        },
    );
    Arc::new(RwLock::new(users))
}

/// A fresh permission store seeded with full (`.*`) grants for `guest` on the
/// default vhost `/`. 对位: RabbitMQ's default guest permission.
pub fn default_permissions() -> SharedPermissionStore {
    let mut perms = HashMap::new();
    perms.insert(
        ("/".to_string(), "guest".to_string()),
        Permission {
            configure: ".*".to_string(),
            write: ".*".to_string(),
            read: ".*".to_string(),
        },
    );
    Arc::new(RwLock::new(perms))
}

/// Check if `user` has access to `vhost`.
pub fn has_vhost_access(user: &User, vhost: &str) -> bool {
    user.vhosts.contains("*") || user.vhosts.contains(vhost)
}

// ---- CRUD helpers (used by the management API) ----

/// `(name, tags)` for every user, sorted by name.
pub fn list_users(store: &SharedUserStore) -> Vec<(String, Vec<String>)> {
    let mut out: Vec<_> = store
        .read()
        .unwrap()
        .iter()
        .map(|(name, u)| (name.clone(), u.tags.clone()))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Create or overwrite. Returns the previous password if overwritten.
pub fn upsert_user(
    store: &SharedUserStore,
    name: &str,
    password: &str,
    tags: Vec<String>,
) -> Option<String> {
    let mut s = store.write().unwrap();
    let prev = s.get(name).map(|u| u.password.clone());
    s.insert(
        name.to_string(),
        User {
            password: password.to_string(),
            vhosts: ["*".to_string()].into_iter().collect(),
            tags,
        },
    );
    prev
}

pub fn delete_user(store: &SharedUserStore, name: &str) -> bool {
    store.write().unwrap().remove(name).is_some()
}

/// All grants as `(vhost, user, permission)` tuples (sorted for stable output).
pub fn list_permissions(store: &SharedPermissionStore) -> Vec<(String, String, Permission)> {
    let mut out: Vec<_> = store
        .read()
        .unwrap()
        .iter()
        .map(|((v, u), p)| (v.clone(), u.clone(), p.clone()))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    out
}

pub fn upsert_permission(
    store: &SharedPermissionStore,
    vhost: &str,
    user: &str,
    perm: Permission,
) {
    store
        .write()
        .unwrap()
        .insert((vhost.to_string(), user.to_string()), perm);
}

pub fn delete_permission(store: &SharedPermissionStore, vhost: &str, user: &str) -> bool {
    store
        .write()
        .unwrap()
        .remove(&(vhost.to_string(), user.to_string()))
        .is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_store_has_admin_guest() {
        let s = default_store();
        let g = s.read().unwrap().get("guest").cloned().unwrap();
        assert_eq!(g.password, "guest");
        assert!(g.tags.contains(&"administrator".to_string()));
    }

    #[test]
    fn user_crud() {
        let s = default_store();
        assert!(upsert_user(&s, "alice", "pw", vec!["management".into()]).is_none());
        assert_eq!(list_users(&s).iter().filter(|(n, _)| n == "alice").count(), 1);
        // overwrite returns prev password
        assert_eq!(
            upsert_user(&s, "alice", "pw2", vec!["management".into()]),
            Some("pw".to_string())
        );
        assert!(delete_user(&s, "alice"));
        assert!(!delete_user(&s, "alice"));
    }

    #[test]
    fn permission_crud() {
        let s = default_permissions();
        assert_eq!(list_permissions(&s).len(), 1);
        upsert_permission(
            &s,
            "/",
            "bob",
            Permission {
                configure: ".*".into(),
                write: ".*".into(),
                read: "^amq\\.".into(),
            },
        );
        let got = list_permissions(&s)
            .into_iter()
            .find(|(_, u, _)| u == "bob")
            .unwrap()
            .2;
        assert_eq!(got.read, "^amq\\.");
        assert!(delete_permission(&s, "/", "bob"));
        assert!(!delete_permission(&s, "/", "bob"));
    }
}
