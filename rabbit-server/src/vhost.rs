//! Virtual host registry.
//!
//! 对位: deps/rabbit/src/rabbit_vhost.erl. In-memory; persistence is a later
//! phase. The vhost is a real entity here (registry + permissions consult it),
//! but the broker currently operates a single logical namespace — queues /
//! exchanges are global, not partitioned by vhost (see management-api spec §7).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[derive(Debug, Clone)]
pub struct VhostMeta {
    pub name: String,
    pub tracing: bool,
    /// Default queue type for queues declared without an explicit type. Quorum
    /// is the only implemented type, so this is informational.
    pub default_queue_type: String,
}

pub type SharedVhostStore = Arc<RwLock<HashMap<String, VhostMeta>>>;

/// Seed a vhost store with the default vhost `/`.
pub fn default_vhosts() -> SharedVhostStore {
    let mut m = HashMap::new();
    m.insert(
        "/".to_string(),
        VhostMeta {
            name: "/".to_string(),
            tracing: false,
            default_queue_type: "quorum".to_string(),
        },
    );
    Arc::new(RwLock::new(m))
}

pub fn list_vhosts(store: &SharedVhostStore) -> Vec<VhostMeta> {
    let mut out: Vec<VhostMeta> = store.read().unwrap().values().cloned().collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

pub fn upsert_vhost(store: &SharedVhostStore, name: &str) {
    store.write().unwrap().insert(
        name.to_string(),
        VhostMeta {
            name: name.to_string(),
            tracing: false,
            default_queue_type: "quorum".to_string(),
        },
    );
}

/// Remove a vhost. Returns `false` if it is the default `/` (refused) or
/// absent. No resource cleanup is performed — vhost is not yet a namespace.
pub fn delete_vhost(store: &SharedVhostStore, name: &str) -> bool {
    if name == "/" {
        return false;
    }
    store.write().unwrap().remove(name).is_some()
}

pub fn vhost_exists(store: &SharedVhostStore, name: &str) -> bool {
    store.read().unwrap().contains_key(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_has_slash() {
        let s = default_vhosts();
        assert!(vhost_exists(&s, "/"));
        assert_eq!(list_vhosts(&s).len(), 1);
    }

    #[test]
    fn cannot_delete_default() {
        let s = default_vhosts();
        upsert_vhost(&s, "test");
        assert_eq!(list_vhosts(&s).len(), 2);
        assert!(!delete_vhost(&s, "/"), "default vhost must be refused");
        assert!(delete_vhost(&s, "test"));
        assert!(!delete_vhost(&s, "test"));
    }
}
