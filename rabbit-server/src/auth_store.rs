//! User database for authentication + vhost access control.
//!
//! 对位: deps/rabbit/src/rabbit_auth_backend_internal.erl +
//! deps/rabbit/src/rabbit_access_control.erl. In-memory user table; file/user
//! database persistence is a later phase.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

/// A registered user.
#[derive(Debug, Clone)]
pub struct User {
    pub password: String,
    /// Allowed vhost patterns. `["*"]` = all vhosts.
    pub vhosts: HashSet<String>,
}

pub type SharedUserStore = Arc<RwLock<HashMap<String, User>>>;

/// Create a fresh user store seeded with the RabbitMQ default `guest/guest`
/// with access to all vhosts (`*`). P8 relaxes the localhost-only restriction
/// to ease testing; enable it via `check_guest_localhost`.
pub fn default_store() -> SharedUserStore {
    let mut users = HashMap::new();
    users.insert(
        "guest".to_string(),
        User {
            password: "guest".to_string(),
            vhosts: ["*".to_string()].into_iter().collect(),
        },
    );
    Arc::new(RwLock::new(users))
}

/// Check if `user` has access to `vhost`.
pub fn has_vhost_access(user: &User, vhost: &str) -> bool {
    user.vhosts.contains("*") || user.vhosts.contains(vhost)
}
