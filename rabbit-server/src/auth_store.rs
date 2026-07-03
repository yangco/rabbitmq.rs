//! User database for authentication + vhost access control + per-vhost
//! permissions.
//!
//! 对位: deps/rabbit/src/rabbit_auth_backend_internal.erl +
//! deps/rabbit/src/rabbit_access_control.erl. In-memory user + permission
//! tables; persistence to Khepri is a later phase (restart resets to defaults,
//! restorable via `POST /api/definitions`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use base64::Engine;
use rand::RngCore;
use sha2::{Digest, Sha256};

/// A registered user. `password` holds the stored credential — a
/// `$sha256$<salt>$<hash>` tagged string (see [`hash_password`]) or, for
/// migration, a plaintext value (no tag) verified directly.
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

// ---- Password hashing ----
//
// 对位: deps/rabbit/src/rabbit_password_hashing_sha256.erl. Stored format is a
// self-describing tag so a future migration (SHA-512, PBKDF2) can coexist:
//   `$sha256$<base64(salt)>$<base64(sha256(salt || password))>`
// A value with no `$sha256$` prefix is treated as plaintext (backward-compat /
// migration). Salt is 8 cryptographically-random bytes from `OsRng`.

const TAG: &str = "$sha256$";

/// Hash a plaintext password into the stored `$sha256$salt$hash` form.
pub fn hash_password(plain: &str) -> String {
    let mut salt = [0u8; 8];
    rand::rngs::OsRng.fill_bytes(&mut salt);
    hash_password_with_salt(plain, &salt)
}

fn hash_password_with_salt(plain: &str, salt: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(salt);
    hasher.update(plain.as_bytes());
    let hash = hasher.finalize();
    let b64 = base64::engine::general_purpose::STANDARD;
    format!("{TAG}{}${}", b64.encode(salt), b64.encode(hash))
}

/// Verify a plaintext candidate against a stored credential. Constant-time over
/// the hash bytes. Accepts plaintext-stored credentials too (migration).
pub fn verify_password(plain: &str, stored: &str) -> bool {
    let b64 = base64::engine::general_purpose::STANDARD;
    if let Some(rest) = stored.strip_prefix(TAG) {
        // rest = "<b64 salt>$<b64 hash>"
        let (salt_b64, hash_b64) = match rest.split_once('$') {
            Some(p) => p,
            None => return false,
        };
        let Ok(salt) = b64.decode(salt_b64.as_bytes()) else {
            return false;
        };
        let Ok(expected) = b64.decode(hash_b64.as_bytes()) else {
            return false;
        };
        let mut hasher = Sha256::new();
        hasher.update(&salt);
        hasher.update(plain.as_bytes());
        let actual = hasher.finalize();
        // Constant-time compare over the content. The length check leaks length
        // (acceptable — the hash is always 32 bytes; a malformed stored value
        // differs in length and is rejected).
        actual.as_slice().ct_eq(&expected)
    } else {
        // Plaintext fallback (legacy/migration). Plain `==` is acceptable here:
        // no hash to leak timing on, and this path is transitional only.
        plain == stored
    }
}

/// Constant-time byte-slice equality (content-time-constant; length leaks).
trait CtEq {
    fn ct_eq(&self, other: &[u8]) -> bool;
}
impl CtEq for [u8] {
    fn ct_eq(&self, other: &[u8]) -> bool {
        if self.len() != other.len() {
            return false;
        }
        let mut diff: u8 = 0;
        for (a, b) in self.iter().zip(other.iter()) {
            diff |= a ^ b;
        }
        diff == 0
    }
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
            password: hash_password("guest"),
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

/// Create or overwrite. Returns the previous password hash if overwritten.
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
            password: hash_password(password),
            vhosts: ["*".to_string()].into_iter().collect(),
            tags,
        },
    );
    prev
}

/// Create or overwrite with an already-hashed credential (e.g. definitions
/// import round-tripping `password_hash`). Returns the previous password hash.
pub fn upsert_user_hash(
    store: &SharedUserStore,
    name: &str,
    password_hash: String,
    tags: Vec<String>,
) -> Option<String> {
    let mut s = store.write().unwrap();
    let prev = s.get(name).map(|u| u.password.clone());
    s.insert(
        name.to_string(),
        User {
            password: password_hash,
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
        // password is now hashed, not plaintext "guest".
        assert_ne!(g.password, "guest");
        assert!(verify_password("guest", &g.password));
        assert!(g.tags.contains(&"administrator".to_string()));
    }

    #[test]
    fn user_crud() {
        let s = default_store();
        assert!(upsert_user(&s, "alice", "pw", vec!["management".into()]).is_none());
        assert_eq!(list_users(&s).iter().filter(|(n, _)| n == "alice").count(), 1);
        // overwrite returns prev password hash
        let prev = upsert_user(&s, "alice", "pw2", vec!["management".into()]);
        assert!(prev.is_some());
        assert!(prev.unwrap().starts_with("$sha256$"));
        assert!(delete_user(&s, "alice"));
        assert!(!delete_user(&s, "alice"));
    }

    #[test]
    fn hash_and_verify_roundtrip() {
        let stored = hash_password("s3cret");
        assert!(stored.starts_with("$sha256$"));
        assert!(verify_password("s3cret", &stored));
        assert!(!verify_password("wrong", &stored));
        assert!(!verify_password("s3cret", "$sha256$bogus$bogus"));
    }

    #[test]
    fn hash_salts_differently_each_call() {
        let a = hash_password("same");
        let b = hash_password("same");
        // Different salts → different stored strings, but both verify.
        assert_ne!(a, b);
        assert!(verify_password("same", &a));
        assert!(verify_password("same", &b));
    }

    #[test]
    fn verify_accepts_plaintext_fallback() {
        // Migration: a plaintext-stored credential still verifies.
        assert!(verify_password("plain", "plain"));
        assert!(!verify_password("plain", "other"));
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
