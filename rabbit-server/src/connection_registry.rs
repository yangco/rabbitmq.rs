//! Process-wide registries of live connections + channels for the management
//! API (`/api/connections`, `/api/channels`).
//!
//! 对位: deps/rabbit/src/rabbit_connection_tracking.erl +
//! rabbit_channel_tracking.erl. Ephemeral (not persisted): rebuilt as
//! connections re-establish after a restart. Populated by `ConnectionReader`
//! (connection register/deregister + channel register on spawn, deregister on
//! connection close).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Allocate the next monotonic connection id.
pub fn next_conn_id() -> u64 {
    NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Clone, serde::Serialize)]
pub struct ConnInfo {
    pub id: u64,
    /// Human-readable name: `peer -> local`. Used as the lookup key for
    /// `/api/connections/:name`.
    pub name: String,
    pub user: Option<String>,
    pub vhost: String,
    pub peer_host: String,
    pub peer_port: u16,
    /// Live channel count (maintained by the reader as it spawns/closes channels).
    pub channels: u32,
    pub started_at_ms: u64,
    /// Force-close hook (`DELETE /api/connections/:name`). The reader registers
    /// a closure that stops its actor; the registry never inspects the
    /// `ReaderMessage` type, so no import cycle. Serde-skipped (not JSON data).
    #[serde(skip)]
    pub close: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ChannelInfo {
    /// `<conn_id>:<channel_number>`.
    pub id: String,
    /// Owning connection name.
    pub connection: String,
    pub number: u16,
    pub user: Option<String>,
    pub vhost: String,
    pub state: String,
}

pub type ConnectionRegistry = Arc<RwLock<HashMap<u64, ConnInfo>>>;
pub type ChannelRegistry = Arc<RwLock<HashMap<String, ChannelInfo>>>;

pub fn new_connection_registry() -> ConnectionRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}
pub fn new_channel_registry() -> ChannelRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

// ---- ConnectionRegistry free functions ----

pub fn register_connection(reg: &ConnectionRegistry, info: ConnInfo) {
    reg.write().unwrap().insert(info.id, info);
}
pub fn unregister_connection(reg: &ConnectionRegistry, id: u64) {
    reg.write().unwrap().remove(&id);
}
pub fn list_connections(reg: &ConnectionRegistry) -> Vec<ConnInfo> {
    let mut out: Vec<ConnInfo> = reg.read().unwrap().values().cloned().collect();
    out.sort_by_key(|c| c.id);
    out
}
/// Find a connection by its human-readable name.
pub fn get_connection_by_name(reg: &ConnectionRegistry, name: &str) -> Option<ConnInfo> {
    reg.read()
        .unwrap()
        .values()
        .find(|c| c.name == name)
        .cloned()
}
/// Bump the channel count for a connection (delta +1 / -1).
pub fn bump_channels(reg: &ConnectionRegistry, id: u64, delta: i32) {
    if let Some(c) = reg.write().unwrap().get_mut(&id) {
        c.channels = (c.channels as i32 + delta).max(0) as u32;
    }
}
/// Update the recorded vhost/user once the handshake completes (ConnectionOpen).
pub fn set_connection_open(reg: &ConnectionRegistry, id: u64, user: Option<String>, vhost: String) {
    if let Some(c) = reg.write().unwrap().get_mut(&id) {
        c.user = user;
        c.vhost = vhost;
    }
}

// ---- ChannelRegistry free functions ----

pub fn register_channel(reg: &ChannelRegistry, info: ChannelInfo) {
    reg.write().unwrap().insert(info.id.clone(), info);
}
pub fn unregister_channel(reg: &ChannelRegistry, id: &str) {
    reg.write().unwrap().remove(id);
}
pub fn list_channels(reg: &ChannelRegistry) -> Vec<ChannelInfo> {
    let mut out: Vec<ChannelInfo> = reg.read().unwrap().values().cloned().collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}
pub fn get_channel(reg: &ChannelRegistry, id: &str) -> Option<ChannelInfo> {
    reg.read().unwrap().get(id).cloned()
}
/// Remove every channel belonging to `conn_id` (used on connection close).
pub fn remove_channels_for_conn(reg: &ChannelRegistry, conn_id: u64) {
    let prefix = format!("{conn_id}:");
    reg.write().unwrap().retain(|id, _| !id.starts_with(&prefix));
}
