//! RabbitMQ-compatible configuration.
//!
//! 对位: deps/rabbit's Cuttlefish + rabbitmq.conf.
//! Reads `rabbitmq.conf` (key = value format) + env var overrides, using the
//! same key names as RabbitMQ where applicable:
//!
//! ```text
//! listeners.tcp.default = 5672
//! management.tcp.port = 15672
//! stream.listeners.tcp.default = 5552
//! stream.advertised_protocol = rabbit-stream
//! amqp1_0.enabled = true
//! default_user = guest
//! default_pass = guest
//! loopback_users.guest = false
//! log.console.level = info
//! vm_memory_high_watermark.relative = 0.4
//! disk_free_limit.absolute = 50000000
//! ```

use std::collections::HashMap;
use std::path::PathBuf;
use tracing::info;

/// The complete broker configuration.
#[derive(Debug, Clone)]
pub struct Config {
    /// AMQP 0-9-1 listener bind ("host:port" or just port).
    pub listeners_tcp_default: String,
    /// Management HTTP API port.
    pub management_tcp_port: u16,
    /// Stream listener bind.
    pub stream_listeners_tcp_default: String,
    /// Stream protocol enabled.
    pub stream_enabled: bool,
    /// AMQP 1.0 enabled.
    pub amqp10_enabled: bool,
    /// AMQP 0-9-1 enabled.
    pub amqp091_enabled: bool,
    /// Default user.
    pub default_user: String,
    /// Default password.
    pub default_pass: String,
    /// Restrict guest to localhost.
    pub loopback_users_guest: bool,
    /// Log level.
    pub log_console_level: String,
    /// Data directory.
    pub data_dir: PathBuf,
    /// Max frame size (bytes).
    pub frame_max: u32,
    /// Channel max.
    pub channel_max: u16,
    /// Heartbeat (seconds).
    pub heartbeat: u16,
    /// Writer batch size (0 = flush per frame).
    pub writer_batch_size: usize,
    /// Writer flush interval (ms).
    pub writer_flush_ms: u64,
    /// Persistence sync interval (ms).
    pub sync_interval_ms: u64,
    /// TLS listener bind (e.g. "0.0.0.0:5671"). `None` = no TLS listener.
    pub listeners_ssl_default: Option<String>,
    /// TLS server options (cert/key/optional client CA). TLS is enabled when
    /// `certfile` is non-empty. 对位: rabbitmq `ssl_options`.
    pub ssl_options: crate::tls::SslOptions,
    /// When true, refuse the plaintext AMQP listener (TLS-only).
    pub ssl_disable_nontls: bool,
    /// Raw key-value map from rabbitmq.conf (for future expansion).
    pub raw: HashMap<String, String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listeners_tcp_default: "0.0.0.0:5672".into(),
            management_tcp_port: 15672,
            stream_listeners_tcp_default: "0.0.0.0:5552".into(),
            stream_enabled: true,
            amqp10_enabled: true,
            amqp091_enabled: true,
            default_user: "guest".into(),
            default_pass: "guest".into(),
            loopback_users_guest: false,
            log_console_level: "info".into(),
            data_dir: PathBuf::from("./data"),
            frame_max: 131_072,
            channel_max: 2047,
            heartbeat: 60,
            writer_batch_size: 0,
            writer_flush_ms: 1,
            sync_interval_ms: 200,
            listeners_ssl_default: None,
            ssl_options: crate::tls::SslOptions::default(),
            ssl_disable_nontls: false,
            raw: HashMap::new(),
        }
    }
}

impl Config {
    /// Load configuration from `rabbitmq.conf` file + environment variable overrides.
    ///
    /// Search order:
    /// 1. `RABBITMQ_CONF_ENV_FILE` env var → explicit path
    /// 2. `./rabbitmq.conf` in CWD
    /// 3. `./data/rabbitmq.conf`
    /// 4. Built-in defaults
    ///
    /// Environment variable overrides (RabbitMQ naming):
    /// - `RABBITMQ_NODE_PORT` → AMQP 0-9-1 port
    /// - `RABBITMQ_NODENAME` → node name (used for data dir if set)
    /// - `RABBITMQ_MNESIA_BASE` / `RABBITMQ_DATA_DIR` → data directory
    /// - `RABBITMQ_MANAGEMENT_PORT` → management port
    pub fn load() -> Self {
        let mut config = Config::default();

        // Try to read rabbitmq.conf.
        let conf_path = std::env::var("RABBITMQ_CONF_ENV_FILE")
            .map(PathBuf::from)
            .or_else(|_| {
                let p = PathBuf::from("rabbitmq.conf");
                if p.exists() { Ok(p) } else { Err(()) }
            })
            .or_else(|_| {
                let p = PathBuf::from("./data/rabbitmq.conf");
                if p.exists() { Ok(p) } else { Err(()) }
            });

        if let Ok(path) = &conf_path {
            // Load the master key (if configured) so `encrypted,…` values in the
            // config file are decrypted during parse. 对位: rabbitmq decrypt at
            // config load.
            let master_key = crate::crypto::load_master_key();
            config.parse_conf_file(path, master_key.as_ref());
            info!(conf = ?path, "loaded rabbitmq.conf");
        } else {
            info!("no rabbitmq.conf found; using defaults + env overrides");
        }

        // Apply env var overrides (RabbitMQ naming).
        config.apply_env_overrides();

        config
    }

    /// Parse a `rabbitmq.conf` file (key = value, one per line, # comments).
    /// `master_key` decrypts `encrypted,…` values inline. 对位: rabbitmq.conf
    /// parser + value decryption.
    fn parse_conf_file(&mut self, path: &std::path::Path, master_key: Option<&[u8; 32]>) {
        let content = match std::fs::read_to_string(path) {
            Ok(c) => c,
            Err(_) => return,
        };
        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((key, value)) = line.split_once('=') {
                let key = key.trim().to_string();
                let value = value.trim();
                // Decrypt `encrypted,…` values; pass plaintext through.
                let value = match crate::crypto::maybe_decrypt(value, master_key) {
                    Some(v) => v,
                    None => {
                        tracing::warn!(
                            key = %key, "failed to decrypt config value; leaving blank"
                        );
                        String::new()
                    }
                };
                self.raw.insert(key.clone(), value.clone());
                self.apply_conf_key(&key, &value);
            }
        }
    }

    /// Apply a single rabbitmq.conf key-value pair.
    fn apply_conf_key(&mut self, key: &str, value: &str) {
        match key {
            // Listeners
            "listeners.tcp.default" => {
                self.listeners_tcp_default = format_bind(value);
            }
            "management.tcp.port" => {
                if let Ok(port) = value.parse() { self.management_tcp_port = port; }
            }
            "stream.listeners.tcp.default" => {
                self.stream_listeners_tcp_default = format_bind(value);
            }
            "stream.advertised_protocol" | "stream.enabled" => {
                if value == "false" { self.stream_enabled = false; }
            }
            "amqp1_0.enabled" => {
                self.amqp10_enabled = parse_bool(value);
            }
            // TLS listeners + ssl_options (对位 rabbitmq ssl_options).
            "listeners.ssl.default" => {
                self.listeners_ssl_default = Some(format_bind(value));
            }
            "ssl_options.certfile" => {
                self.ssl_options.certfile = PathBuf::from(value);
            }
            "ssl_options.keyfile" => {
                self.ssl_options.keyfile = PathBuf::from(value);
            }
            "ssl_options.cacertfile" => {
                self.ssl_options.cacertfile = Some(PathBuf::from(value));
            }
            "ssl_options.password" => {
                self.ssl_options.password = Some(value.into());
            }
            "ssl_options.verify" => {
                self.ssl_options.verify_peer = value == "verify_peer";
            }
            "ssl_options.fail_if_no_peer_cert" => {
                self.ssl_options.fail_if_no_peer_cert = parse_bool(value);
            }
            "ssl_options.disable_nontls" => {
                self.ssl_disable_nontls = parse_bool(value);
            }
            // Auth
            "default_user" => self.default_user = value.into(),
            "default_pass" => self.default_pass = value.into(),
            "loopback_users.guest" => self.loopback_users_guest = parse_bool(value),
            // Log
            "log.console.level" => self.log_console_level = value.into(),
            // Protocol tuning
            "frame_max" => {
                if let Ok(v) = value.parse() { self.frame_max = v; }
            }
            "channel_max" => {
                if let Ok(v) = value.parse() { self.channel_max = v; }
            }
            "heartbeat" => {
                if let Ok(v) = value.parse() { self.heartbeat = v; }
            }
            // Internal extensions (not in standard rabbitmq.conf)
            "writer.batch_size" => {
                if let Ok(v) = value.parse() { self.writer_batch_size = v; }
            }
            "writer.flush_ms" => {
                if let Ok(v) = value.parse() { self.writer_flush_ms = v; }
            }
            "persistence.sync_interval_ms" => {
                if let Ok(v) = value.parse() { self.sync_interval_ms = v; }
            }
            _ => {
                // Stored in raw map for future expansion.
            }
        }
    }

    /// Apply RabbitMQ-standard environment variable overrides.
    fn apply_env_overrides(&mut self) {
        // AMQP 0-9-1 port.
        if let Ok(port) = std::env::var("RABBITMQ_NODE_PORT") {
            self.listeners_tcp_default = format!("0.0.0.0:{port}");
        }
        // Data directory.
        if let Ok(dir) = std::env::var("RABBITMQ_MNESIA_BASE")
            .or_else(|_| std::env::var("RABBITMQ_DATA_DIR"))
        {
            self.data_dir = PathBuf::from(dir);
        }
        // Management port.
        if let Ok(port) = std::env::var("RABBITMQ_MANAGEMENT_PORT") {
            if let Ok(p) = port.parse() { self.management_tcp_port = p; }
        }
        // Keep legacy RABBITMQ_RS_* overrides for backward compat.
        if let Ok(bind) = std::env::var("RABBITMQ_RS_BIND") {
            self.listeners_tcp_default = bind;
        }
        if let Ok(dir) = std::env::var("RABBITMQ_RS_DATA") {
            self.data_dir = PathBuf::from(dir);
        }
        if let Ok(bind) = std::env::var("RABBITMQ_RS_MGMT_BIND") {
            if let Some(port) = bind.rsplit(':').next() {
                if let Ok(p) = port.parse() { self.management_tcp_port = p; }
            }
        }
        if let Ok(bind) = std::env::var("RABBITMQ_RS_STREAM_BIND") {
            self.stream_listeners_tcp_default = bind;
        }
        if let Ok(v) = std::env::var("RABBITMQ_RS_STREAM_ENABLED") {
            self.stream_enabled = parse_bool(&v);
        }
        if let Ok(v) = std::env::var("RABBITMQ_RS_AMQP10_ENABLED") {
            self.amqp10_enabled = parse_bool(&v);
        }
        if let Ok(v) = std::env::var("RABBITMQ_RS_AMQP091_ENABLED") {
            self.amqp091_enabled = parse_bool(&v);
        }
        if let Ok(v) = std::env::var("RABBITMQ_RS_WRITER_BATCH_SIZE") {
            if let Ok(n) = v.parse() { self.writer_batch_size = n; }
        }
        if let Ok(v) = std::env::var("RABBITMQ_RS_WRITER_FLUSH_MS") {
            if let Ok(n) = v.parse() { self.writer_flush_ms = n; }
        }
        if let Ok(v) = std::env::var("RABBITMQ_RS_SYNC_INTERVAL_MS") {
            if let Ok(n) = v.parse() { self.sync_interval_ms = n; }
        }
    }

    /// Generate a sample rabbitmq.conf string.
    pub fn sample_conf() -> String {
        r#"# rabbitmq.rs configuration file
# Format: key = value (one per line, # for comments)
# Same key names as RabbitMQ where applicable.

# Listeners
listeners.tcp.default = 5672
management.tcp.port = 15672
stream.listeners.tcp.default = 5552
stream.enabled = true

# Protocol versions
amqp1_0.enabled = true

# Authentication
default_user = guest
default_pass = guest
loopback_users.guest = false

# Log
log.console.level = info

# Protocol tuning
frame_max = 131072
channel_max = 2047
heartbeat = 60

# Performance (rabbitmq.rs extensions)
writer.batch_size = 0
writer.flush_ms = 1
persistence.sync_interval_ms = 200
"#.to_string()
    }
}

fn parse_bool(s: &str) -> bool {
    s == "true" || s == "1" || s == "yes" || s == "on"
}

fn format_bind(value: &str) -> String {
    // "5672" → "0.0.0.0:5672", "127.0.0.1:5672" → unchanged.
    if value.contains(':') {
        value.to_string()
    } else {
        format!("0.0.0.0:{value}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn parse_conf_file() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        writeln!(tmp.as_file(), "# comment").unwrap();
        writeln!(tmp.as_file(), "listeners.tcp.default = 9999").unwrap();
        writeln!(tmp.as_file(), "management.tcp.port = 19999").unwrap();
        writeln!(tmp.as_file(), "default_user = admin").unwrap();
        writeln!(tmp.as_file(), "amqp1_0.enabled = false").unwrap();
        writeln!(tmp.as_file(), "heartbeat = 30").unwrap();
        let mut config = Config::default();
        config.parse_conf_file(tmp.path(), None);
        assert_eq!(config.listeners_tcp_default, "0.0.0.0:9999");
        assert_eq!(config.management_tcp_port, 19999);
        assert_eq!(config.default_user, "admin");
        assert!(!config.amqp10_enabled);
        assert_eq!(config.heartbeat, 30);
    }

    #[test]
    fn defaults() {
        let c = Config::default();
        assert_eq!(c.listeners_tcp_default, "0.0.0.0:5672");
        assert_eq!(c.management_tcp_port, 15672);
        assert_eq!(c.stream_listeners_tcp_default, "0.0.0.0:5552");
        assert!(c.stream_enabled);
        assert!(c.amqp10_enabled);
        assert!(c.amqp091_enabled);
        assert_eq!(c.frame_max, 131_072);
    }

    #[test]
    fn sample_conf_contains_all_keys() {
        let s = Config::sample_conf();
        assert!(s.contains("listeners.tcp.default"));
        assert!(s.contains("management.tcp.port"));
        assert!(s.contains("stream.listeners.tcp.default"));
        assert!(s.contains("default_user"));
        assert!(s.contains("frame_max"));
    }
}
