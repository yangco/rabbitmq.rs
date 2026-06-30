//! Protocol configuration — enable/disable AMQP 0-9-1 and 1.0.
//!
//! 对位: RabbitMQ's `protocols` configuration in rabbitmq.conf.
//! Controls which protocols the broker accepts on the main listener.

/// Protocol configuration parsed from environment variables.
#[derive(Debug, Clone)]
pub struct ProtocolConfig {
    /// AMQP 0-9-1 enabled (default: true).
    pub amqp091_enabled: bool,
    /// AMQP 1.0 enabled (default: true).
    pub amqp10_enabled: bool,
    /// Dedicated AMQP 1.0 listener address (None = share with 0-9-1 on :5672).
    pub amqp10_bind: Option<String>,
}

impl Default for ProtocolConfig {
    fn default() -> Self {
        Self {
            amqp091_enabled: true,
            amqp10_enabled: true,
            amqp10_bind: None,
        }
    }
}

impl ProtocolConfig {
    /// Parse from environment variables.
    /// - `RABBITMQ_RS_AMQP091_ENABLED`: "true"/"false" (default: true).
    /// - `RABBITMQ_RS_AMQP10_ENABLED`: "true"/"false" (default: true).
    /// - `RABBITMQ_RS_AMQP10_BIND`: dedicated AMQP 1.0 listener (e.g. "0.0.0.0:5673").
    pub fn from_env() -> Self {
        let parse_bool = |key: &str, default: bool| {
            std::env::var(key)
                .ok()
                .map(|s| s == "true" || s == "1" || s == "yes")
                .unwrap_or(default)
        };
        Self {
            amqp091_enabled: parse_bool("RABBITMQ_RS_AMQP091_ENABLED", true),
            amqp10_enabled: parse_bool("RABBITMQ_RS_AMQP10_ENABLED", true),
            amqp10_bind: std::env::var("RABBITMQ_RS_AMQP10_BIND").ok().filter(|s| !s.is_empty()),
        }
    }
}
