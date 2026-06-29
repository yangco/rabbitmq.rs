//! Connection-level types: handshake state, tune negotiation, server properties.
//!
//! 对位: deps/rabbit/src/rabbit_reader.erl 的连接状态机与 Connection.Start/Tune
//! 构造逻辑 (version_negotiation, start_091_connection, validate_negotiated).

pub mod auth;
pub mod heartbeat;
pub mod reader;
pub mod writer;

use amqp_codec::domain::{FieldValue, FieldTable};

/// AMQP 0-9-1 connection handshake states.
///
/// 对位: rabbit_reader.erl 的 `connection_state` 字段
/// (pre_init → starting → securing → tuning → opening → running → closing/closed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// Awaiting the 8-byte protocol header `"AMQP\0\0\9\1"`.
    WaitingHeader,
    /// Sent Connection.Start, awaiting Connection.StartOk.
    Starting,
    /// Authenticating (StartOk received, PLAIN check pending/done).
    Securing,
    /// Sent Connection.Tune, awaiting Connection.TuneOk.
    Tuning,
    /// TuneOk accepted, awaiting Connection.Open.
    Opening,
    /// Connection.OpenOk sent; traffic flowing.
    Running,
    /// Connection.Close received/sent, flushing before socket close.
    Closing,
}

/// Minimum negotiated frame size (AMQP 0-9-1 spec FRAME-MIN-SIZE for 0-9-1).
pub const FRAME_MIN_SIZE: u32 = 4096;

/// Server-proposed Connection.Tune values.
/// 对位: rabbit_reader.erl:1563 get_env(frame_max/channel_max/heartbeat).
pub const TUNE_FRAME_MAX: u32 = 131_072; // 128 KiB
pub const TUNE_CHANNEL_MAX: u16 = 2047;
pub const TUNE_HEARTBEAT: u16 = 60; // seconds

/// Tune negotiation failure.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TuneError {
    #[error("client frame_max {0} is below the required minimum of 4096")]
    FrameMaxTooSmall(u32),
}

/// Negotiate the values adopted from the client's Connection.TuneOk.
///
/// 对位: rabbit_reader.erl:1286 `validate_negotiated_integer_value` +
/// 采纳客户端值 (lines 1311-1315). The server clamps the client's choice to its
/// own proposed maxima (the spec says each peer uses the min of the two).
/// Returns (frame_max, channel_max, heartbeat).
pub fn negotiate_tune(
    client_frame_max: u32,
    client_channel_max: u16,
    client_heartbeat: u16,
) -> Result<(u32, u16, u16), TuneError> {
    if client_frame_max < FRAME_MIN_SIZE {
        return Err(TuneError::FrameMaxTooSmall(client_frame_max));
    }
    let frame_max = client_frame_max.min(TUNE_FRAME_MAX);
    // channel_max == 0 means "unlimited"; clamp to the server's proposed maximum.
    let channel_max = if client_channel_max == 0 {
        TUNE_CHANNEL_MAX
    } else {
        client_channel_max.min(TUNE_CHANNEL_MAX)
    };
    let heartbeat = client_heartbeat; // 0 disables heartbeats
    Ok((frame_max, channel_max, heartbeat))
}

/// Build the server-properties field table advertised in Connection.Start.
///
/// 对位: rabbit_reader.erl:1205 `server_properties(rabbit_framing_amqp_0_9_1)`.
pub fn build_server_properties() -> FieldTable {
    let mut t = FieldTable::new();
    t.push("host", FieldValue::LongString(b"rabbitmq.rs".to_vec()));
    t.push("product", FieldValue::LongString(b"rabbitmq.rs".to_vec()));
    t.push("version", FieldValue::LongString(b"0.1.0".to_vec()));
    t.push("platform", FieldValue::LongString(b"rust/tokio".to_vec()));
    t.push("copyright", FieldValue::LongString(b"MPL-2.0".to_vec()));
    t.push("information", FieldValue::LongString(b"Licensed under the MPL".to_vec()));
    // capabilities sub-table. `publisher_confirms` + `basic.nack` are both
    // required for pika/Java to enable confirm.select (pika gates confirm mode
    // on both). `basic.nack` handling itself is partial (a nack lands in the
    // unimplemented-method arm); advertising it is necessary for client interop.
    // 对位 rabbit_reader:server_properties capabilities.
    let mut caps = FieldTable::new();
    caps.push("publisher_confirms", FieldValue::Bool(true));
    caps.push("basic.nack", FieldValue::Bool(true));
    caps.push("consumer_cancel_notify", FieldValue::Bool(true));
    caps.push("connection.blocked", FieldValue::Bool(true));
    t.push("capabilities", FieldValue::Table(caps));
    t
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tune_accepts_client_minimum_frame_size() {
        let (fm, cm, hb) = negotiate_tune(FRAME_MIN_SIZE, 100, 30).unwrap();
        assert_eq!(fm, FRAME_MIN_SIZE);
        assert_eq!(cm, 100);
        assert_eq!(hb, 30);
    }

    #[test]
    fn tune_clamps_to_server_maxima() {
        let (fm, cm, _hb) = negotiate_tune(u32::MAX, u16::MAX, 0).unwrap();
        assert_eq!(fm, TUNE_FRAME_MAX);
        assert_eq!(cm, TUNE_CHANNEL_MAX);
    }

    #[test]
    fn tune_zero_channel_max_means_server_max() {
        let (_fm, cm, _hb) = negotiate_tune(8192, 0, 0).unwrap();
        assert_eq!(cm, TUNE_CHANNEL_MAX);
    }

    #[test]
    fn tune_rejects_undersized_frame_max() {
        assert_eq!(
            negotiate_tune(2048, 10, 0),
            Err(TuneError::FrameMaxTooSmall(2048))
        );
    }

    #[test]
    fn tune_heartbeat_zero_is_allowed() {
        let (_fm, _cm, hb) = negotiate_tune(8192, 10, 0).unwrap();
        assert_eq!(hb, 0);
    }

    #[test]
    fn server_properties_includes_product_and_capabilities() {
        let t = build_server_properties();
        assert!(matches!(t.get("product"), Some(FieldValue::LongString(_))));
        assert!(matches!(t.get("version"), Some(FieldValue::LongString(_))));
        assert!(matches!(t.get("capabilities"), Some(FieldValue::Table(_))));
    }
}
