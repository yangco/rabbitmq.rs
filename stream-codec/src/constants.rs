//! RabbitMQ Streams protocol constants.
//!
//! 对位: deps/rabbitmq_stream_common/include/rabbit_stream.hrl.

/// Protocol header magic bytes.
pub const PROTOCOL_HEADER: &[u8] = b"RIQP";

/// Frame keys.
pub const REQUEST: u8 = 0;
pub const RESPONSE: u8 = 1;

/// Protocol versions.
pub const VERSION_1: u16 = 1;

/// Command IDs.
pub mod cmd {
    pub const DECLARE_PUBLISHER: u16 = 1;
    pub const PUBLISH: u16 = 2;
    pub const PUBLISH_CONFIRM: u16 = 3;
    pub const PUBLISH_ERROR: u16 = 4;
    pub const QUERY_PUBLISHER_SEQUENCE: u16 = 5;
    pub const DELETE_PUBLISHER: u16 = 6;
    pub const SUBSCRIBE: u16 = 7;
    pub const DELIVER: u16 = 8;
    pub const CREDIT: u16 = 9;
    pub const STORE_OFFSET: u16 = 10;
    pub const QUERY_OFFSET: u16 = 11;
    pub const UNSUBSCRIBE: u16 = 12;
    pub const CREATE_STREAM: u16 = 13;
    pub const DELETE_STREAM: u16 = 14;
    pub const METADATA: u16 = 15;
    pub const METADATA_UPDATE: u16 = 16;
    pub const PEER_PROPERTIES: u16 = 17;
    pub const SASL_HANDSHAKE: u16 = 18;
    pub const SASL_AUTHENTICATE: u16 = 19;
    pub const TUNE: u16 = 20;
    pub const OPEN: u16 = 21;
    pub const CLOSE: u16 = 22;
    pub const HEARTBEAT: u16 = 23;
    pub const ROUTE: u16 = 24;
    pub const PARTITIONS: u16 = 25;
    pub const CONSUMER_UPDATE: u16 = 26;
    pub const EXCHANGE_COMMAND_VERSIONS: u16 = 27;
    pub const STREAM_STATS: u16 = 28;
}

/// Response codes.
pub mod code {
    pub const OK: u16 = 1;
    pub const STREAM_DOES_NOT_EXIST: u16 = 2;
    pub const SUBSCRIPTION_ID_ALREADY_EXISTS: u16 = 3;
    pub const SUBSCRIPTION_ID_DOES_NOT_EXIST: u16 = 4;
    pub const STREAM_ALREADY_EXISTS: u16 = 5;
    pub const STREAM_NOT_AVAILABLE: u16 = 6;
    pub const SASL_MECHANISM_NOT_SUPPORTED: u16 = 7;
    pub const AUTHENTICATION_FAILURE: u16 = 8;
    pub const SASL_ERROR: u16 = 9;
    pub const SASL_CHALLENGE: u16 = 10;
    pub const SASL_AUTHENTICATION_FAILURE_LOOPBACK: u16 = 11;
    pub const VHOST_ACCESS_FAILURE: u16 = 12;
    pub const UNKNOWN_FRAME: u16 = 13;
    pub const FRAME_TOO_LARGE: u16 = 14;
    pub const INTERNAL_ERROR: u16 = 15;
    pub const ACCESS_REFUSED: u16 = 16;
    pub const PRECONDITION_FAILED: u16 = 17;
    pub const PUBLISHER_DOES_NOT_EXIST: u16 = 18;
    pub const NO_OFFSET: u16 = 19;
}

/// Offset specification types (for Subscribe).
pub mod offset {
    pub const FIRST: u8 = 1;
    pub const LAST: u8 = 2;
    pub const NEXT: u8 = 3;
    pub const OFFSET: u8 = 4;
}
