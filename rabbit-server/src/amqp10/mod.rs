//! AMQP 1.0 connection handler.
//!
//! 对位: deps/rabbit/src/rabbit_amqp_reader.erl + rabbit_amqp_session.erl.
//! Handles AMQP 1.0 protocol after header detection: Open → Begin → Attach →
//! Transfer (publish) / Flow+Transfer (consume) → Disposition (ack).
//!
//! P-AMQP1.0 MVP: a synchronous request-response handler that reads frames from
//! the read half and processes performatives, bridging to the existing Broker.

use std::sync::Arc;

use amqp10_codec::frame::{decode_header, encode_frame, extract_body, TYPE_AMQP};
use amqp10_codec::performative::{self, Attach, Begin, Close, Disposition, Flow, Open, Performative, Role, Transfer, desc};
use amqp10_codec::types::{decode, encode, Value};
use ractor::ActorRef;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedWriteHalf;
use tracing::{debug, error, info, warn};

use crate::broker::SharedBroker;
use crate::auth_store::SharedUserStore;
use crate::connection::writer::WriterMessage;
use crate::queue::QueueMessage;

/// Entry point from the 0-9-1 reader when it detects AMQP 1.0 header.
///
/// This spawns a dedicated AMQP 1.0 handler actor that owns the connection
/// and bridges to the existing Broker. 对位 rabbit_amqp_reader init/advertise.
pub async fn handle_amqp10_connection(
    _writer: ActorRef<WriterMessage>,
    _broker: SharedBroker,
    _users: SharedUserStore,
) -> Result<(), ractor::ActorProcessingErr> {
    // The actual AMQP 1.0 handler is spawned as a separate task by the reader.
    // For now, this is a placeholder that logs detection.
    info!("AMQP 1.0 connection handler activated (placeholder)");
    Ok(())
}
