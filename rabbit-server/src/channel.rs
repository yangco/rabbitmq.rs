//! Per-channel actor.
//!
//! 对位: deps/rabbit/src/rabbit_channel.erl. One actor per AMQP channel.
//! P1 scope: Channel.Open → Channel.OpenOk, Channel.Close → Channel.CloseOk.
//! Publish/consume/routing land in P2.

use amqp_codec::frame::Frame;
use amqp_codec::generated::{AmqpMethod, ChannelOpenOkArgs};
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tracing::{debug, info};

use crate::connection::writer::WriterMessage;

/// Messages accepted by a channel actor.
pub enum ChannelMessage {
    /// A method frame addressed to this channel.
    MethodFrame(AmqpMethod),
    /// Force-stop the channel (e.g. connection closing).
    Close,
}

/// Inputs to start a channel.
pub struct ChannelArgs {
    pub channel: u16,
    pub writer: ActorRef<WriterMessage>,
}

pub struct ChannelState {
    pub channel: u16,
    pub writer: ActorRef<WriterMessage>,
}

/// Channel actor. 对位: rabbit_channel process.
pub struct Channel;

impl Actor for Channel {
    type Msg = ChannelMessage;
    type State = ChannelState;
    type Arguments = ChannelArgs;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        args: ChannelArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(ChannelState {
            channel: args.channel,
            writer: args.writer,
        })
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            ChannelMessage::MethodFrame(AmqpMethod::ChannelOpen(_)) => {
                debug!(channel = state.channel, "channel.open");
                let _ = state.writer.send_message(WriterMessage::WriteFrame(Frame::Method {
                    channel: state.channel,
                    method: AmqpMethod::ChannelOpenOk(ChannelOpenOkArgs {
                        channel_id: Vec::new(),
                    }),
                }));
            }
            ChannelMessage::MethodFrame(AmqpMethod::ChannelClose(args)) => {
                info!(
                    channel = state.channel,
                    reply_code = args.reply_code,
                    %args.reply_text,
                    "channel.close requested by client"
                );
                let _ = state.writer.send_message(WriterMessage::WriteFrame(Frame::Method {
                    channel: state.channel,
                    method: AmqpMethod::ChannelCloseOk,
                }));
                myself.stop(None);
            }
            ChannelMessage::MethodFrame(other) => {
                debug!(
                    channel = state.channel,
                    method = ?other,
                    "channel method not implemented in P1"
                );
            }
            ChannelMessage::Close => {
                myself.stop(None);
            }
        }
        Ok(())
    }
}
