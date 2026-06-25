//! Connection writer actor.
//!
//! 对位: deps/rabbit/src/rabbit_amqp_writer.erl. Owns the TCP write half and
//! serializes all outbound frames through a single actor so concurrent writers
//! never interleave on the socket.

use std::io;

use amqp_codec::frame::Frame;
use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::OwnedWriteHalf;

/// Messages accepted by the connection writer.
pub enum WriterMessage {
    /// Encode and write one AMQP frame to the socket.
    WriteFrame(Frame),
    /// Shut the write half down and stop the actor.
    Close,
}

/// Connection writer actor. 对位: rabbit_amqp_writer process.
pub struct ConnectionWriter;

impl Actor for ConnectionWriter {
    type Msg = WriterMessage;
    type State = OwnedWriteHalf;
    type Arguments = OwnedWriteHalf;

    async fn pre_start(
        &self,
        _myself: ActorRef<Self::Msg>,
        write_half: OwnedWriteHalf,
    ) -> Result<Self::State, ActorProcessingErr> {
        Ok(write_half)
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            WriterMessage::WriteFrame(frame) => {
                let mut buf = Vec::with_capacity(64);
                frame.encode(&mut buf);
                state.write_all(&buf).await.map_err(map_io)?;
            }
            WriterMessage::Close => {
                let _ = state.shutdown().await;
                myself.stop(None);
            }
        }
        Ok(())
    }
}

fn map_io(e: io::Error) -> ActorProcessingErr {
    // A write failure means the connection is dead; surfacing it as a processing
    // error stops the writer and notifies the connection supervisor.
    e.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use amqp_codec::frame::Frame;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn writer_serializes_frame_to_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server_sock, _) = listener.accept().await.unwrap();
        let (_, server_write) = server_sock.into_split();

        let (writer_ref, handle) =
            Actor::spawn(None, ConnectionWriter, server_write).await.unwrap();

        writer_ref
            .send_message(WriterMessage::WriteFrame(Frame::Heartbeat))
            .unwrap();

        // The client side should read exactly one heartbeat frame.
        let mut buf = [0u8; 8];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(buf, [8, 0, 0, 0, 0, 0, 0, 0xCE]);

        writer_ref.send_message(WriterMessage::Close).unwrap();
        handle.await.unwrap();
    }
}
