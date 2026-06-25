//! RabbitMQ broker entrypoint.
//!
//! 对位: deps/rabbit 的 rabbit.erl (app start), rabbit_connection_sup.erl,
//! rabbit_amqp_reader.erl, rabbit_amqp_writer.erl.
//!
//! Wires the ractor supervision tree (RabbitNodeSup -> ListenerSup /
//! ConnectionSup / QueueSup) and the TCP listener. P0.2 only verifies the
// ! tokio runtime + ractor actor machinery is wired and runs; real broker
//! supervision lands in P1.

use ractor::{Actor, ActorProcessingErr, ActorRef};

/// Smoke-test actor: confirms the tokio runtime + ractor scheduler run.
///
/// Replaced by RabbitNodeSup in P1.
struct NodeSup;

impl Actor for NodeSup {
    type Msg = (); // no messages processed in P0.2
    type State = ();
    type Arguments = ();

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        _: (),
    ) -> Result<Self::State, ActorProcessingErr> {
        tracing::info!(
            port = rabbitmq_common::DEFAULT_PORT,
            amqp = %format!("{}.{}.{}", rabbitmq_common::PROTOCOL_MAJOR, rabbitmq_common::PROTOCOL_MINOR, 1),
            "rabbitmq.rs node supervisor started (P0.2 smoke test)"
        );
        // Smoke test only: stop once alive so the JoinHandle resolves.
        myself.stop(None);
        Ok(())
    }
}

#[tokio::main]
async fn main() {
    let (_, handle) = Actor::spawn(None, NodeSup, ())
        .await
        .expect("failed to start NodeSup actor");
    handle.await.expect("NodeSup exited with error");
    println!("P0.2 smoke test passed: tokio + ractor runtime OK");
}
