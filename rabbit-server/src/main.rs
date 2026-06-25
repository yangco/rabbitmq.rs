//! rabbitmq.rs broker entrypoint.
//!
//! 对位: deps/rabbit 的 rabbit.erl app boot. Binds the TCP listener (via the
//! NodeSup actor) and runs until interrupted.

use ractor::Actor;
use tracing::info;
use tracing_subscriber::EnvFilter;

use rabbit_server::node_sup::{NodeSup, NodeSupArgs, NodeSupMessage, DEFAULT_BIND};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let bind =
        std::env::var("RABBITMQ_RS_BIND").unwrap_or_else(|_| DEFAULT_BIND.to_string());
    let data_dir = rabbit_server::storage::DataDir::from_env();
    info!(%bind, data_dir = ?data_dir.root, "starting rabbitmq.rs");

    let (sup_ref, handle) = Actor::spawn(
        None,
        NodeSup,
        NodeSupArgs { bind, data_dir },
    )
    .await
    .expect("failed to start NodeSup");

    // Run until ctrl-c or the supervisor exits.
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("ctrl-c received; shutting down");
            let _ = sup_ref.send_message(NodeSupMessage::Shutdown);
        }
        status = handle => {
            info!(?status, "node supervisor exited");
        }
    }
}
