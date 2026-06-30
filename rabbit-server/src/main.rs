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
    let config = rabbit_server::config::Config::load();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&config.log_console_level)),
        )
        .init();

    let bind = config.listeners_tcp_default.clone();
    let data_dir = rabbit_server::storage::DataDir::new(config.data_dir.clone());
    info!(%bind, data_dir = ?data_dir.root,
          mgmt_port = config.management_tcp_port,
          stream = %config.stream_listeners_tcp_default,
          amqp091 = config.amqp091_enabled,
          amqp10 = config.amqp10_enabled,
          stream_enabled = config.stream_enabled,
          "starting rabbitmq.rs");

    // P11: cluster mode — if RABBITMQ_RS_NODE_ID is set, start Raft.
    let raft = if let Ok(id_str) = std::env::var("RABBITMQ_RS_NODE_ID") {
        let node_id: u64 = id_str.parse().unwrap_or(0);
        let cluster_bind = std::env::var("RABBITMQ_RS_CLUSTER_BIND")
            .unwrap_or_else(|_| "0.0.0.0:5673".to_string());
        info!(node_id, %cluster_bind, "cluster mode: starting Raft");
        match rabbit_cluster::create_single_node(node_id, cluster_bind.clone()).await {
            Ok((raft, _store)) => {
                // Spawn cluster RPC server.
                let raft_clone = raft.clone();
                tokio::spawn(async move {
                    rabbit_cluster::network::serve_cluster_rpc(&cluster_bind, raft_clone).await;
                });
                Some(raft)
            }
            Err(e) => {
                tracing::error!(error = %e, "failed to start Raft; continuing standalone");
                None
            }
        }
    } else {
        None
    };

    let (sup_ref, handle) = Actor::spawn(
        None,
        NodeSup,
        NodeSupArgs { bind, data_dir, raft },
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
