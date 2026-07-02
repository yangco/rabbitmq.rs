//! Top-level broker supervisor actor.
//!
//! 对位: deps/rabbit 的顶层监督树 (rabbit_sup) + rabbit_networking 的监听器.
//! Owns the TCP listener and spawns one ConnectionWriter + ConnectionReader
//! pair per accepted connection. P1 does not implement restart strategies —
//! a failed connection is logged and dropped. (ractor's `Actor::spawn` does
//! not auto-link children to a supervisor, so full supervision wiring lands
//! with a later refactor that introduces explicit linking.)

use std::time::Duration;

use ractor::{Actor, ActorProcessingErr, ActorRef};
use tokio::net::TcpListener;
use tracing::{error, info};

use crate::connection::reader::{ConnectionReader, ReaderArgs};
use crate::connection::writer::ConnectionWriter;

/// Default bind address.
pub const DEFAULT_BIND: &str = "0.0.0.0:5672";

/// Message to the node supervisor.
pub enum NodeSupMessage {
    /// Shut the broker down.
    Shutdown,
}

/// Startup argument: the address to bind + the on-disk data dir.
pub struct NodeSupArgs {
    pub bind: String,
    pub data_dir: crate::storage::DataDir,
    /// Optional Raft handle for cluster mode (P11). None = standalone.
    pub raft: Option<rabbit_cluster::Raft>,
    /// Process-wide per-quorum-queue raft registry. Shared with the unified
    /// node-RPC server (`main.rs`) so inbound quorum RPCs dispatch correctly.
    pub quorum_registry: crate::node_rpc::QuorumRaftRegistry,
    /// Metadata Raft store (cluster mode). Reconciliation reads applied queue
    /// metadata from it. None in standalone mode.
    pub meta_store: Option<rabbit_cluster::MemStore>,
}

/// Top-level supervisor actor.
pub struct NodeSup;

impl Actor for NodeSup {
    type Msg = NodeSupMessage;
    type State = ();
    type Arguments = NodeSupArgs;

    async fn pre_start(
        &self,
        myself: ActorRef<Self::Msg>,
        args: NodeSupArgs,
    ) -> Result<Self::State, ActorProcessingErr> {
        let bind = args.bind;
        let data_dir = args.data_dir;
        let raft = args.raft;
        // Recover durable state before accepting connections.
        let broker = crate::recovery::recover(data_dir).await.map_err(|e| {
            error!(error = ?e, "recovery failed");
            ActorProcessingErr::from(e)
        })?;
        // Store Raft handle in the broker for management API access.
        if let Some(ref raft) = raft {
            broker.write().unwrap().raft = Some(raft.clone());
        }
        // Use the process-wide quorum registry (shared with the node-RPC server
        // spawned in `main`) so per-quorum-queue actors register where inbound
        // RPCs are dispatched.
        broker.write().unwrap().quorum_registry = args.quorum_registry;
        broker.write().unwrap().meta_store = args.meta_store.clone();

        // Cluster mode: spawn a reconciliation loop that materializes quorum
        // queues declared on other nodes (their DeclareQueue replicates via the
        // metadata raft; this loop spawns the local actor for each). 对位:
        // rabbit_amqqueue `spawn_quorum_queue` on metadata change.
        if args.meta_store.is_some() {
            let broker_clone = broker.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(250));
                ticker.tick().await; // skip immediate first tick
                loop {
                    ticker.tick().await;
                    let node_id = std::env::var("RABBITMQ_RS_NODE_ID")
                        .ok()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(1);
                    let addr = std::env::var("RABBITMQ_RS_RAFT_ADDR")
                        .unwrap_or_else(|_| "127.0.0.1:0".into());
                    if crate::broker::Broker::reconcile_quorum_queues(&broker_clone, node_id, &addr)
                        .await
                        .is_err()
                    {
                        tracing::debug!("quorum reconciliation pass errored");
                    }
                }
            });
        }

        // Stream reconciliation loop: mirror of the quorum loop — spawn a local
        // stream raft for any stream declared via the metadata raft but not yet
        // in the stream registry.
        if args.meta_store.is_some() {
            let broker_clone = broker.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(250));
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    crate::broker::Broker::reconcile_streams(&broker_clone).await;
                }
            });
        }

        // Load unified config.
        let config = crate::config::Config::load();

        // Spawn the management HTTP API alongside the AMQP listener.
        let mgmt_bind = format!("0.0.0.0:{}", config.management_tcp_port);
        let mgmt_broker = broker.clone();
        tokio::spawn(async move {
            crate::management::serve_management(&mgmt_bind, mgmt_broker).await;
        });

        // Stream listener (:5552) if enabled.
        if config.stream_enabled {
            let stream_bind = config.stream_listeners_tcp_default.clone();
            let stream_users = crate::auth_store::default_store();
            let stream_registry = broker.read().unwrap().stream_registry.clone();
            let stream_broker = broker.clone();
            tokio::spawn(async move {
                crate::stream::serve_stream(&stream_bind, stream_users, stream_registry, stream_broker).await;
            });
        }

        // Dedicated AMQP 1.0 listener (if configured separately).
        if config.amqp10_enabled {
            if let Some(amqp10_bind) = config.raw.get("amqp1_0.listener") {
                let amqp10_broker = broker.clone();
                let amqp10_raft = raft.clone();
                let amqp10_bind = amqp10_bind.clone();
                let sup_clone = myself.clone();
                tokio::spawn(async move {
                    run_accept_loop(sup_clone, amqp10_bind, amqp10_broker, amqp10_raft).await;
                });
            }
        }

        let sup = myself.clone();
        tokio::spawn(async move {
            run_accept_loop(sup, bind, broker, raft).await;
        });
        Ok(())
    }

    async fn handle(
        &self,
        myself: ActorRef<Self::Msg>,
        msg: Self::Msg,
        _state: &mut Self::State,
    ) -> Result<(), ActorProcessingErr> {
        match msg {
            NodeSupMessage::Shutdown => {
                info!("node supervisor shutdown requested");
                myself.stop(None);
            }
        }
        Ok(())
    }
}

/// Bind `bind` and accept connections forever, spawning reader+writer per conn.
/// 对位: ranch acceptor loop + rabbit_connection_sup per connection.
async fn run_accept_loop(sup: ActorRef<NodeSupMessage>, bind: String, broker: crate::broker::SharedBroker, raft: Option<rabbit_cluster::Raft>) {
    let listener = match TcpListener::bind(&bind).await {
        Ok(l) => {
            info!(%bind, "rabbitmq.rs listening");
            l
        }
        Err(e) => {
            // A failed bind is fatal — stop the supervisor so `main` exits
            // instead of leaving a deaf process running.
            error!(%bind, error = ?e, "failed to bind listener");
            let _ = sup.send_message(NodeSupMessage::Shutdown);
            return;
        }
    };
    serve_listener(listener, broker, crate::auth_store::default_store(), raft).await;
}

/// Accept connections on an existing listener. Exposed so tests can bind a
/// listener on an ephemeral port and drive the real broker against it.
/// `broker` is shared across all connections (so queues declared on one
/// connection are visible to others).
pub async fn serve_listener(
    listener: TcpListener,
    broker: crate::broker::SharedBroker,
    users: crate::auth_store::SharedUserStore,
    raft: Option<rabbit_cluster::Raft>,
) {
    let mut conn_id: u64 = 0;
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                conn_id += 1;
                info!(conn_id, %peer, "connection accepted");
                // P0-latency: disable Nagle's algorithm for low-latency small-frame delivery.
                let _ = sock.set_nodelay(true);
                let (read_half, write_half) = sock.into_split();
                let broker = broker.clone();
                let users = users.clone();
                let raft = raft.clone();
                tokio::spawn(async move {
                    if let Err(e) = spawn_connection(read_half, write_half, broker, users, raft).await {
                        error!(error = ?e, "connection setup failed");
                    }
                });
            }
            Err(e) => {
                error!(error = ?e, "accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Spawn the writer + reader for one connection and await their termination.
async fn spawn_connection(
    read_half: tokio::net::tcp::OwnedReadHalf,
    write_half: tokio::net::tcp::OwnedWriteHalf,
    broker: crate::broker::SharedBroker,
    users: crate::auth_store::SharedUserStore,
    raft: Option<rabbit_cluster::Raft>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let writer_config = crate::connection::writer::WriterConfig::from_env();
    let (writer_ref, writer_handle) = Actor::spawn(
        None,
        ConnectionWriter,
        crate::connection::writer::WriterArgs {
            write_half,
            config: writer_config,
        },
    )
    .await?;
    let (_reader_ref, reader_handle) = Actor::spawn(
        None,
        ConnectionReader,
        ReaderArgs {
            read_half,
            writer: writer_ref,
            broker,
            users,
            raft,
        },
    )
    .await?;

    // Keep the connection alive until both actors terminate (on close/error).
    let _ = tokio::join!(writer_handle, reader_handle);
    Ok(())
}
