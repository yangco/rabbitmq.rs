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
    pub khepri: Option<rabbit_cluster::KhepriStore>,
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
        broker.write().unwrap().khepri = args.khepri.clone();

        // Cluster mode: spawn a reconciliation loop that materializes quorum
        // queues declared on other nodes (their DeclareQueue replicates via the
        // metadata raft; this loop spawns the local actor for each). 对位:
        // rabbit_amqqueue `spawn_quorum_queue` on metadata change.
        if args.khepri.is_some() {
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
        if args.khepri.is_some() {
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

        // Build the TLS server config (shared across TLS listeners) when
        // `ssl_options.certfile` is configured. 对位: rabbit_ssl_options.
        let tls_config: Option<std::sync::Arc<rustls::ServerConfig>> =
            if !config.ssl_options.certfile.as_os_str().is_empty() {
                match crate::tls::build_server_config(&config.ssl_options) {
                    Ok(c) => {
                        info!("TLS listener enabled (certfile = {:?})", config.ssl_options.certfile);
                        Some(c)
                    }
                    Err(e) => {
                        tracing::error!(error = ?e, "TLS config build failed; continuing plaintext-only");
                        None
                    }
                }
            } else {
                None
            };

        // Process-wide singletons shared across AMQP / Stream / management so
        // that management writes (users, permissions, vhosts) are visible to
        // auth, and live connection/channel registries are populated for the
        // management API. 对位: rabbit_auth_backend_internal user table +
        // rabbit_connection_tracking.
        let users = crate::auth_store::default_store();
        let permissions = crate::auth_store::default_permissions();
        let vhosts = crate::vhost::default_vhosts();
        let connections = crate::connection_registry::new_connection_registry();
        let channels = crate::connection_registry::new_channel_registry();
        // Unify the broker's permissions + seed default_user/default_pass from
        // config so management-API permission writes + the configured default
        // user are visible to the channel's access checks. 对位:
        // rabbit_access_control + default_user/pass.
        broker.write().unwrap().permissions = permissions.clone();
        crate::auth_store::upsert_permission(
            &permissions,
            "/",
            &config.default_user,
            crate::auth_store::Permission {
                configure: ".*".to_string(),
                write: ".*".to_string(),
                read: ".*".to_string(),
            },
        );
        crate::auth_store::upsert_user(
            &users,
            &config.default_user,
            &config.default_pass,
            vec!["administrator".to_string()],
        );

        // Spawn the management HTTP API alongside the AMQP listener.
        let mgmt_bind = format!("0.0.0.0:{}", config.management_tcp_port);
        let ctx = std::sync::Arc::new(crate::management::MgmtCtx {
            broker: broker.clone(),
            users: users.clone(),
            permissions: permissions.clone(),
            vhosts: vhosts.clone(),
            connections: connections.clone(),
            channels: channels.clone(),
        });
        tokio::spawn(async move {
            crate::management::serve_management(&mgmt_bind, ctx).await;
        });

        // Stream listener (:5552) if enabled.
        if config.stream_enabled {
            let stream_bind = config.stream_listeners_tcp_default.clone();
            let stream_users = users.clone();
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
                let users_a10 = users.clone();
                let conns_a10 = connections.clone();
                let chans_a10 = channels.clone();
                tokio::spawn(async move {
                    run_accept_loop(sup_clone, amqp10_bind, amqp10_broker, amqp10_raft, users_a10, conns_a10, chans_a10, None).await;
                });
            }
        }

        // Plaintext AMQP 0-9-1 listener (skipped if TLS-only is requested).
        if !config.ssl_disable_nontls {
            let sup = myself.clone();
            let users_loop = users.clone();
            let conns_loop = connections.clone();
            let chans_loop = channels.clone();
            let broker_loop = broker.clone();
            let raft_loop = raft.clone();
            tokio::spawn(async move {
                run_accept_loop(sup, bind, broker_loop, raft_loop, users_loop, conns_loop, chans_loop, None).await;
            });
        }

        // TLS AMQP 0-9-1 listener on `listeners.ssl.default` when configured.
        if let (Some(ssl_bind), Some(tls)) = (config.listeners_ssl_default.clone(), tls_config.clone()) {
            let sup = myself.clone();
            let users_loop = users.clone();
            let conns_loop = connections.clone();
            let chans_loop = channels.clone();
            let broker_loop = broker.clone();
            let raft_loop = raft.clone();
            tokio::spawn(async move {
                run_accept_loop(sup, ssl_bind, broker_loop, raft_loop, users_loop, conns_loop, chans_loop, Some(tls)).await;
            });
        }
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
#[allow(clippy::too_many_arguments)]
async fn run_accept_loop(
    sup: ActorRef<NodeSupMessage>,
    bind: String,
    broker: crate::broker::SharedBroker,
    raft: Option<rabbit_cluster::Raft>,
    users: crate::auth_store::SharedUserStore,
    connections: crate::connection_registry::ConnectionRegistry,
    channels: crate::connection_registry::ChannelRegistry,
    tls: Option<std::sync::Arc<rustls::ServerConfig>>,
) {
    let listener = match TcpListener::bind(&bind).await {
        Ok(l) => {
            info!(%bind, tls_enabled = tls.is_some(), "rabbitmq.rs listening");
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
    serve_listener(listener, broker, users, raft, connections, channels, tls).await;
}

/// Test convenience: `serve_listener` with fresh (unshared) registries + no
/// TLS. Tests don't need the management API to see their connections, so each
/// call gets its own empty registries.
pub async fn serve_listener_default(
    listener: TcpListener,
    broker: crate::broker::SharedBroker,
    users: crate::auth_store::SharedUserStore,
    raft: Option<rabbit_cluster::Raft>,
) {
    serve_listener(
        listener,
        broker,
        users,
        raft,
        crate::connection_registry::new_connection_registry(),
        crate::connection_registry::new_channel_registry(),
        None,
    )
    .await;
}

/// Accept connections on an existing listener. Exposed so tests can bind a
/// listener on an ephemeral port and drive the real broker against it.
/// `broker` is shared across all connections (so queues declared on one
/// connection are visible to others). When `tls` is set, every accepted socket
/// is wrapped in a TLS handshake before the reader/writer spawn.
pub async fn serve_listener(
    listener: TcpListener,
    broker: crate::broker::SharedBroker,
    users: crate::auth_store::SharedUserStore,
    raft: Option<rabbit_cluster::Raft>,
    connections: crate::connection_registry::ConnectionRegistry,
    channels: crate::connection_registry::ChannelRegistry,
    tls: Option<std::sync::Arc<rustls::ServerConfig>>,
) {
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                info!(%peer, "connection accepted");
                // P0-latency: disable Nagle's algorithm for low-latency small-frame delivery.
                let _ = sock.set_nodelay(true);
                let broker = broker.clone();
                let users = users.clone();
                let raft = raft.clone();
                let connections = connections.clone();
                let channels = channels.clone();
                let tls = tls.clone();
                let peer_host = peer.ip().to_string();
                let peer_port = peer.port();
                tokio::spawn(async move {
                    if let Err(e) = spawn_connection(
                        sock, broker, users, raft, connections, channels,
                        peer_host, peer_port, tls,
                    )
                    .await
                    {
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
/// When `tls` is `Some`, wrap `sock` in a TLS handshake first (capturing the
/// peer identity for SASL EXTERNAL); otherwise use the raw TCP halves. Both
/// produce boxed `AsyncRead`/`AsyncWrite` halves the reader/writer consume.
#[allow(clippy::too_many_arguments)]
async fn spawn_connection(
    sock: tokio::net::TcpStream,
    broker: crate::broker::SharedBroker,
    users: crate::auth_store::SharedUserStore,
    raft: Option<rabbit_cluster::Raft>,
    connections: crate::connection_registry::ConnectionRegistry,
    channels: crate::connection_registry::ChannelRegistry,
    peer_host: String,
    peer_port: u16,
    tls: Option<std::sync::Arc<rustls::ServerConfig>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use crate::connection::reader::ReadHalf;
    use crate::connection::writer::WriteHalf;
    let (read_half, write_half, peer_identity): (ReadHalf, WriteHalf, Option<String>) =
        match tls {
            Some(cfg) => {
                let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
                let tls_stream = acceptor.accept(sock).await?;
                let peer_identity = crate::tls::extract_peer_identity(&tls_stream);
                let (rh, wh) = tokio::io::split(tls_stream);
                (Box::new(rh), Box::new(wh), peer_identity)
            }
            None => {
                let (rh, wh) = sock.into_split();
                (Box::new(rh), Box::new(wh), None)
            }
        };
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
            connections,
            channels_reg: channels,
            peer_host,
            peer_port,
            peer_identity,
        },
    )
    .await?;
    // Keep the connection alive until both actors terminate (on close/error).
    let _ = tokio::join!(writer_handle, reader_handle);
    Ok(())
}
