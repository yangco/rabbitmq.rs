//! Management HTTP API + Prometheus metrics endpoint.
//!
//! 对位: deps/rabbitmq_management (Erlang plugin) + rabbitmq_prometheus.
//! Exposes broker metadata (exchanges, queues, bindings) over HTTP on port 15672.

use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::Router;
use ractor::ActorRef;
use serde::{Deserialize, Serialize};
use tracing::info;

use crate::broker::SharedBroker;

/// Bind address for the management HTTP API. Default 0.0.0.0:15672.
pub const DEFAULT_MGMT_BIND: &str = "0.0.0.0:15672";

/// Start the management HTTP server. Spawns a tokio task.
pub async fn serve_management(bind: &str, broker: SharedBroker) {
    let app = Router::new()
        .route("/api/overview", get(overview))
        .route("/api/exchanges", get(list_exchanges))
        .route("/api/queues", get(list_queues))
        .route("/api/queues/:name/stats", get(queue_stats_handler))
        .route("/api/bindings", get(list_bindings))
        .route("/api/definitions", get(definitions))
        .route("/api/cluster/status", get(cluster_status_handler))
        .route("/api/cluster/join", post(cluster_join_handler))
        .route("/metrics", get(metrics))
        .with_state(broker);

    let listener = match tokio::net::TcpListener::bind(bind).await {
        Ok(l) => {
            info!(%bind, "management API listening");
            l
        }
        Err(e) => {
            tracing::error!(%bind, error = ?e, "failed to bind management listener");
            return;
        }
    };
    axum::serve(listener, app).await.unwrap_or_else(|e| {
        tracing::error!(error = ?e, "management server error");
    });
}

// ---- DTOs ----

#[derive(Serialize)]
struct Overview {
    product: &'static str,
    version: &'static str,
    rabbitmq_version: &'static str,
    object_totals: ObjectTotals,
}

#[derive(Serialize)]
struct ObjectTotals {
    queues: usize,
    exchanges: usize,
    bindings: usize,
}

#[derive(Serialize)]
struct ExchangeDto {
    name: String,
    #[serde(rename = "type")]
    exchange_type: String,
    durable: bool,
}

#[derive(Serialize)]
struct QueueDto {
    name: String,
    durable: bool,
    exclusive: bool,
    auto_delete: bool,
    /// Placeholder — live counts require querying the queue actor (deferred).
    messages: u32,
    messages_ready: u32,
    consumers: u32,
}

#[derive(Serialize)]
struct BindingDto {
    source: String,
    destination: String,
    routing_key: String,
}

// ---- Handlers ----

async fn overview(State(broker): State<SharedBroker>) -> impl IntoResponse {
    let b = broker.read().unwrap();
    let totals = ObjectTotals {
        queues: b.meta.queues.len(),
        exchanges: b.meta.exchanges.len(),
        bindings: b.meta.bindings.values().map(|v| v.len()).sum(),
    };
    axum::Json(Overview {
        product: "rabbitmq.rs",
        version: "0.1.0",
        rabbitmq_version: "0.1.0",
        object_totals: totals,
    })
}

async fn list_exchanges(State(broker): State<SharedBroker>) -> impl IntoResponse {
    let b = broker.read().unwrap();
    let exchanges: Vec<ExchangeDto> = b
        .meta
        .exchanges
        .values()
        .map(|e| ExchangeDto {
            name: e.name.clone(),
            exchange_type: e.exchange_type.as_str().to_string(),
            durable: e.durable,
        })
        .collect();
    axum::Json(exchanges)
}

async fn list_queues(State(broker): State<SharedBroker>) -> impl IntoResponse {
    // Collect metadata + actor refs under the read lock, then drop it before
    // querying each actor (the std::sync guard can't cross an await).
    let entries: Vec<(QueueDto, Option<ActorRef<crate::queue::QueueMessage>>)> = {
        let b = broker.read().unwrap();
        b.meta
            .queues
            .values()
            .map(|q| {
                let actor = b.queue_actors.get(&q.name).cloned();
                (
                    QueueDto {
                        name: q.name.clone(),
                        durable: q.durable,
                        exclusive: q.exclusive,
                        auto_delete: q.auto_delete,
                        messages: 0,
                        messages_ready: 0,
                        consumers: 0,
                    },
                    actor,
                )
            })
            .collect()
    };
    // Query each queue actor for live stats (sequential, best-effort 200ms each).
    let mut queues = Vec::with_capacity(entries.len());
    for (mut dto, actor) in entries {
        if let Some(actor) = actor {
            let (tx, rx) = tokio::sync::oneshot::channel();
            if actor
                .send_message(crate::queue::QueueMessage::StatsQuery { reply: tx })
                .is_ok()
            {
                if let Ok(Ok(stats)) = tokio::time::timeout(
                    std::time::Duration::from_millis(200),
                    rx,
                )
                .await
                {
                    dto.messages = stats.len as u32;
                    dto.messages_ready = stats.len as u32;
                }
            }
        }
        queues.push(dto);
    }
    axum::Json(queues)
}

async fn list_bindings(State(broker): State<SharedBroker>) -> impl IntoResponse {
    let b = broker.read().unwrap();
    let bindings: Vec<BindingDto> = b
        .meta
        .bindings
        .iter()
        .flat_map(|(exchange, binds)| {
            binds.iter().map(move |bd| BindingDto {
                source: exchange.clone(),
                destination: bd.queue.clone(),
                routing_key: bd.routing_key.clone(),
            })
        })
        .collect();
    axum::Json(bindings)
}

#[derive(Serialize)]
struct Definitions {
    exchanges: Vec<ExchangeDto>,
    queues: Vec<QueueDto>,
    bindings: Vec<BindingDto>,
}

async fn definitions(State(broker): State<SharedBroker>) -> impl IntoResponse {
    let b = broker.read().unwrap();
    let exchanges: Vec<ExchangeDto> = b
        .meta
        .exchanges
        .values()
        .map(|e| ExchangeDto {
            name: e.name.clone(),
            exchange_type: e.exchange_type.as_str().to_string(),
            durable: e.durable,
        })
        .collect();
    let queues: Vec<QueueDto> = b
        .meta
        .queues
        .values()
        .map(|q| QueueDto {
            name: q.name.clone(),
            durable: q.durable,
            exclusive: q.exclusive,
            auto_delete: q.auto_delete,
            messages: 0,
            messages_ready: 0,
            consumers: 0,
        })
        .collect();
    let bindings: Vec<BindingDto> = b
        .meta
        .bindings
        .iter()
        .flat_map(|(exchange, binds)| {
            binds.iter().map(move |bd| BindingDto {
                source: exchange.clone(),
                destination: bd.queue.clone(),
                routing_key: bd.routing_key.clone(),
            })
        })
        .collect();
    axum::Json(Definitions {
        exchanges,
        queues,
        bindings,
    })
}

#[derive(Serialize)]
struct ClusterStatusDto {
    raft_enabled: bool,
    node_id: Option<u64>,
    role: String,
    leader_id: Option<u64>,
    voters: Vec<u64>,
}

async fn cluster_status_handler(State(broker): State<SharedBroker>) -> impl IntoResponse {
    let raft = broker.read().unwrap().raft.clone();
    let dto = match &raft {
        Some(r) => {
            let m = r.metrics().borrow().clone();
            ClusterStatusDto {
                raft_enabled: true,
                node_id: Some(m.id),
                role: format!("{:?}", m.state),
                leader_id: m.current_leader,
                voters: m.membership_config.membership().voter_ids().collect(),
            }
        }
        None => ClusterStatusDto {
            raft_enabled: false,
            node_id: None,
            role: "standalone".to_string(),
            leader_id: None,
            voters: vec![],
        },
    };
    axum::Json(dto)
}

/// Body for `POST /api/cluster/join`: a node asking to be added.
/// 对位: deps/rabbit/src/rabbit_cluster_membership.erl join/1.
#[derive(Deserialize)]
struct ClusterJoinReq {
    node_id: u64,
    /// The joining node's cluster `host:port` (its `RABBITMQ_RS_CLUSTER_BIND`).
    addr: String,
}

/// `POST /api/cluster/join` — leader-side: add `node_id` as a learner, then
/// promote it to a voter. Idempotent-ish: re-adding an existing voter is a
/// no-op membership change. Both steps are blocking, so the call returns only
/// once the new node has joined the metadata Raft group.
async fn cluster_join_handler(
    State(broker): State<SharedBroker>,
    axum::Json(req): axum::Json<ClusterJoinReq>,
) -> axum::response::Response {
    let raft = broker.read().unwrap().raft.clone();
    let Some(raft) = raft else {
        return (
            axum::http::StatusCode::CONFLICT,
            "cluster mode is disabled on this node (start with RABBITMQ_RS_NODE_ID)",
        )
            .into_response();
    };

    // Add the joining node as a learner (blocking: waits until it is added).
    if let Err(e) = raft
        .add_learner(req.node_id, rabbit_cluster::Node { addr: req.addr.clone() }, true)
        .await
    {
        return (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("add_learner failed: {e:?}"),
        )
            .into_response();
    }

    // Promote to voter: new voter set = existing voters ∪ {new node}.
    let mut voters: Vec<u64> = raft
        .metrics()
        .borrow()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    if !voters.contains(&req.node_id) {
        voters.push(req.node_id);
    }
    if let Err(e) = raft.change_membership(voters, true).await {
        return (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("change_membership failed: {e:?}"),
        )
            .into_response();
    }

    (
        axum::http::StatusCode::OK,
        format!("node {} ({}) added to the cluster", req.node_id, req.addr),
    )
        .into_response()
}

async fn metrics(State(broker): State<SharedBroker>) -> impl IntoResponse {
    // Collect under the read lock, then drop before any await.
    let (n_queues, n_exchanges, n_bindings, queue_actors): (
        usize, usize, usize, Vec<(String, ActorRef<crate::queue::QueueMessage>)>
    ) = {
        let b = broker.read().unwrap();
        let q_actors = b
            .meta
            .queues
            .values()
            .filter_map(|q| b.queue_actors.get(&q.name).map(|a| (q.name.clone(), a.clone())))
            .collect();
        (b.meta.queues.len(), b.meta.exchanges.len(),
         b.meta.bindings.values().map(|v| v.len()).sum(), q_actors)
    };
    let mut body = format!(
        "# HELP rabbitmq_queues_total Number of queues.\n\
         # TYPE rabbitmq_queues_total gauge\n\
         rabbitmq_queues_total {n_queues}\n\
         # HELP rabbitmq_exchanges_total Number of exchanges.\n\
         # TYPE rabbitmq_exchanges_total gauge\n\
         rabbitmq_exchanges_total {n_exchanges}\n\
         # HELP rabbitmq_bindings_total Number of bindings.\n\
         # TYPE rabbitmq_bindings_total gauge\n\
         rabbitmq_bindings_total {n_bindings}\n\
         # HELP rabbitmq_queue_messages Total messages in each queue.\n\
         # TYPE rabbitmq_queue_messages gauge\n"
    );
    // Per-queue depth (best-effort; 200ms timeout each).
    for (name, actor) in &queue_actors {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if actor
            .send_message(crate::queue::QueueMessage::StatsQuery { reply: tx })
            .is_ok()
        {
            if let Ok(Ok(stats)) = tokio::time::timeout(
                std::time::Duration::from_millis(200),
                rx,
            )
            .await
            {
                body.push_str(&format!(
                    "rabbitmq_queue_messages{{queue=\"{name}\"}} {}\n",
                    stats.len
                ));
            }
        }
    }
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        body,
    )
}

/// `GET /api/queues/:name/stats` — backing depth + per-priority counts.
///
/// 对位: deps/rabbitmq_management `/queues/<name>` exposes `priority_lengths`
/// for quorum queues. Classic queues return an empty list. The depth comes
/// from a one-shot stats query to the queue actor.
async fn queue_stats_handler(
    State(broker): State<SharedBroker>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> axum::response::Response {
    let actor = broker.read().unwrap().queue_actors.get(&name).cloned();
    let Some(actor) = actor else {
        return (axum::http::StatusCode::NOT_FOUND, format!("no such queue: {name}")).into_response();
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<crate::queue::QueueStats>();
    if actor
        .send_message(crate::queue::QueueMessage::StatsQuery { reply: tx })
        .is_err()
    {
        return (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "queue actor unavailable").into_response();
    }
    match tokio::time::timeout(std::time::Duration::from_millis(500), rx).await {
        Ok(Ok(stats)) => (axum::http::StatusCode::OK, axum::Json(stats)).into_response(),
        _ => (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "stats query timed out").into_response(),
    }
}
