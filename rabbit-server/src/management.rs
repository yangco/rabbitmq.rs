//! Management HTTP API + Prometheus metrics endpoint.
//!
//! 对位: deps/rabbitmq_management (Erlang plugin) + rabbitmq_prometheus.
//! Exposes broker metadata (exchanges, queues, bindings) over HTTP on port 15672.

use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use serde::Serialize;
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
        .route("/api/bindings", get(list_bindings))
        .route("/api/definitions", get(definitions))
        .route("/api/cluster/status", get(cluster_status_handler))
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
    let b = broker.read().unwrap();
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

async fn metrics(State(broker): State<SharedBroker>) -> impl IntoResponse {
    let b = broker.read().unwrap();
    let n_queues = b.meta.queues.len();
    let n_exchanges = b.meta.exchanges.len();
    let n_bindings: usize = b.meta.bindings.values().map(|v| v.len()).sum();
    let body = format!(
        "# HELP rabbitmq_queues_total Number of queues.\n\
         # TYPE rabbitmq_queues_total gauge\n\
         rabbitmq_queues_total {n_queues}\n\
         # HELP rabbitmq_exchanges_total Number of exchanges.\n\
         # TYPE rabbitmq_exchanges_total gauge\n\
         rabbitmq_exchanges_total {n_exchanges}\n\
         # HELP rabbitmq_bindings_total Number of bindings.\n\
         # TYPE rabbitmq_bindings_total gauge\n\
         rabbitmq_bindings_total {n_bindings}\n"
    );
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        body,
    )
}
