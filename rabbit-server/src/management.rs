//! Management HTTP API + Prometheus metrics endpoint.
//!
//! 对位: deps/rabbitmq_management (Erlang plugin) + rabbitmq_prometheus.
//! Exposes broker metadata (exchanges, queues, bindings) over HTTP on port 15672.

use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::middleware::{from_fn, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::Router;
use base64::Engine;
use ractor::ActorRef;
use serde::{Deserialize, Serialize};
use tower_http::cors::CorsLayer;
use tracing::info;

use crate::auth_store::{SharedPermissionStore, SharedUserStore};
use crate::broker::SharedBroker;
use crate::connection_registry::{ChannelRegistry, ConnectionRegistry};
use crate::vhost::SharedVhostStore;

/// Bind address for the management HTTP API. Default 0.0.0.0:15672.
pub const DEFAULT_MGMT_BIND: &str = "0.0.0.0:15672";

/// All shared state the management handlers need, bundled into the axum State.
/// `Broker` carries policies/parameters + queue/exchange/binding CRUD; the rest
/// are the NodeSup singletons (users, permissions, vhosts) and the ephemeral
/// connection/channel registries.
#[derive(Clone)]
pub struct MgmtCtx {
    pub broker: SharedBroker,
    pub users: SharedUserStore,
    pub permissions: SharedPermissionStore,
    pub vhosts: SharedVhostStore,
    pub connections: ConnectionRegistry,
    pub channels: ChannelRegistry,
}

/// Start the management HTTP server. Spawns a tokio task.
pub async fn serve_management(bind: &str, ctx: Arc<MgmtCtx>) {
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
    serve_management_on(listener, ctx).await;
}

/// Drive the management server on an already-bound listener. Exposed for tests
/// that bind an ephemeral port themselves.
pub async fn serve_management_on(listener: tokio::net::TcpListener, ctx: Arc<MgmtCtx>) {
    let auth_ctx = ctx.clone();
    let app = management_router()
        .with_state(ctx)
        // Basic-auth gate (whoami exempt) + permissive CORS so a future browser
        // UI can call the API. 对位: rabbitmq_management HTTP basic auth + CORS.
        .layer(from_fn(move |req, next| {
            let ctx = auth_ctx.clone();
            async move { require_basic_auth(ctx, req, next).await }
        }))
        .layer(CorsLayer::permissive());
    axum::serve(listener, app).await.unwrap_or_else(|e| {
        tracing::error!(error = ?e, "management server error");
    });
}

/// Basic-auth middleware: parse `Authorization: Basic <b64 user:pass>`, verify
/// the password, and require a `management`/`monitoring`/`administrator` tag.
/// `GET /api/whoami` is exempt (it echoes the principal back). 对位:
/// rabbitmq_management's `rabbit_auth_backend_internal` HTTP basic check.
async fn require_basic_auth(
    ctx: Arc<MgmtCtx>,
    req: Request,
    next: Next,
) -> Response {
    if req.uri().path() == "/api/whoami" {
        return next.run(req).await;
    }
    let Some(cred) = basic_credentials(&req) else {
        return unauthorized("missing or malformed Authorization");
    };
    // Scope the read guard: std::sync::RwLockReadGuard is !Send, so it must be
    // dropped before the `next.run(req).await` below. Clone the needed fields.
    let (password_hash, tags_ok) = {
        let store = ctx.users.read().unwrap();
        let Some(user) = store.get(&cred.0) else {
            return unauthorized("unknown user");
        };
        let tags_ok = user.tags.iter().any(|t| {
            matches!(t.as_str(), "management" | "monitoring" | "administrator" | "policymaker")
        });
        (user.password.clone(), tags_ok)
    };
    if !crate::auth_store::verify_password(&cred.1, &password_hash) {
        return unauthorized("bad password");
    }
    if !tags_ok {
        return unauthorized("user lacks management tag");
    }
    next.run(req).await
}

fn unauthorized(msg: &str) -> Response {
    (
        axum::http::StatusCode::UNAUTHORIZED,
        [
            (axum::http::header::WWW_AUTHENTICATE, "Basic realm=\"rabbitmq.rs\"".to_string()),
            (axum::http::header::CONTENT_TYPE, "application/json".to_string()),
        ],
        format!("{{\"error\":\"{msg}\"}}"),
    )
        .into_response()
}

/// Decode `Authorization: Basic <b64>` → `(user, pass)`. None if absent/bad.
fn basic_credentials(req: &Request) -> Option<(String, String)> {
    let h = req.headers().get(axum::http::header::AUTHORIZATION)?;
    let s = h.to_str().ok()?;
    if !s.starts_with("Basic ") {
        return None;
    }
    let b64 = &s[6..];
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(b64.as_bytes())
        .ok()?;
    let s = String::from_utf8(decoded).ok()?;
    let (u, p) = s.split_once(':')?;
    Some((u.to_string(), p.to_string()))
}

/// Build the management Router (all routes). Returned separately so tests can
/// also build it (e.g. to assert no route-overlap panic) and the server can
/// layer on `with_state`.
pub fn management_router() -> Router<Arc<MgmtCtx>> {
    Router::new()
        .route("/api/overview", get(overview))
        .route("/api/exchanges", get(list_exchanges))
        .route("/api/exchanges/:vhost/:name", put(declare_exchange_handler).delete(delete_exchange_handler))
        .route("/api/queues", get(list_queues))
        .route("/api/queues/:name/stats", get(queue_stats_handler))
        .route("/api/queues/:vhost/:name", put(declare_queue_handler).delete(delete_queue_handler).get(queue_detail_handler))
        .route("/api/queues/:vhost/:name/get", post(queue_get_handler))
        .route("/api/queues/:vhost/:name/contents", delete(queue_purge_handler))
        .route("/api/bindings", get(list_bindings).post(create_binding_handler))
        .route("/api/definitions", get(definitions).post(import_definitions_handler))
        .route("/api/cluster/status", get(cluster_status_handler))
        .route("/api/cluster/join", post(cluster_join_handler))
        // Users / permissions / vhosts / whoami (Task 27).
        .route("/api/whoami", get(whoami))
        .route("/api/users", get(list_users))
        .route("/api/users/:name", put(put_user).delete(delete_user))
        .route("/api/permissions", get(list_permissions))
        .route(
            "/api/permissions/:vhost/:user",
            put(put_permission).delete(delete_permission),
        )
        .route("/api/vhosts", get(list_vhosts))
        .route("/api/vhosts/:name", put(put_vhost).delete(delete_vhost))
        // Connections / channels (Task 28).
        .route("/api/connections", get(list_connections))
        .route("/api/connections/:name", get(get_connection).delete(close_connection))
        .route("/api/channels", get(list_channels))
        // Policies / operator policies / parameters (Task 29).
        .route("/api/policies", get(list_policies_handler))
        .route("/api/policies/:vhost/:name", put(put_policy).delete(delete_policy))
        .route("/api/operator_policies", get(list_operator_policies_handler))
        .route(
            "/api/operator_policies/:vhost/:name",
            put(put_operator_policy).delete(delete_operator_policy),
        )
        .route("/api/parameters", get(list_parameters_handler))
        .route(
            "/api/parameters/:component/:name",
            put(put_parameter).delete(delete_parameter),
        )
        // Health (Task 30).
        .route("/api/aliveness-test/:vhost", get(aliveness_test))
        .route("/api/nodes", get(list_nodes))
        .route("/api/healthchecks/node", get(node_healthcheck))
        .route("/metrics", get(metrics))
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

async fn overview(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let broker = ctx.broker.clone();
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

async fn list_exchanges(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let broker = ctx.broker.clone();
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

async fn list_queues(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let broker = ctx.broker.clone();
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

async fn list_bindings(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let broker = ctx.broker.clone();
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

async fn definitions(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let broker = ctx.broker.clone();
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

async fn cluster_status_handler(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let raft = ctx.broker.read().unwrap().raft.clone();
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
    State(ctx): State<Arc<MgmtCtx>>,
    axum::Json(req): axum::Json<ClusterJoinReq>,
) -> axum::response::Response {
    let raft = ctx.broker.read().unwrap().raft.clone();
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

async fn metrics(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let broker = ctx.broker.clone();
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
    State(ctx): State<Arc<MgmtCtx>>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> axum::response::Response {
    let actor = ctx.broker.read().unwrap().queue_actors.get(&name).cloned();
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

// =====================================================================
// Write operations — exchanges / queues / bindings / definitions
// (Task 26). These map onto the existing `Broker` mutators. URL scheme is
// RabbitMQ-faithful `/:vhost/:name` (`%2F` = "/"); the vhost is accepted but
// the broker currently operates a single global namespace (spec §7).
// =====================================================================

fn parse_exchange_type(s: &str) -> Option<rabbitmq_common::ExchangeType> {
    use rabbitmq_common::ExchangeType;
    match s {
        "direct" => Some(ExchangeType::Direct),
        "fanout" => Some(ExchangeType::Fanout),
        "topic" => Some(ExchangeType::Topic),
        "headers" => Some(ExchangeType::Headers),
        _ => None,
    }
}

#[derive(Deserialize, Default)]
struct ExchangeDeclareReq {
    #[serde(rename = "type", default = "default_exchange_type")]
    exchange_type: String,
    #[serde(default)]
    durable: bool,
    // Note: `auto_delete` is accepted by the API (serde ignores unknown fields)
    // but not stored — exchanges have no actor lifecycle in this broker.
}
fn default_exchange_type() -> String {
    "direct".to_string()
}

/// `PUT /api/exchanges/:vhost/:name` — declare an exchange. 对位:
/// `PUT /api/exchanges/:vhost/:name` in the management plugin.
async fn declare_exchange_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((_vhost, name)): Path<(String, String)>,
    req: Option<axum::Json<ExchangeDeclareReq>>,
) -> axum::response::Response {
    let body = req.map(|b| b.0).unwrap_or_default();
    let Some(et) = parse_exchange_type(&body.exchange_type) else {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            format!("unknown exchange type: {}", body.exchange_type),
        )
            .into_response();
    };
    let exchange = rabbit_core::metadata::Exchange {
        name: name.clone(),
        exchange_type: et,
        durable: body.durable,
    };
    let raft = ctx.broker.read().unwrap().raft.clone();
    if let Some(r) = &raft {
        let _ = r
            .client_write(rabbit_cluster::KhepriOp::DeclareExchange {
                name: name.clone(),
                durable: body.durable,
                exchange_type: format!("{:?}", et).to_lowercase(),
            })
            .await;
    }
    match ctx.broker.write().unwrap().declare_exchange(exchange) {
        Ok(_) => (axum::http::StatusCode::CREATED, "created").into_response(),
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("declare failed: {e}"),
        )
            .into_response(),
    }
}

/// `DELETE /api/exchanges/:vhost/:name`.
async fn delete_exchange_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((_vhost, name)): Path<(String, String)>,
) -> axum::response::Response {
    let raft = ctx.broker.read().unwrap().raft.clone();
    if let Some(r) = &raft {
        let _ = r
            .client_write(rabbit_cluster::KhepriOp::DeleteExchange { name: name.clone() })
            .await;
    }
    match ctx.broker.write().unwrap().delete_exchange(&name) {
        Ok(_) => axum::http::StatusCode::NO_CONTENT.into_response(),
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("delete failed: {e}"),
        )
            .into_response(),
    }
}

#[derive(Deserialize, Default)]
struct QueueDeclareReq {
    #[serde(default)]
    durable: bool,
    #[serde(default)]
    auto_delete: bool,
}

/// `PUT /api/queues/:vhost/:name` — declare a quorum queue (spawns the actor).
async fn declare_queue_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((_vhost, name)): Path<(String, String)>,
    req: Option<axum::Json<QueueDeclareReq>>,
) -> axum::response::Response {
    let body = req.map(|b| b.0).unwrap_or_default();
    let raft = ctx.broker.read().unwrap().raft.clone();
    match crate::broker::Broker::declare_quorum_queue(
        ctx.broker.clone(),
        &name,
        body.durable,
        body.auto_delete,
        amqp_codec::domain::FieldTable::new(),
        raft.as_ref(),
    )
    .await
    {
        Ok(_) => (axum::http::StatusCode::CREATED, "created").into_response(),
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("declare failed: {e:?}"),
        )
            .into_response(),
    }
}

/// `DELETE /api/queues/:vhost/:name`.
async fn delete_queue_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((_vhost, name)): Path<(String, String)>,
) -> axum::response::Response {
    let raft = ctx.broker.read().unwrap().raft.clone();
    if let Some(r) = &raft {
        let _ = r
            .client_write(rabbit_cluster::KhepriOp::DeleteQueue { name: name.clone() })
            .await;
    }
    match ctx.broker.write().unwrap().delete_queue(&name) {
        Ok(_) => axum::http::StatusCode::NO_CONTENT.into_response(),
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("delete failed: {e}"),
        )
            .into_response(),
    }
}

/// `GET /api/queues/:vhost/:name` — queue detail (live depth + priority counts).
async fn queue_detail_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((_vhost, name)): Path<(String, String)>,
) -> axum::response::Response {
    let actor = ctx.broker.read().unwrap().queue_actors.get(&name).cloned();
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

#[derive(Deserialize)]
struct QueueGetReq {
    #[serde(default = "default_count")]
    count: u32,
    #[serde(default)]
    ackmode: String,
}
fn default_count() -> u32 {
    1
}

#[derive(Serialize)]
struct FetchedMessage {
    payload_bytes: usize,
    redelivered: bool,
    exchange: String,
    routing_key: String,
    message_count: u32,
    payload: String, // UTF-8 lossy for readability; real bytes in payload_bytes
}

/// `POST /api/queues/:vhost/:name/get` — basic.get one or more messages.
/// 对位: `POST /api/queues/:vhost/:name/get`. Uses a tiny collector actor to
/// receive the `GetResponse` (the queue actor replies to an
/// `ActorRef<ChannelMessage>`).
async fn queue_get_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((_vhost, name)): Path<(String, String)>,
    req: Option<axum::Json<QueueGetReq>>,
) -> axum::response::Response {
    let body = req.map(|b| b.0).unwrap_or(QueueGetReq { count: 1, ackmode: String::new() });
    let actor = ctx.broker.read().unwrap().queue_actor(&name);
    let Some(qa) = actor else {
        return (axum::http::StatusCode::NOT_FOUND, format!("no such queue: {name}")).into_response();
    };
    let no_ack = body.ackmode.as_str() != "ack"; // default: auto-ack (remove on get)
    let mut out = Vec::new();
    for _ in 0..body.count.max(1) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let collector = match crate::management_get_collector::MgmtGetCollector::spawn(tx).await {
            Ok(c) => c,
            Err(_) => break,
        };
        let _ = qa.send_message(crate::queue::QueueMessage::Get {
            reply: collector.clone(),
            no_ack,
        });
        let got = match tokio::time::timeout(std::time::Duration::from_millis(500), rx).await {
            Ok(Ok(gr)) => gr.result,
            _ => None,
        };
        collector.stop(None);
        match got {
            Some(g) => {
                let payload_bytes = g.message.body.len();
                out.push(FetchedMessage {
                    payload_bytes,
                    redelivered: false, // basic.get from the queue head is a fresh delivery
                    exchange: g.exchange,
                    routing_key: g.routing_key,
                    message_count: g.message_count,
                    payload: String::from_utf8_lossy(&g.message.body).to_string(),
                });
            }
            None => break, // queue empty
        }
    }
    axum::Json(out).into_response()
}

/// `DELETE /api/queues/:vhost/:name/contents` — purge all messages.
async fn queue_purge_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((_vhost, name)): Path<(String, String)>,
) -> axum::response::Response {
    let actor = ctx.broker.read().unwrap().queue_actor(&name);
    let Some(qa) = actor else {
        return (axum::http::StatusCode::NOT_FOUND, format!("no such queue: {name}")).into_response();
    };
    let _ = qa.send_message(crate::queue::QueueMessage::Purge { reply: None });
    axum::http::StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct CreateBindingReq {
    source: String,
    destination: String,
    #[serde(default)]
    routing_key: String,
}

/// `POST /api/bindings` — bind a queue to an exchange.
async fn create_binding_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    axum::Json(req): axum::Json<CreateBindingReq>,
) -> axum::response::Response {
    let raft = ctx.broker.read().unwrap().raft.clone();
    if let Some(r) = &raft {
        let _ = r
            .client_write(rabbit_cluster::KhepriOp::Bind {
                queue: req.destination.clone(),
                exchange: req.source.clone(),
                routing_key: req.routing_key.clone(),
            })
            .await;
    }
    match ctx
        .broker
        .write()
        .unwrap()
        .bind(
            &req.destination,
            &req.source,
            &req.routing_key,
            amqp_codec::domain::FieldTable::new(),
        )
    {
        Ok(_) => (axum::http::StatusCode::CREATED, "created").into_response(),
        Err(e) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("bind failed: {e}"),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct ImportDefinitions {
    #[serde(default)]
    exchanges: Vec<ImportExchange>,
    #[serde(default)]
    queues: Vec<ImportQueue>,
    #[serde(default)]
    bindings: Vec<ImportBinding>,
}
#[derive(Deserialize)]
struct ImportExchange {
    name: String,
    #[serde(rename = "type", default = "default_exchange_type")]
    exchange_type: String,
    #[serde(default)]
    durable: bool,
}
#[derive(Deserialize)]
struct ImportQueue {
    name: String,
    #[serde(default)]
    durable: bool,
    #[serde(default)]
    auto_delete: bool,
}
#[derive(Deserialize)]
struct ImportBinding {
    source: String,
    destination: String,
    #[serde(default)]
    routing_key: String,
}

/// `POST /api/definitions` — import (replay) exchanges/queues/bindings.
async fn import_definitions_handler(
    State(ctx): State<Arc<MgmtCtx>>,
    axum::Json(defs): axum::Json<ImportDefinitions>,
) -> axum::response::Response {
    let raft = ctx.broker.read().unwrap().raft.clone();
    // Exchanges (no actor).
    for ex in &defs.exchanges {
        if let Some(et) = parse_exchange_type(&ex.exchange_type) {
            if let Some(r) = &raft {
                let _ = r
                    .client_write(rabbit_cluster::KhepriOp::DeclareExchange {
                        name: ex.name.clone(),
                        durable: ex.durable,
                        exchange_type: format!("{:?}", et).to_lowercase(),
                    })
                    .await;
            }
            let _ = ctx.broker.write().unwrap().declare_exchange(
                rabbit_core::metadata::Exchange {
                    name: ex.name.clone(),
                    exchange_type: et,
                    durable: ex.durable,
                },
            );
        }
    }
    // Queues (spawn actors).
    for q in &defs.queues {
        let _ = crate::broker::Broker::declare_quorum_queue(
            ctx.broker.clone(),
            &q.name,
            q.durable,
            q.auto_delete,
            amqp_codec::domain::FieldTable::new(),
            raft.as_ref(),
        )
        .await;
    }
    // Bindings.
    for b in &defs.bindings {
        if let Some(r) = &raft {
            let _ = r
                .client_write(rabbit_cluster::KhepriOp::Bind {
                    queue: b.destination.clone(),
                    exchange: b.source.clone(),
                    routing_key: b.routing_key.clone(),
                })
                .await;
        }
        let _ = ctx.broker.write().unwrap().bind(
            &b.destination,
            &b.source,
            &b.routing_key,
            amqp_codec::domain::FieldTable::new(),
        );
    }
    axum::Json(serde_json::json!({
        "imported": {
            "exchanges": defs.exchanges.len(),
            "queues": defs.queues.len(),
            "bindings": defs.bindings.len(),
        }
    }))
    .into_response()
}

// =====================================================================
// Users / permissions / vhosts / whoami (Task 27). CRUD against the NodeSup
// singletons; management writes are immediately visible to auth (same shared
// store). The API is unauthenticated this phase, so `whoami` reports "guest".
// =====================================================================

async fn whoami(State(_ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    // No auth on the API yet → report the default admin user. 对位:
    // `/api/whoami` returns the authenticated principal + its tags.
    axum::Json(serde_json::json!({
        "name": "guest",
        "tags": ["administrator"],
        "authentications": [{"name": "PLAIN", "success": true}],
    }))
}

async fn list_users(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let users = crate::auth_store::list_users(&ctx.users)
        .into_iter()
        .map(|(name, tags)| {
            serde_json::json!({
                "name": name,
                "tags": tags.join(","),
                "password_hash": "",
            })
        })
        .collect::<Vec<_>>();
    axum::Json(users)
}

#[derive(Deserialize)]
struct PutUserReq {
    #[serde(default)]
    password: String,
    #[serde(default)]
    tags: serde_json::Value,
}

async fn put_user(
    State(ctx): State<Arc<MgmtCtx>>,
    Path(name): Path<String>,
    axum::Json(req): axum::Json<PutUserReq>,
) -> axum::response::Response {
    let tags = match req.tags {
        serde_json::Value::String(s) => s.split(',').map(|t| t.trim().to_string()).collect(),
        serde_json::Value::Array(a) => a
            .into_iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        _ => Vec::new(),
    };
    crate::auth_store::upsert_user(&ctx.users, &name, &req.password, tags);
    axum::http::StatusCode::CREATED.into_response()
}

async fn delete_user(
    State(ctx): State<Arc<MgmtCtx>>,
    Path(name): Path<String>,
) -> axum::response::Response {
    if crate::auth_store::delete_user(&ctx.users, &name) {
        axum::http::StatusCode::NO_CONTENT.into_response()
    } else {
        axum::http::StatusCode::NOT_FOUND.into_response()
    }
}

async fn list_permissions(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let perms = crate::auth_store::list_permissions(&ctx.permissions)
        .into_iter()
        .map(|(vhost, user, p)| {
            serde_json::json!({
                "user": user,
                "vhost": vhost,
                "configure": p.configure,
                "write": p.write,
                "read": p.read,
            })
        })
        .collect::<Vec<_>>();
    axum::Json(perms)
}

#[derive(Deserialize)]
struct PutPermissionReq {
    #[serde(default)]
    configure: String,
    #[serde(default)]
    write: String,
    #[serde(default)]
    read: String,
}

async fn put_permission(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((vhost, user)): Path<(String, String)>,
    axum::Json(req): axum::Json<PutPermissionReq>,
) -> axum::response::Response {
    crate::auth_store::upsert_permission(
        &ctx.permissions,
        &vhost,
        &user,
        crate::auth_store::Permission {
            configure: req.configure,
            write: req.write,
            read: req.read,
        },
    );
    axum::http::StatusCode::CREATED.into_response()
}

async fn delete_permission(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((vhost, user)): Path<(String, String)>,
) -> axum::response::Response {
    if crate::auth_store::delete_permission(&ctx.permissions, &vhost, &user) {
        axum::http::StatusCode::NO_CONTENT.into_response()
    } else {
        axum::http::StatusCode::NOT_FOUND.into_response()
    }
}

async fn list_vhosts(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let vhosts = crate::vhost::list_vhosts(&ctx.vhosts)
        .into_iter()
        .map(|v| {
            serde_json::json!({
                "name": v.name,
                "tracing": v.tracing,
                "default_queue_type": v.default_queue_type,
            })
        })
        .collect::<Vec<_>>();
    axum::Json(vhosts)
}

async fn put_vhost(
    State(ctx): State<Arc<MgmtCtx>>,
    Path(name): Path<String>,
) -> axum::response::Response {
    crate::vhost::upsert_vhost(&ctx.vhosts, &name);
    axum::http::StatusCode::CREATED.into_response()
}

async fn delete_vhost(
    State(ctx): State<Arc<MgmtCtx>>,
    Path(name): Path<String>,
) -> axum::response::Response {
    if crate::vhost::delete_vhost(&ctx.vhosts, &name) {
        axum::http::StatusCode::NO_CONTENT.into_response()
    } else {
        axum::http::StatusCode::BAD_REQUEST.into_response()
    }
}

// =====================================================================
// Connections / channels (Task 28). Read from the live registries populated
// by the reader/channel actors.
// =====================================================================

async fn list_connections(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    axum::Json(crate::connection_registry::list_connections(&ctx.connections))
}

async fn get_connection(
    State(ctx): State<Arc<MgmtCtx>>,
    Path(name): Path<String>,
) -> axum::response::Response {
    match crate::connection_registry::get_connection_by_name(&ctx.connections, &name) {
        Some(c) => axum::Json(c).into_response(),
        None => (axum::http::StatusCode::NOT_FOUND, "no such connection").into_response(),
    }
}

/// `DELETE /api/connections/:name` — force-close via the per-connection hook.
async fn close_connection(
    State(ctx): State<Arc<MgmtCtx>>,
    Path(name): Path<String>,
) -> axum::response::Response {
    match crate::connection_registry::get_connection_by_name(&ctx.connections, &name) {
        Some(c) => {
            if let Some(close) = &c.close {
                close();
                axum::http::StatusCode::NO_CONTENT.into_response()
            } else {
                (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "no close hook").into_response()
            }
        }
        None => (axum::http::StatusCode::NOT_FOUND, "no such connection").into_response(),
    }
}

async fn list_channels(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    axum::Json(crate::connection_registry::list_channels(&ctx.channels))
}

// =====================================================================
// Policies / operator policies / parameters (Task 29). Stored on `Broker`.
// =====================================================================

fn policy_to_json(p: &crate::policy::Policy) -> serde_json::Value {
    serde_json::json!({
        "vhost": p.vhost,
        "name": p.name,
        "pattern": p.pattern,
        "apply_to": match p.apply_to {
            crate::policy::ApplyTo::Queues => "queues",
            crate::policy::ApplyTo::Exchanges => "exchanges",
            crate::policy::ApplyTo::All => "all",
        },
        "priority": p.priority,
        "definition": p.definition,
    })
}

async fn list_policies_handler(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let out: Vec<_> = crate::policy::list_policies(&ctx.broker.read().unwrap().policies)
        .into_iter()
        .filter(|p| !p.operator)
        .map(|p| policy_to_json(&p))
        .collect();
    axum::Json(out)
}

async fn list_operator_policies_handler(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let out: Vec<_> = crate::policy::list_policies(&ctx.broker.read().unwrap().policies)
        .into_iter()
        .filter(|p| p.operator)
        .map(|p| policy_to_json(&p))
        .collect();
    axum::Json(out)
}

#[derive(Deserialize)]
struct PutPolicyReq {
    #[serde(default)]
    pattern: String,
    #[serde(default = "default_apply_to")]
    apply_to: String,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    definition: std::collections::HashMap<String, serde_json::Value>,
}
fn default_apply_to() -> String {
    "queues".to_string()
}

fn parse_apply_to(s: &str) -> crate::policy::ApplyTo {
    match s {
        "exchanges" => crate::policy::ApplyTo::Exchanges,
        "all" => crate::policy::ApplyTo::All,
        _ => crate::policy::ApplyTo::Queues,
    }
}

async fn put_policy(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((vhost, name)): Path<(String, String)>,
    axum::Json(req): axum::Json<PutPolicyReq>,
) -> axum::response::Response {
    let reg = ctx.broker.read().unwrap().policies.clone();
    crate::policy::upsert_policy(
        &reg,
        crate::policy::Policy {
            vhost,
            name,
            pattern: req.pattern,
            apply_to: parse_apply_to(&req.apply_to),
            priority: req.priority,
            definition: req.definition,
            operator: false,
        },
    );
    axum::http::StatusCode::CREATED.into_response()
}

async fn delete_policy(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((vhost, name)): Path<(String, String)>,
) -> axum::response::Response {
    let reg = ctx.broker.read().unwrap().policies.clone();
    if crate::policy::clear_policy(&reg, &vhost, &name, false) {
        axum::http::StatusCode::NO_CONTENT.into_response()
    } else {
        axum::http::StatusCode::NOT_FOUND.into_response()
    }
}

async fn put_operator_policy(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((vhost, name)): Path<(String, String)>,
    axum::Json(req): axum::Json<PutPolicyReq>,
) -> axum::response::Response {
    let reg = ctx.broker.read().unwrap().policies.clone();
    crate::policy::upsert_policy(
        &reg,
        crate::policy::Policy {
            vhost,
            name,
            pattern: req.pattern,
            apply_to: parse_apply_to(&req.apply_to),
            priority: req.priority,
            definition: req.definition,
            operator: true,
        },
    );
    axum::http::StatusCode::CREATED.into_response()
}

async fn delete_operator_policy(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((vhost, name)): Path<(String, String)>,
) -> axum::response::Response {
    let reg = ctx.broker.read().unwrap().policies.clone();
    if crate::policy::clear_policy(&reg, &vhost, &name, true) {
        axum::http::StatusCode::NO_CONTENT.into_response()
    } else {
        axum::http::StatusCode::NOT_FOUND.into_response()
    }
}

async fn list_parameters_handler(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let out: Vec<_> = crate::policy::list_parameters(&ctx.broker.read().unwrap().parameters)
        .into_iter()
        .map(|p| {
            serde_json::json!({
                "component": p.component,
                "name": p.name,
                "vhost": p.vhost,
                "value": p.value,
            })
        })
        .collect();
    axum::Json(out)
}

#[derive(Deserialize)]
struct PutParameterReq {
    #[serde(default)]
    value: serde_json::Value,
}

async fn put_parameter(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((component, name)): Path<(String, String)>,
    axum::Json(req): axum::Json<PutParameterReq>,
) -> axum::response::Response {
    let store = ctx.broker.read().unwrap().parameters.clone();
    crate::policy::upsert_parameter(
        &store,
        crate::policy::Parameter {
            component,
            name,
            vhost: "/".to_string(),
            value: req.value,
        },
    );
    axum::http::StatusCode::CREATED.into_response()
}

async fn delete_parameter(
    State(ctx): State<Arc<MgmtCtx>>,
    Path((component, name)): Path<(String, String)>,
) -> axum::response::Response {
    let store = ctx.broker.read().unwrap().parameters.clone();
    if crate::policy::clear_parameter(&store, &component, &name, "/") {
        axum::http::StatusCode::NO_CONTENT.into_response()
    } else {
        axum::http::StatusCode::NOT_FOUND.into_response()
    }
}

// =====================================================================
// Health (Task 30): aliveness-test, nodes, healthchecks.
// =====================================================================

/// Monotonic counter for temp queue names (no RNG available in this context).
static ALIVE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// `GET /api/aliveness-test/:vhost` — declare a temp queue, publish one byte,
/// basic.get it back, then delete. 对位: deps/rabbitmq_management aliveness check.
async fn aliveness_test(
    State(ctx): State<Arc<MgmtCtx>>,
    Path(_vhost): Path<String>,
) -> axum::response::Response {
    let name = format!(
        "aliveness-test-{}",
        ALIVE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    // 1. Declare a transient (auto-delete) quorum queue.
    if let Err(e) = crate::broker::Broker::declare_quorum_queue(
        ctx.broker.clone(),
        &name,
        false,
        true,
        amqp_codec::domain::FieldTable::new(),
        None,
    )
    .await
    {
        return aliveness_fail(format!("declare failed: {e:?}"));
    }
    let actor = ctx.broker.read().unwrap().queue_actor(&name);
    let Some(qa) = actor else {
        return aliveness_fail("queue actor missing after declare".into());
    };
    // 2. Publish one byte.
    use amqp_codec::ContentMessage;
    let msg = ContentMessage {
        properties: amqp_codec::generated::BasicProperties::default(),
        body: bytes::Bytes::from_static(b"x"),
    };
    let _ = qa.send_message(crate::queue::QueueMessage::Publish {
        exchange: String::new(),
        routing_key: name.clone(),
        message: msg,
        confirm: None,
    });
    // 3. basic.get it back (short delay so the publish lands first).
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let collector = match crate::management_get_collector::MgmtGetCollector::spawn(tx).await {
        Ok(c) => c,
        Err(e) => return aliveness_fail(format!("collector spawn: {e:?}")),
    };
    let _ = qa.send_message(crate::queue::QueueMessage::Get {
        reply: collector.clone(),
        no_ack: true,
    });
    let got = match tokio::time::timeout(std::time::Duration::from_secs(1), rx).await {
        Ok(Ok(gr)) => gr.result,
        _ => None,
    };
    collector.stop(None);
    // 4. Cleanup regardless.
    let _ = ctx.broker.write().unwrap().delete_queue(&name);
    match got {
        Some(_) => axum::Json(serde_json::json!({"status": "ok"})).into_response(),
        None => aliveness_fail("did not receive the published message".into()),
    }
}

fn aliveness_fail(reason: String) -> axum::response::Response {
    (
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(serde_json::json!({"status": "failed", "reason": reason})),
    )
        .into_response()
}

/// `GET /api/nodes` — cluster node list (this node + raft members).
async fn list_nodes(State(ctx): State<Arc<MgmtCtx>>) -> impl IntoResponse {
    let raft = ctx.broker.read().unwrap().raft.clone();
    let mut nodes = Vec::new();
    let this_id = std::env::var("RABBITMQ_RS_NODE_ID")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1);
    match &raft {
        Some(r) => {
            let m = r.metrics().borrow().clone();
            for nid in m.membership_config.membership().voter_ids() {
                nodes.push(serde_json::json!({
                    "name": format!("rabbit@node-{nid}"),
                    "running": true,
                    "type": "disc",
                    "self": nid == this_id,
                }));
            }
        }
        None => {
            nodes.push(serde_json::json!({
                "name": format!("rabbit@node-{this_id}"),
                "running": true,
                "type": "disc",
                "self": true,
            }));
        }
    }
    axum::Json(nodes)
}

/// `GET /api/healthchecks/node`.
async fn node_healthcheck() -> impl IntoResponse {
    axum::Json(serde_json::json!({"status": "ok"}))
}


