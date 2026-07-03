# HTTP Management API — Design Spec

Date: 2026-07-03
Status: Draft (pending review)
Refs: `deps/rabbitmq_management` + `deps/rabbitmq_prometheus` (read-only Erlang
reference under `rabbitmq-server/`), RabbitMQ HTTP API docs.

## 1. Goal

Bring the HTTP management API (port 15672) from "read-only metadata + cluster
join" up to a **complete RabbitMQ-compatible surface**: write operations,
users/permissions/vhosts, live connections/channels, policies/operator
policies/parameters, and health (aliveness-test, nodes, healthchecks).

The API must be usable by `rabbitmqadmin`-style clients and by the existing
`rabbit-ctl` CLI for everything except cluster join.

## 2. Scope

### In scope

- **Write ops**: `PUT/DELETE` exchanges, queues (declare spawns the Queue
  actor), bindings; `POST /api/queues/:vhost/:name/get` (basic.get messages);
  `DELETE /api/queues/:vhost/:name/contents` (purge); `POST /api/definitions`
  (import / replay).
- **Users / permissions / vhosts / whoami**: full CRUD. `User` gains `tags`;
  new `Permission { configure, write, read }` (regex) keyed by `(vhost, user)`.
- **Connections / channels**: live registries populated by `ConnectionReader`
  (`pre_start`/`post_stop`) and `Channel` actors; `GET` list + detail,
  `DELETE /api/connections/:name` force-close.
- **Policies / operator policies / parameters**: `PolicyRegistry` on `Broker`,
  persisted via `MetaWal`; channel resolves matching policies at declare time
  and merges into effective `x-*` args (reuses `QueuePolicy::parse`).
- **Health**: `GET /api/aliveness-test/:vhost` (declare temp queue → publish →
  `CheckoutOne` → verify → delete), `GET /api/nodes`, `GET /api/healthchecks/node`.
- **Plumbing**: promote `SharedUserStore` to a NodeSup singleton (today each
  listener calls `default_store()` independently — management writes are
  invisible to auth). Add `SharedVhostStore`, `ConnectionRegistry`,
  `ChannelRegistry`. Bundle non-Broker registries into a `MgmtCtx` axum State.

### Out of scope (YAGNI — deferred, explicitly)

- **Vhost as a real namespace.** Queues/exchanges/bindings remain global
  (`Metadata` is a flat map with no vhost field). The vhost *registry* and
  *permissions* exist and are consulted by auth + the API, but a queue declared
  in vhost `A` is visible in vhost `B`. Real namespacing touches `Metadata` +
  routing + every lookup — separate phase.
- **Live policy re-application.** Policies take effect at `queue.declare` time.
  Changing a policy via the API does **not** re-configure already-running
  queues (RabbitMQ re-evaluates; we defer). Restarting the queue picks up the
  new policy.
- **Management UI / CORS / TLS / auth on the API itself.** The API remains
  unauthenticated + plaintext this phase (matches current state). Tracked as
  ❌ in the security section of the gap analysis.
- **Parameters consumed by plugins** — we store them (CRUD works) but no plugin
  reads them yet (no plugin mechanism).

## 3. Architecture

### 3.1 State ownership (Approach A — approved)

| State | Lives in | Persisted? | Why |
|---|---|---|---|
| `SharedUserStore` (users + tags) | NodeSup singleton, injected into AMQP/Stream/mgmt | **in-memory this phase** (restart → defaults from `default_store` + `POST /api/definitions` replay); Khepri replication deferred | auth hot path must NOT contend on `Broker` lock |
| `SharedPermissionStore` | same | same | as above |
| `SharedVhostStore` | same | same | as above |
| `PolicyRegistry` + `ParameterStore` | **on `Broker`** | `MetaWal` (new ops) | policies affect routing/declare, which is `Broker`'s job |
| `ConnectionRegistry` / `ChannelRegistry` | NodeSup singleton | **no** (ephemeral) | runtime-only; rebuilt on restart from connections re-establishing |

The management HTTP server receives a single `Arc<MgmtCtx>` axum State:

```rust
struct MgmtCtx {
    broker: SharedBroker,          // policies, parameters, queue/exchange/binding CRUD
    users: SharedUserStore,        // /api/users, /api/whoami
    permissions: SharedPermissionStore, // /api/permissions
    vhosts: SharedVhostStore,      // /api/vhosts
    connections: ConnectionRegistry, // /api/connections
    channels: ChannelRegistry,     // /api/channels
}
```

### 3.2 Data model changes

**`auth_store.rs`**

```rust
pub struct User {
    pub password: String,          // plaintext this phase ( hashing is ❌ in gap analysis)
    pub tags: Vec<String>,         // management, policymaker, monitoring, administrator
    pub vhosts: HashSet<String>,   // derived from permissions in RabbitMQ; kept for has_vhost_access
}

pub struct Permission {
    pub configure: String,         // regex on resource name
    pub write: String,
    pub read: String,
}

pub type SharedPermissionStore = Arc<RwLock<HashMap<(String, String), Permission>>>;
// key = (vhost, username)
```

**new `rabbit-server/src/vhost.rs`**

```rust
pub struct VhostMeta { pub name: String, pub tracing: bool, pub default_queue_type: String }
pub type SharedVhostStore = Arc<RwLock<HashMap<String, VhostMeta>>>; // seeded with "/"
```

**new `rabbit-server/src/policy.rs`**

```rust
pub struct Policy {
    pub vhost: String,
    pub name: String,
    pub pattern: String,           // regex on resource name
    pub apply_to: ApplyTo,         // Queues | Exchanges | All
    pub priority: i32,
    pub definition: HashMap<String, serde_json::Value>, // e.g. {"x-message-ttl": 60000}
    pub operator: bool,            // operator_policy vs user policy
}
```

`PolicyRegistry` (`Arc<RwLock<Vec<Policy>>>` on `Broker`) resolves the effective
policy for a given (resource-name, apply_to): among all matching non-operator
policies pick highest priority; operator policy of equal-or-higher priority
overrides. Merge `definition` keys onto the declare `arguments` (explicit args
win) before `QueuePolicy::parse`.

**`rabbit-server/src/storage.rs` (MetaWal)** — add two op variants:

```rust
pub enum MetaOp {
    DeclareExchange(Exchange),
    DeleteExchange(String),
    DeclareQueue(QueueMeta),
    DeleteQueue(String),
    Bind(Binding),
    SetPolicy(Policy),     // new
    ClearPolicy { vhost: String, name: String, operator: bool }, // new
}
```

`Unbind` is still in-memory only (existing behavior); adding it is out of scope.

**new `rabbit-server/src/connection_registry.rs`**

```rust
pub struct ConnInfo {
    pub id: u64,
    pub name: String,             // "127.0.0.1:5555 -> 127.0.0.1:5672"
    pub user: Option<String>,
    pub vhost: String,
    pub peer_host: String,
    pub peer_port: u16,
    pub channels: u32,            // incremented/decremented by Channel register/deregister
    pub started_at_ms: u64,
}
pub struct ChannelInfo {
    pub id: String,               // "<conn_id>:<number>"
    pub connection: String,       // conn name
    pub number: u16,
    pub user: Option<String>,
    pub vhost: String,
    pub state: String,            // "running"
}
pub type ConnectionRegistry = Arc<RwLock<HashMap<u64, ConnInfo>>>;
pub type ChannelRegistry = Arc<RwLock<HashMap<String, ChannelInfo>>>;
```

A global `AtomicU64` issues connection ids.

### 3.3 Lifecycle hooks

- `ConnectionReader::pre_start`: allocate id, insert into `ConnectionRegistry`.
  `post_stop`: remove. Both best-effort (registry is `Option` for unit tests).
- `Channel` actor `pre_start`: insert into `ChannelRegistry`, bump
  `ConnInfo.channels`. `post_stop`: reverse.
- `node_sup.rs`: construct the singletons once, clone into `serve_listener`,
  `serve_stream`, `serve_management`.

### 3.4 URL scheme

RabbitMQ-faithful `/:vhost/:name` paths. Default vhost `/` is URL-encoded as
`%2F`. The existing global endpoints (`GET /api/queues`, `GET /api/exchanges`,
`GET /api/bindings`, `GET /api/overview`) keep working unchanged.

## 4. Endpoint inventory

| Group | Method + path | Behavior |
|---|---|---|
| definitions | `POST /api/definitions` | replay declare_exchange/declare_queue/bind |
| exchanges | `PUT /api/exchanges/:v/:name` | declare (body: type, durable, auto_delete, arguments) |
| | `DELETE /api/exchanges/:v/:name` | delete |
| | `GET /api/exchanges/:v/:name/bindings` | bindings from/to this exchange |
| queues | `PUT /api/queues/:v/:name` | declare — spawns Queue actor (mirrors channel declare path) |
| | `DELETE /api/queues/:v/:name` | delete (stops actor, removes quorum dir) |
| | `GET /api/queues/:v/:name` | detail (live stats) |
| | `POST /api/queues/:v/:name/get` | basic.get N messages (body: count, ackmode) |
| | `DELETE /api/queues/:v/:name/contents` | purge |
| | `GET /api/queues/:v/:name/bindings` | bindings to this queue |
| bindings | `POST /api/bindings` | create (body: source, destination, routing_key, arguments) |
| | `DELETE /api/bindings/:v/e/:ex/q/:q/:props` | delete one |
| users | `GET /api/users` | list (names + tags) |
| | `PUT /api/users/:name` | create/overwrite (body: password, tags) |
| | `DELETE /api/users/:name` | delete |
| | `GET /api/whoami` | {name, tags} (no auth yet → reports "guest") |
| permissions | `GET /api/permissions` | list all |
| | `PUT /api/permissions/:v/:user` | set (body: configure, write, read) |
| | `DELETE /api/permissions/:v/:user` | delete |
| vhosts | `GET /api/vhosts` | list |
| | `PUT /api/vhosts/:name` | create |
| | `DELETE /api/vhosts/:name` | remove from registry (refuse the default `/`; no resource cleanup since vhost is not a namespace yet) |
| connections | `GET /api/connections` | live list from registry |
| | `GET /api/connections/:name` | detail |
| | `DELETE /api/connections/:name` | force-close (stop reader actor) |
| channels | `GET /api/channels` | live list |
| | `GET /api/channels/:name` | detail |
| policies | `GET /api/policies` | list |
| | `PUT /api/policies/:v/:name` | create/overwrite |
| | `DELETE /api/policies/:v/:name` | delete |
| operator_policies | `GET/PUT/DELETE /api/operator_policies/:v/:name` | same shape, `operator=true` |
| parameters | `GET/PUT/DELETE /api/parameters/:component/:name` | minimal key-value store |
| health | `GET /api/aliveness-test/:v` | roundtrip a temp queue → 200 `{status:"ok"}` or 503 |
| | `GET /api/nodes` | cluster node list (this node + raft members) |
| | `GET /api/healthchecks/node` | `{status:"ok"}` |

## 5. Aliveness-test algorithm

1. Name = `aliveness-test-<rand>`; declare a quorum queue via `Broker::declare_queue`
   + spawn the Queue actor (reuse `spawn_quorum_actor`).
2. Publish one byte via the Queue actor (`QueueMessage::Publish`).
3. `CheckoutOne` (basic.get path) → expect one message.
4. Delete the queue (`delete_queue`).
5. Return `200 {"status":"ok"}` on roundtrip success, `503` otherwise.

## 6. Testing

- **Unit** (inline `#[cfg(test)]`): `Permission` regex match (configure/write/read
  against resource names), `Policy` pattern matching + priority merge, vhost
  store CRUD, user/permission store CRUD, policy→args merge feeding
  `QueuePolicy::parse`.
- **Integration** (`rabbit-server/tests/management_api.rs`): spin broker +
  management on ephemeral ports via `serve_listener` + `serve_management`; use a
  minimal HTTP client (raw `tokio::net::TcpStream` + hand-built requests, or
  `reqwest` if already a dep — check). Cases:
  1. `PUT` exchange → appears in `GET /api/exchanges` → `DELETE` → gone.
  2. `PUT` queue → `GET /api/queues` shows depth 0 → publish via AMQP → depth 1
     → `POST .../get` returns the message → `DELETE .../contents` purges →
     `DELETE` queue.
  3. `POST /api/bindings` → appears in `GET /api/bindings`.
  4. `PUT /api/users/alice` → `GET /api/users` lists alice → `PUT
     /api/permissions/%2F/alice` → `GET /api/permissions` shows it → `DELETE`.
  5. `GET /api/aliveness-test/%2F` → 200 ok.
  6. `PUT /api/policies/%2F/half-ttl {pattern:"^hi", definition:{"x-message-ttl":1000}}`
     → `GET /api/policies` lists it; declare queue `hi` over AMQP → confirm TTL
     applied (message expires).
  7. Open one AMQP connection → `GET /api/connections` lists it → `DELETE` it →
     connection drops + disappears.
  8. `POST /api/definitions` with a JSON body → exchanges/queues/bindings created.

## 7. MVP trade-offs (restated, for reviewers)

1. **Vhost is not a namespace** — registry + permissions exist and gate auth,
   but resources are global. (Real namespacing deferred.)
2. **Policies apply at declare time only** — live re-evaluation deferred.
3. **Force-close** = stop the reader actor; the writer + socket teardown follow.
4. **API is unauthenticated + plaintext** this phase.

## 8. Files to add / modify

| File | Change |
|---|---|
| `rabbit-server/src/auth_store.rs` | `User.tags`, `Permission`, `SharedPermissionStore`, CRUD helpers |
| `rabbit-server/src/vhost.rs` (new) | `SharedVhostStore` + CRUD |
| `rabbit-server/src/policy.rs` (new) | `Policy`, `PolicyRegistry`, resolve + merge |
| `rabbit-server/src/connection_registry.rs` (new) | `ConnInfo`, `ChannelInfo`, registries |
| `rabbit-server/src/storage.rs` | `MetaOp::SetPolicy` / `ClearPolicy` + replay |
| `rabbit-server/src/broker.rs` | `policies` + `parameters` fields; policy-aware declare helpers |
| `rabbit-server/src/channel.rs` | resolve policies at declare; register/unregister channel |
| `rabbit-server/src/connection/reader.rs` | register/unregister connection |
| `rabbit-server/src/node_sup.rs` | construct singletons; thread into 3 listeners + management |
| `rabbit-server/src/management.rs` | `MgmtCtx` State + all new handlers/routes |
| `rabbit-server/src/lib.rs` | `pub mod vhost; pub mod policy; pub mod connection_registry;` |
| `rabbit-server/tests/management_api.rs` (new) | e2e |
| `docs/gap-analysis-vs-rabbitmq-4.2.md` | HTTP 管理 API → ✅ |
