# Security Hardening — Design Spec

Date: 2026-07-03
Status: Draft (pending review)
Refs: `deps/rabbit` auth/TLS (`rabbit_reader.erl`, `rabbit_access_control.erl`,
`rabbit_ssl_options.erl`, `rabbit_password_hashing_sha256.erl`,
`rabbit_runtime_parameters.erl` encrypt path) — read-only Erlang reference
under `rabbitmq-server/`.

## 1. Goal

Take the broker from plaintext-everything to a production-grade security
posture matching RabbitMQ 4.2's hardening surface: TLS on every listener,
hashed passwords, SASL EXTERNAL over mTLS, enforced configure/write/read
permissions, vhost validation, authenticated + CORS-protected management API,
and config-value encryption. Closes every ❌ in gap-analysis §7.

## 2. Scope

### In scope

- **TLS/mTLS** on AMQP 0-9-1 (:5671), Stream (:5553), AMQP 1.0, and management
  (:15671) listeners, via `rustls` + `tokio-rustls`. Raw TCP listeners stay
  available but can be disabled.
- **Password hashing**: SHA-256 + random salt, self-describing storage format,
  constant-time verify. AMQP + Stream auth verify against the hash.
- **SASL EXTERNAL + X.509**: mTLS peer certificate CN/SAN → user identity,
  accepted via the `EXTERNAL` mechanism.
- **Permission enforcement**: `configure`/`write`/`read` regexes consulted on
  declare/delete/publish/consume/get/bind, plus `has_vhost_access` +
  vhost-existence check at `ConnectionOpen`.
- **Management API**: HTTP Basic auth (tag-gated) + CORS via `tower-http`.
- **Config-value encryption**: AES-256-GCM, master-key file, `encrypted,<b64>`
  values decrypted at `Config::load`; `rabbit-ctl encode` helper.
- `default_user`/`default_pass` config keys finally wired into `default_store`.

### Out of scope (deferred)

- **AMQP 1.0 SASL codec** (PLAIN over AMQP-1.0 SASL frames). AMQP 1.0 identity
  instead comes from mTLS cert CN (or a configured default user). Full AMQP 1.0
  SASL is codec work for a later phase; AMQP 1.0 itself is still 🟡 overall.
- **JWT/OAuth2** auth backends.
- **Key rotation / revocation** tooling beyond reconfig + restart.
- **Management UI** (still no UI); CORS exists so a future UI can call the API.
- **Per-listener distinct cert sets** in this phase (one `ssl_options` block is
  shared; per-listener overrides are a follow-up).

## 3. Architecture

### 3.1 Generalized connection halves (enabler)

`ConnectionReader` owns `OwnedReadHalf`; `ConnectionWriter` owns
`OwnedWriteHalf` — both concrete, blocking TLS. Generalize both to
`Box<dyn AsyncRead + Unpin + Send>` / `Box<dyn AsyncWrite + Unpin + Send>`.
The read loop and writer already operate via `AsyncReadExt`/`AsyncWriteExt`, so
they work unchanged on either raw TCP halves (`tokio::io::split` of the socket)
or TLS halves (`tokio::io::split` of `TlsStream<TcpStream>`).

`spawn_connection` becomes responsible for *producing* those boxed halves:
accept a `TcpStream`, optionally wrap in `TlsAcceptor::accept`, then
`tokio::io::split` + box. The peer certificate (if mTLS) is captured here and
threaded into `ReaderArgs.peer_identity`.

### 3.2 TLS loader + per-listener config

New `rabbit-server/src/tls.rs`:

```rust
pub struct SslOptions {
    pub certfile: PathBuf,
    pub keyfile: PathBuf,
    pub cacertfile: Option<PathBuf>,    // enables client-cert verification
    pub password: Option<String>,        // for encrypted private keys
    pub verify: VerifyMode,              // none | verify_peer
    pub fail_if_no_peer_cert: bool,
}
pub fn build_server_config(opts: &SslOptions, master_key: Option<&[u8;32])
    -> Result<Arc<rustls::ServerConfig>, TlsError>;
```

- Cert chain + key loaded via `rustls-pemfile`; encrypted keys decrypted with
  `SslOptions.password` (which itself may be a `encrypted,…` value decoded by
  the config layer first).
- mTLS: when `cacertfile` is set, `with_client_auth(WebPkiClientVerifier)` with
  `fail_if_no_peer_cert` controlling whether a missing client cert is fatal.

Config keys (RabbitMQ-style, parsed in `config.rs apply_conf_key`):

```
listeners.ssl.default = 5671
listeners.ssl.management = 15671
listeners.ssl.stream   = 5553
ssl_options.certfile = /path/cert.pem
ssl_options.keyfile  = /path/key.pem
ssl_options.cacertfile = /path/ca.pem        # optional → mTLS
ssl_options.password = encrypted,<b64>        # optional, for encrypted key
ssl_options.verify = verify_peer
ssl_options.fail_if_no_peer_cert = true
ssl_options.disable_nontls = false            # set true to refuse plaintext
```

`NodeSup::pre_start` builds one `Arc<ServerConfig>` (shared across TLS
listeners) + a `disable_nontls` flag, passed into each accept loop.

### 3.3 Password hashing

`auth_store.rs`:

```rust
// Stored format (self-describing tag, or plaintext for back-compat):
//   "$sha256$<b64 salt>$<b64 sha256(salt || password)>"
//   "plain-text"  (no $sha256$ prefix → treated as plaintext, for migration)
pub fn hash_password(plain: &str) -> String;             // 8-byte salt
pub fn verify_password(plain: &str, stored: &str) -> bool; // constant-time
```

- 8-byte cryptographically-random salt via `rand::rngs::OsRng`.
- `sha2::Sha256`.
- Constant-time compare via `subtle::ConstantTimeEq`.
- `default_store()` seeds `guest` with `hash_password("guest")`.
- `upsert_user` stores `hash_password(plain)`.
- `/api/users` returns `password_hash` (the tagged string); PUT accepts either
  `password` (plaintext, hashed on store) or `password_hash` (stored verbatim,
  for definitions import round-trip).

### 3.4 SASL EXTERNAL + X.509

`connection/auth.rs::authenticate` gains `peer_identity: Option<&str>`:

```rust
pub fn authenticate(
    mechanism: &str,
    response: &[u8],
    users: &SharedUserStore,
    peer_identity: Option<&str>,
) -> Result<String, AuthError>;
```

- `PLAIN` / `AMQPLAIN`: unchanged parse, but `verify_password(plain, &entry.password)`.
- `EXTERNAL`: requires `peer_identity`; the authenticated user is the CN string.
  The user MUST exist in the store (no auto-provisioning this phase; a later
  `ssl_options.automatic_user_creation` toggle can map arbitrary CNs). Without
  `peer_identity`, `EXTERNAL` → `UnsupportedMechanism` (preserves current
  behavior when no mTLS).
- Advertised mechanisms (`reader.rs`): `PLAIN AMQPLAIN` plus `EXTERNAL` when the
  connection has a peer identity (mTLS).

Peer identity extraction: `TlsStream::get_ref().1.peer_certificates()` → first
cert → `subject_alt_names` (DNS preferred) else `subject_common_name`. Done in
`spawn_connection` after the handshake; threaded into `ReaderArgs`.

### 3.5 Permission enforcement + vhost validation

New `rabbit-server/src/access.rs`:

```rust
pub enum Op { Configure, Write, Read }
/// Compile-cached regex match for (user, vhost, op, resource).
/// Missing grant → deny. `.*` allows; `^$` denies; regex compile failure → deny.
pub fn check(
    perms: &SharedPermissionStore,
    user: &str, vhost: &str, op: Op, resource: &str,
) -> bool;
```

Regex cache: `Mutex<HashMap<(String, Op), Regex>>` so each grant's regex
compiles once. Invalidation on permission CRUD is best-effort (recompile lazily
on cache miss after a version counter); simplest correct approach is a small
LRU or just recompile (grants are few). MVP: per-call compile with a
`Mutex<HashMap>` cache keyed by the regex string.

Semantics (simplified, documented — RabbitMQ's full model has finer gradations):

| AMQP operation | Op checked | Resource |
|---|---|---|
| exchange.declare / exchange.delete | Configure | exchange name |
| queue.declare / queue.delete / queue.purge | Configure | queue name |
| basic.publish | Write | exchange name |
| queue.bind | Write on source exchange **and** Read on destination queue | both |
| basic.consume / basic.get | Read | queue name |

Plumbing: `ChannelArgs` gains `username: Option<String>`, `vhost: String`,
`permissions: SharedPermissionStore`. The reader (which spawns channels) already
holds these. `channel.rs` calls `access::check(...)` before each operation
above; on deny it writes `channel.close` with reply code **403 ACCESS_REFUSED**
and reason text, mirroring `rabbit_access_control.check_resource_access`.

`ConnectionOpen` (`reader.rs`): reject with `connection.close` 530
`NOT_ALLOWED` if `!has_vhost_access(&user, &vhost)` or the vhost isn't in
`SharedVhostStore`. `default_user`/`default_pass` from config now seed
`default_store` (replacing the hardcoded `guest`).

### 3.6 Management API: Basic auth + CORS

- Add `tower-http` (`CorsLayer` + future-proofing).
- **Basic auth middleware** (`axum::middleware::from_fn_with_state`): parse
  `Authorization: Basic <b64 user:pass>`, `verify_password`, require the user
  carry one of `management` / `monitoring` / `administrator` tags. Missing /
  wrong → `401` with `WWW-Authenticate: Basic realm="rabbitmq.rs"`.
  `GET /api/whoami` is exempt (it echoes the authenticated Basic user back, so
  it must accept credentials and return the principal). All other routes —
  including `/metrics` — require auth. Prometheus scrapes with Basic auth
  natively, so no special-casing is needed.
- **CORS**: `CorsLayer::permissive()` by default; configurable via
  `management.cors.allow_origins = https://app.example.com` →
  `CorsLayer::new().allow_origin(...)`. `OPTIONS` preflight handled by
  `tower-http`.

The middleware sits on the router via `.layer(...)` in `management_router`.

### 3.7 Config-value encryption

- Master key: 32 raw bytes from `RABBITMQ_RS_MASTER_KEY_FILE` (or base64 of 32
  bytes). Absent → no decryption attempted (plaintext values pass through;
  `encrypted,…` values are an error).
- Value format: `encrypted,<base64( nonce[12] || ciphertext+tag )>`.
- Algorithm: **AES-256-GCM** (`aes-gcm` crate). `Config::load` scans parsed
  values; those matching the prefix are decrypted in place after the master key
  loads (so `ssl_options.password` etc. arrive as plaintext downstream).
- `rabbit-ctl encode <plaintext>`: reads the master key file, prints
  `encrypted,<b64>` for pasting into config. 对位 `rabbitmqctl encode`.

## 4. Data-flow changes (end-to-end)

```
TCP accept (node_sup)
  └─ if TLS listener: TlsAcceptor::accept → TlsStream
       └─ capture peer_identity (mTLS CN/SAN)
  └─ tokio::io::split → boxed AsyncRead/AsyncWrite
       └─ ConnectionReader { peer_identity, users, perms, vhosts }
            ├─ StartOk: authenticate(mechanism, response, users, peer_identity)
            │    └─ verify_password (hashed)
            ├─ ConnectionOpen: has_vhost_access + vhost exists  (else 530)
            └─ spawn Channel { username, vhost, perms }
                  └─ declare/publish/consume/get/bind: access::check (else 403)
```

Management path:
```
TLS (optional) → axum → [CorsLayer] → [BasicAuth middleware] → handler
                                                └─ verify_password + tag check
config load: master key → decrypt encrypted, values → Config (plaintext)
```

## 5. Files to add / modify

| File | Change |
|---|---|
| `rabbit-server/src/tls.rs` (new) | `SslOptions`, `build_server_config`, peer-identity extraction |
| `rabbit-server/src/access.rs` (new) | `Op`, `check`, regex cache |
| `rabbit-server/src/auth_store.rs` | `hash_password`/`verify_password`; `default_store` hashes guest; `upsert_user` hashes |
| `rabbit-server/src/connection/auth.rs` | `peer_identity` param; EXTERNAL; `verify_password` |
| `rabbit-server/src/connection/reader.rs` | advertise EXTERNAL when peer identity; ConnectionOpen vhost check; thread perms/vhost/username into ChannelArgs |
| `rabbit-server/src/channel.rs` | `ChannelArgs` + `ChannelState` gain identity/perms; `access::check` gates |
| `rabbit-server/src/connection/writer.rs` | generalize write_half to boxed `AsyncWrite` |
| `rabbit-server/src/node_sup.rs` | TLS wrap in `spawn_connection`; build `ServerConfig`; `disable_nontls` |
| `rabbit-server/src/management.rs` | Basic-auth middleware + CorsLayer |
| `rabbit-server/src/stream/mod.rs` | hash verify + permission gating + TLS listener |
| `rabbit-server/src/amqp10/mod.rs` | TLS-only + identity from mTLS CN / configured default |
| `rabbit-server/src/config.rs` | `SslOptions` fields + `default_user`/`default_pass` wiring + `encrypted,` decryption |
| `rabbit-ctl/src/lib.rs` + `main.rs` | `encode` subcommand |
| `rabbit-server/Cargo.toml` | `tokio-rustls`, `rustls-pemfile`, `sha2`, `rand`, `base64`, `subtle`, `aes-gcm`, `tower-http` |
| `rabbit-server/tests/tls_handshake.rs` (new) | rustls client → TLS listener → SASL PLAIN → publish/consume |
| `rabbit-server/tests/auth_permissions.rs` (new) | read-only regex → consume denied; configure regex → declare denied; vhost denied |
| `rabbit-server/tests/management_auth.rs` (new) | no Basic → 401; Basic admin → 200; CORS preflight → 200 |
| `rabbit-server/tests/config_encrypt.rs` (new) | master key + `encrypted,` round-trip; `rabbit-ctl encode` parity |

## 6. Testing

- **Unit**: `verify_password` round-trip + wrong-password + constant-time;
  `access::check` per-Op allow/deny + missing-grant + bad-regex; `tls` config
  build from a self-signed cert generated at test time via `rcgen` (dev-dep —
  avoids checked-in test secrets); config `encrypted,` AES-GCM round-trip.
- **Integration**: per §5 test files. Self-signed cert + CA generated at test
  time via `rcgen` so no checked-in secrets.
- All existing tests stay green; raw-TCP path remains the default when no TLS
  configured, so existing suites are unaffected.

## 7. MVP trade-offs (restated)

1. **AMQP 1.0** uses mTLS CN (or configured default user), not a SASL codec.
2. **Permission semantics simplified**: bind checks Write-on-source AND
   Read-on-destination; finer RabbitMQ gradations deferred.
3. **One `ssl_options` block** shared across TLS listeners this phase.
4. **Config encryption** = AES-256-GCM only; single master key.
5. **CORS** default permissive, configurable to an allow-list.
6. **EXTERNAL** requires the cert CN to already exist as a user (no
   auto-provisioning).

## 8. Dependencies (all standard, maintained)

`tokio-rustls` (+ `rustls` transitively), `rustls-pemfile`, `sha2`, `rand`,
`base64`, `subtle`, `aes-gcm`, `tower-http`. Dev-only: `rcgen` (test certs).
