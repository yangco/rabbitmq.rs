# rabbitmq.rs 与 RabbitMQ 4.2 功能差距分析

日期：2026-07-02。基准：RabbitMQ 4.2（最新主线）。目的：系统梳理 rabbitmq.rs 相对 RabbitMQ 4.2 的功能缺口，作为后续路线图的输入。

状态图例：✅ 已实现并验证 ｜ 🟡 部分（有骨架但不全）｜ ❌ 缺失。

**当前定位（一句话）：** rabbitmq.rs 的 **AMQP 0-9-1 + Quorum Queue** 核心（单/多节点 raft、严格优先级、DLX/TTL、故障转移、重启恢复、basic.get）与 4.2 对齐度最高；其余——尤其 Stream 队列、MQTT、TLS 安全、AMQP 1.0 实质、管理 UI——差距很大。

---

## 1. 协议支持

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| AMQP 0-9-1 | ✅ | 完整 codec（codegen 自 RabbitMQ JSON spec）+ 握手状态机 + 全方法派发。`amqp-codec/`、`rabbit-server/src/connection/reader.rs`、`rabbit-server/src/channel.rs` |
| AMQP 1.0 | ✅ | codec 完整 + message-section 全解析（Header/Properties/ApplicationProperties/Data/AmqpValue/AmqpSequence/Footer）+ `Message↔ContentMessage` 双向映射（properties 经 BasicProperties 与 0-9-1 互通）；credit-based flow（`LinkOutbound` 共享状态，bridge 按 remote_credit 门控 + 连接级 `next_outgoing_id` 派发 delivery_id + 修复 Disposition 死代码）；filter expressions（SQL-92 selector：=/<>/</>/<=/>=/AND/OR/NOT/LIKE/BETWEEN/IN/IS NULL/算术 + NULL 三态，`extract_filter` 从 Source map 解析 selector `0x468D` + no-local `0x468E`）；per-frame session window（Open 协商 max-frame-size + 出站分片 `more=true` + 入站重组 + 会话计数器 Begin/Flow）。`tests/amqp10_advanced.rs`（跨协议：AMQP 1.0 publish 带 sections → 管理 API basic.get 验证 body 存活）。**延后**：no-local 强制（需 publisher-connection 戳，已解析存储）、事务 |
| AMQP 1.0 over WebSocket | ❌ | 全仓库无 websocket/tungstenite 依赖 |
| MQTT（3.1.1 / v5） | ❌ | 无 codec、无监听（仅文档提及） |
| STOMP | ❌ | 无 codec、无监听 |
| Streams 协议 | ✅ | `stream-codec/`（28 命令）+ `:5552` 监听（`stream/mod.rs`），跨连接共享（`StreamRegistry`）、持久、复制的追加日志 |

## 2. 队列类型

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| Classic（含镜像 CMQ） | ✅ 已移除 | 符合 4.0+ 方向。`x-queue-type=classic` 降级（warn），`exclusive` 声明拒绝（406）。`rabbit-queue-classic` crate 已删 |
| Quorum Queue | ✅ | raft 复制（openraft）、磁盘持久（`QuorumStore::open` → `<data>/quorum/<name>/store.json`）、严格优先级（bitmap O(1) 取最高）、按优先级统计（`priority_lengths`）、优先级保序重投递（requeue 到原优先级尾）、跨优先级过期扫描、delivery_limit、basic.get（`CheckoutOne`）。`rabbit-quorum-queue/` + `rabbit-server/src/quorum/` |
| Stream 队列类型 | ✅ | 追加日志 raft SM + 跨连接共享（e2e 测试过）+ 磁盘持久 + metadata raft 声明复制 + coordinator 和解 + 单节点重启恢复 + 单活消费者 + 死信流 + SQL/Bloom 属性过滤（FilterExpr 解析 `key='value' AND ...` + BloomFilter 批次跳过）+ body-contains 回退 + stream-codec 客户端编码器 |

## 3. 路由与消息处理

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| 四种 Exchange（direct/fanout/topic/headers） | ✅ | `rabbit-core/src/metadata.rs`：`route()`（direct/fanout/topic + 默认交换按队列名）+ `route_with_headers()`（headers `x-match` all/any）+ topic `*`/`#` 匹配；含单测 |
| Stream SQL 过滤 + Bloom filter | ✅ | `FilterExpr` 解析 `key = 'value' AND ...`，`BloomFilter` 批次级跳过（FNV-1a k=3），body-contains 回退。`rabbit-stream/src/filter.rs` |
| AMQP 1.0 filter expressions | ✅ | SQL-92 selector（=/<>/</>/<=/>=/AND/OR/NOT/LIKE/BETWEEN/IN/IS NULL/算术 + NULL 三态）+ no-local，从 Attach Source map 解析（selector `0x468D`/no-local `0x468E`），bridge 投递前求值。`amqp10/selector.rs` |

## 4. 可靠性保证

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| 消费者确认（手动/自动） | ✅ | Settle/Return/Discard；basic.get 走保留 `CONSUMER_ID_GET`。`quorum/actor.rs`、`state.rs` |
| 发布者确认 | ✅ | confirm.select + 每发布 raft apply 后 basic.ack。`channel.rs` |
| 持久化队列与消息 | ✅ | `delivery_mode=2` 或未设置 → raft 复制 + 落盘（durable）；`delivery_mode` 显式设为非 2 → 内存 transient（不经 raft、不持久、重启丢失），确认即时返回（低延迟）。Ack/Nack 跳过 raft（transient 消息无 SM 记录） |
| 死信（DLX） | ✅ | `x-dead-letter-exchange/routing-key`；reason：expired/rejected/delivery_limit；带 `x-death` 头。`queue_policy.rs` 解析 + `actor.rs::drain_dead_letters` |
| 延迟重试递增退避 | ✅ | `delivery_backoff_ms` 配置：nack requeue 后消息进入 held_back 区，指数退避（initial × 2^retry，上限 2^10）后自动释放回 active buckets；ExpireAndDrain tick + Deliver + Return 都触发 release_held_back |
| 消费者超时（x-consumer-timeout） | ✅ | `consumer_timeout_ms` 配置：checked_out 消息超过 N ms 未 ack → ExpireAndDrain tick 检测 → requeue（或 delivery_limit 触发 DLX）。`Msg.checked_out_at` 记录 checkout 时间戳 |
| 恢复快照 + 快照节流 | ✅ | `QuorumSnapshotBuilder.build_snapshot()` 从当前 SM 状态实时构建快照（不再返回 cached-or-error）；openraft `SnapshotPolicy::LogsSinceLast(1000)` 每 1000 条提交后自动触发快照构建——日志压缩 + follower 快速恢复（InstallSnapshot 代替全量回放） |

## 5. 高可用与集群

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| 集群成员/动态加入 | ✅ | `rabbit-ctl join-cluster` + `POST /api/cluster/join`（add_learner → change_membership）；metadata raft 复制 + 落盘 + 日志重放重建 |
| Khepri（Raft 元数据存储） | ✅ | 自研 KhepriStore（原 MemStore，已对位重命名）—— openraft 复制+落盘+日志重放重建 SM，对位 RabbitMQ 4.2 Khepri。Mnesia 从未移植。 |
| K8s / 节点发现 | ❌ | 仅手动 join，无 peer discovery |
| Local Shovel | ❌ | 无 |
| 蓝绿部署 | ❌ | 无 |

## 6. 性能优化

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| Lazy Queue | ❌ | 随 classic 删除；quorum 总是落盘（算"天然 lazy"，但无 `x-queue-mode=lazy` 显式模式） |
| Quorum 日志读取卸载 | 🟡 | stats 读（`StatsQuery`/`Delete`/`Purge` 计数）改为直接读 SM（`QuorumStore::stats()`/`ForwardingRaft::stats()`），不再提交 raft、不阻塞 mailbox；监控/管理轮询零日志放大。**仍**：`Deliver`/`Settle`/`CheckoutOne` 是写，按 raft 序列化是 failover 正确性要求；写批量化（多 Enqueue 合并一次 raft submit）延后 |
| Stream read-ahead（`stream.read_ahead`） | ✅ | 每订阅者 `prefetch` 缓冲 + `next_scan_offset`，CREDIT 命中缓冲（即时），低水位时补货读窗口；**修复 CREDIT offset-skip bug**（offset 只推进到已投递，不再跳过整个扫描窗丢消息）。`stream.read_ahead` 配置（默认 200）。`tests/stream_readahead.rs`（credit=1 收全 N 条）|

## 7. 安全

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| TLS / mTLS | ✅ | rustls + tokio-rustls；`tls.rs` `build_server_config`（PEM cert/key + 可选 client CA → mTLS）。AMQP 0-9-1 监听器支持 `listeners.ssl.default` + `ssl_options.*`；`ConnectionReader`/`Writer` 泛化为 boxed `AsyncRead`/`AsyncWrite` 半边承载 TLS 或裸 TCP；peer 证书 CN/SAN 经 `x509-parser` 抽取。`tls.rs` + `tests/tls_handshake.rs`（rustls 客户端握手 + Connection.Start）|
| X.509 证书认证 | ✅ | SASL `EXTERNAL`：mTLS peer 证书 CN/SAN → 用户名（`connection/auth.rs authenticate(..., peer_identity)`）；mTLS 时 reader 通告 `PLAIN AMQPLAIN EXTERNAL`。`extract_peer_identity`（SAN 优先，CN 回退）|
| 配置加密值 | ✅ | AES-256-GCM（`crypto.rs`）；`encrypted,<b64 nonce‖ct>` 值在 `Config::load` 用 `RABBITMQ_RS_MASTER_KEY_FILE` 主密钥解密；`rabbit-ctl encode` 对位 `rabbitmqctl encode`。`tests/config_encrypt.rs` |
| 密码哈希 | ✅ | `$sha256$<salt>$<hash>`（`auth_store hash_password`/`verify_password`，8 字节随机 salt + 常量时间比较）；AMQP + Stream 鉴权走 `verify_password` |
| CORS 加固 | ✅ | 管理 API `tower-http` `CorsLayer`（permissive）+ Basic 认证 middleware（`verify_password` + management/monitoring/administrator tag，whoami 例外）。`tests/management_auth.rs`（401/200/CORS 预检）|
| 用户/权限/vhost 隔离 | ✅ | configure/write/read 正则在 channel 声明/发布/消费/get/bind 上强制校验（`access.rs`，403 ACCESS_REFUSED）；`ConnectionOpen` 校验 `has_vhost_access` + vhost 存在（530 NOT_ALLOWED）；Stream 的 CREATE_STREAM/PUBLISH/SUBSCRIBE 同样门控。**仍**：vhost 不是真命名空间（队列/交换仍全局，单逻辑命名空间 "/")；AMQP 1.0 SASL codec 延后（继承 TLS 传输，身份走 mTLS CN）。`tests/auth_permissions.rs` |

## 8. 管理与运维

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| 管理 UI | ❌ | 仅 JSON API，无前端资源 |
| rabbitmqadmin v2 / CLI | ✅ | `rabbit-ctl` 支持 `join-cluster`、`cluster-status`、`list-queues`、`list-exchanges`（GET 管理 API） |
| HTTP 管理 API | ✅ | 全套 RabbitMQ 兼容端点：overview/exchanges/queues/bindings CRUD + `queues/:vhost/:name` (PUT/DELETE/GET/get/purge) + definitions 导入(POST)/导出 + users/permissions/vhosts/whoami CRUD + connections/channels 实时注册表（含 `DELETE /connections/:name` 强关）+ policies/operator_policies/parameters CRUD + aliveness-test/nodes/healthchecks。`MgmtCtx` 轴心态 + NodeSup 单例（users/permissions/vhosts/connections/channels 共享给鉴权）。`tests/management_api.rs`（11 例 e2e，裸 HTTP 客户端）|
| Prometheus 指标 | ✅ | 队列/交换/绑定总数 gauge + per-queue 深度 gauge（`rabbitmq_queue_messages{queue="..."}`，通过 StatsQuery 实时查询每个队列 actor） |
| 定义导入/导出 | ✅ | 导出（exchanges/queues/bindings）+ 导入（`POST /api/definitions` 回放 declare/bind）。users/perms/vhosts 仍仅运行时（in-memory），不入 definitions |

## 9. 扩展性

| 能力 | 状态 | 说明 / 证据 |
|---|---|---|
| 插件机制 | ❌ | 无（无动态加载、无插件 trait） |
| Federation / 横向扩展 | ❌ | 无 |

---

## 关键缺口（按影响排序）

### A. 整个领域缺失（最大缺口）

1. **MQTT / STOMP** — 两个主流协议完全没有（codec + 监听 + 桥接到队列）。
2. **Stream 队列类型** — 有协议皮、无真正的追加日志队列（持久/复制/保留/回放）。4.x 主力场景之一。
3. **TLS / 安全** — 整个领域近乎空白（明文传输、明文密码、无 vhost/权限强制、管理 API 裸奔）。**生产不可用**。
4. **AMQP 1.0 实质** — codec 在但 broker 不投递；4.2 已把 AMQP 1.0 作核心协议（modified outcome、细粒度流控、filter expressions 全缺）。

### B. 功能性缺口（已有但不全）

5. AMQP 1.0 真实投递 + modified outcome + filter expressions。
6. 消费者超时、延迟重试退避（delivery_limit 之外的重试节奏控制）。
7. 管理面：UI、rabbitmqadmin 全套、HTTP 写操作、Prometheus 维度化指标、definitions 导入。
8. Stream SQL / Bloom 过滤（高性能订阅过滤）。

### C. 运维 / 规模化缺口

9. K8s 节点发现、Shovel、蓝绿部署、Federation。
10. Quorum 读写路径分离（单 actor 串行点是吞吐瓶颈）。

---

## 附：探查中发现的代码/文档 bug

- ~~`rabbit-quorum-queue/src/storage.rs:8-12` 头注释仍写 "in-memory"，实际已落盘~~ → 已修正（2026-07-03）。
- ~~`/api/queues` 列表的 `messages`/`messages_ready`/`consumers` 硬编码 `0`~~ → 已修正：实时查询队列 actor StatsQuery（2026-07-03）。

---

## 已具备能力一览（正向记录）

- AMQP 0-9-1 全方法、4 种 exchange、publisher confirms、consumer ack/nack、basic.get、basic.qos、tx、prefetch。
- Quorum Queue：多节点 raft 复制（统一 bincode per-node RPC）、leader 自动转发、3 节点 kill-leader 故障转移、声明复制 + 和解、单/多节点重启恢复（quorum SM + metadata raft 均落盘）、严格优先级 + 按优先级统计 + 跨优先级过期、delivery_limit、DLX（含 x-death 头）。
- 集群动态加入（CLI + HTTP）、metadata raft、`/api/cluster/*`、Prometheus（粗）。
- classic/CMQ 已移除（与 4.0+ 一致）。
