# rabbitmq.rs 后续路线图（MVP 后完整化）

> 将 rabbitmq.rs 从 MVP 推进到与 RabbitMQ 功能对等（除 MQTT/STOMP/Stream/AMQP 1.0 等协议插件外）。
> 日期：2026-06-29。前置：P0–P5 MVP + 加固已完成，90 测试 + pika 全通。

## 已完成（2026-07）

- **Quorum Queue 多节点 + 经典队列移除**：quorum 成为唯一队列类型（经典/镜像队列 + SegmentStore crate 删除，6→5 crate）。具备 Raft 复制、bincode 统一传输、leader 自动转发、3 节点 kill-leader 故障转移、声明复制、单/多节点重启恢复（quorum SM + metadata raft 均落盘）、严格优先级 + 按 priority 统计 + 优先级感知过期、basic.get、DLX/TTL/delivery_limit。`x-queue-type=classic` 降级（warn），`exclusive` 声明拒绝（406）。

## 与 RabbitMQ 4.2 的功能差距（2026-07-02 普查）

详见 [`docs/gap-analysis-vs-rabbitmq-4.2.md`](../gap-analysis-vs-rabbitmq-4.2.md)。按 9 个功能域逐项核查了实现现状。最大缺口：**MQTT/STOMP、Stream 队列类型、TLS 安全、AMQP 1.0 实质投递**整个领域缺失；管理 UI / 维度化指标 / 权限粒度等部分缺。后续工作按该文档的优先级排序选取。

## 依赖关系与排序

```
P6 高级队列特性 ──────────────┐
P7 剩余 AMQP 方法 ───────────┤
P8 认证多样性 ───────────────┼──→ P10 管理与可观测性 ──→ P11 集群/分布
P9 持久化性能优化 ───────────┘                                   ↑
                                                          依赖 P6-P9 稳定
```

P6–P9 可并行/独立推进（互不依赖），P10 需要 broker 功能完整，P11 最后（最难，依赖一切稳定）。

---

## P6 — 高级队列特性

**目标：** TTL / 死信 / 优先级 / 惰性队列 / 最大长度

### P6.1 消息 TTL（per-message + per-queue）
- per-message：`BasicProperties.expiration`（毫秒 shortstr）→ 消息到期自动丢弃或死信。
- per-queue：`x-message-ttl` 队列参数 → 队列级 TTL。
- 实现：Queue actor 维护消息到达时间戳；定时扫描或惰性检查到期。
- 对位 `rabbit_amqqueue_process` TTL 逻辑。

### P6.2 死信交换机（DLX）
- `x-dead-letter-exchange` / `x-dead-letter-routing-key` 队列参数。
- 消息被 reject(requeue=false)、nack(requeue=false)、TTL 到期、超 max-length 时 → 发布到 DLX。
- 死信消息附带 `x-death` headers 记录死因。
- 对位 `rabbit_dead_letter`。

### P6.3 优先级队列
- `x-max-priority` 队列参数。
- Queue actor 的 backlog 改为优先级堆（按 priority 降序出队）。
- `BasicProperties.priority` 字段（0–255，默认 0）。
- 对位 `rabbit_priority_queue`。

### P6.4 最大长度限制
- `x-max-length` / `x-max-length-bytes` 队列参数。
- 超限时从队列头部丢弃（或死信）最早的消息。
- `x-overflow` = `drop-head`（默认）/ `reject-publish`。

### P6.5 惰性队列
- `x-queue-mode=lazy`：消息直接写磁盘（不经内存积压），读取时按需加载。
- 对 SegmentStore 的集成：所有消息强制 append + 不驻内存。

**验收：** pika 测试 TTL 到期丢弃、死信路由、优先级顺序、max-length 溢出。

---

## P7 — 剩余 AMQP 方法

**目标：** 覆盖 66 个方法中剩余的功能性方法（排除已废弃的 Access.Request）

### P7.1 事务（Tx.Select / Tx.Commit / Tx.Rollback）
- Channel 进入事务模式后缓存 publish/ack 操作，Commit 时原子提交。
- 对位 `rabbit_channel` tx 处理。

### P7.2 Exchange 管理
- `Exchange.Delete` / `Exchange.DeleteOk`：删除交换机 + 清理绑定。
- `Exchange.Bind` / `ExchangeUnbind` + Ok：交换机间绑定（exchange-to-exchange routing）。
- 对位 `rabbit_exchange` / `rabbit_db_binding`。

### P7.3 Queue 解绑
- `QueueUnbind` / `QueueUnbindOk`：移除单个绑定。
- 对位 `rabbit_db_binding:remove_binding`。

### P7.4 流量控制
- `Channel.Flow` / `ChannelFlowOk`：暂停/恢复 channel 的消费者推送。
- `Connection.Blocked` / `ConnectionUnblocked`：资源告警通知（内存/磁盘）。
- 对位 `rabbit_channel` flow + `rabbit_alarm`。

### P7.5 消息返回与恢复
- `Basic.Return`：mandatory=true 且不可路由时返回给发布者。
- `Basic.Recover` / `BasicRecoverAsync` / `BasicRecoverOk`：批量 requeue 所有未 ack 消息。

### P7.6 声明等价校验
- 重复声明 exchange/queue 不等价参数 → `PRECONDITION_FAILED`（406）。
- `amq.*` 保留名强制。
- `internal` 交换机禁止直接 publish。

**验收：** 全部 66 个方法均有处理器（功能性方法实现或明确拒绝）。

---

## P8 — 认证多样性

**目标：** 多 SASL 机制 + 用户管理 + TLS

### P8.1 AMQPLAIN 认证
- `Connection.StartOk` 的 response 直接是包含 login/password 的 FieldTable（非 PLAIN 的 `\0user\0pass`）。
- 解析 + 验证。

### P8.2 用户数据库
- 内存或文件用户表（username → password hash + permissions）。
- `rabbitmqctl add_user` 等命令的等价（CLI 或 HTTP API）。
- vhost 访问控制（用户 → 允许的 vhost 列表）。
- guest localhost 限制（忠实 RabbitMQ 默认）。

### P8.3 TLS 支持
- 可选 TLS 监听器（`rustls` / `native-tls`）。
- EXTERNAL 认证（客户端证书 CN → 用户映射）。

### P8.4 连接限制
- per-vhost / per-user / per-node 连接数限制。
- 超限拒绝新连接。

**验收：** pika 用 AMQPLAIN + 自定义用户认证连接；TLS 连接。

---

## P9 — 持久化性能优化

**目标：** 批量 fsync / 跨队列去重 / WAL 压缩 / 部分段 GC

### P9.1 批量 fsync（后台 persister）
- SegmentStore 的 append 改为写 OS 页缓存 + 返回，后台 persister 定期 fsync。
- 崩溃最多丢最近一个 fsync 周期的数据（对位 RabbitMQ msg_store）。
- publisher confirm 改为 fsync 完成后才回（或保持 accept 级别）。

### P9.2 跨队列消息去重（共享 msg_store）
- 多队列共享一个 msg_store（消息按 content hash 去重，引用计数）。
- 一条消息发给多个队列只存一份。
- 对位 `rabbit_msg_store` + `rabbit_vhost_msg_store`。

### P9.3 WAL 压缩
- meta.wal 定期快照：写入当前全量元数据状态 → 截断 WAL。
- 或改用 Khepri 风格的 Raft 日志（与 P11 集群共享）。

### P9.4 部分段 GC（死键回收）
- 段内部分消息 acked → 重写段保留存活消息，删除旧段。
- 对位 `rabbit_classic_queue_store_v2` 的段合并。

### P9.5 WAL fsync 出锁
- delete_queue 的 WAL append + 目录移除移出 broker 写锁（P4 评审 I4）。

**验收：** 批量 fsync 下吞吐 ≥10× 提升；去重后多队列存储空间减少；WAL 不无限增长。

---

## P10 — 管理与可观测性

**目标：** HTTP API + Prometheus 指标 + 事件 + CLI

### P10.1 Management HTTP API
- 用 `axum` 实现 REST API：`/api/overview`、`/api/queues`、`/api/exchanges`、`/api/connections`、`/api/channels`、`/api/definitions`（导入/导出）。
- 队列/交换机/绑定的 CRUD 操作。
- 基本认证（与 P8 用户数据库共享）。

### P10.2 Prometheus 指标
- `/metrics` 端点：连接数、通道数、队列深度、消息速率、磁盘使用。
- `prometheus` crate 或自定义 collector。

### P10.3 事件通知
- 内部事件总线（declare/delete/close）→ 可选发布到 `amq.rabbitmq.event` 交换机。
- 对位 `rabbitmq_event_exchange`。

### P10.4 CLI（rabbitmqctl 等价）
- 子命令：`add_user`、`set_permissions`、`list_queues`、`purge_queue`、`status`、`stop`。
- 通过 HTTP API 或直连内部状态。

### P10.5 结构化日志
- tracing 已集成；完善关键路径的 span/事件（连接、声明、路由、持久化）。

**验收：** HTTP API 能列出/管理资源；Prometheus 抓取到指标；CLI 能管理用户/队列。

---

## P11 — 集群与分布

**目标：** 多节点集群 + 元数据复制 + 队列副本 + peer discovery

> **这是最难的阶段。** 依赖 P6–P9 稳定。建议在 P10 完成后启动。

### P11.1 Raft 共识引擎
- 引入或集成 Rust Raft 库（`openraft` / `async-raft`），对位 Erlang `ra`。
- 元数据（Broker/交换机/队列/绑定）通过 Raft 复制。
- 对位 Khepri（RabbitMQ 的 Raft-backed 元数据存储）。

### P11.2 集群形成与管理
- `join_cluster` / `forget_cluster_node` / `cluster_status`。
- 节点发现：手动配置 / DNS / Consul / k8s。
- 对位 `rabbit_peer_discovery_*`。

### P11.3 队列副本（镜像/Quorum）
- 经典镜像队列：主从复制，主故障自动切从。
- 或 Quorum 队列：基于 Raft 的队列日志复制。
- 客户端连接任意节点 → 路由到队列主副本。
- 对位 `rabbit_mirror_queue` / `rabbit_quorum_queue`。

### P11.4 分布式连接与通道跟踪
- 跨节点连接/通道可见性（元数据复制）。
- `rabbit_connection_tracking` 的集群版。

### P11.5 分区处理
- 网络分区检测 + 策略（pause_minority / autoheal）。
- 对位 `rabbit_partition`。

### P11.6 Federation / Shovel（可选）
- 跨集群/跨节点消息联邦。
- 对位 `rabbitmq_federation` / `rabbitmq_shovel`。

**验收：** 3 节点集群；队列声明在节点 A，从节点 B 消费；主节点故障 → 自动切换；网络分区 → 按策略处理。

---

## 工作量粗估

| 阶段 | 粗估工作量 | 依赖 |
|---|---|---|
| P6 高级队列特性 | 中（3–5 天） | Queue actor + SegmentStore |
| P7 剩余 AMQP 方法 | 中（3–4 天） | Channel actor |
| P8 认证多样性 | 中（3–5 天） | handshake + auth |
| P9 持久化性能 | 大（5–7 天） | SegmentStore |
| P10 管理可观测性 | 大（5–7 天） | broker 功能完整 |
| P11 集群/分布 | 超大（2–4 周） | P6–P10 稳定 |

总计约 4–7 周全职工作量。建议按 P6→P7→P8→P9→P10→P11 顺序推进，P6–P9 可灵活穿插。
