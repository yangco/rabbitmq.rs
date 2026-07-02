> **注（2026-07）：** 本 MVP 设计以经典队列为基准；经典队列（含 SegmentStore）现已移除，Quorum Queue 为唯一队列类型。多节点 quorum 设计见 `2026-06-30-quorum-queue-priority-design.md`。本文保留作历史记录。

# rabbitmq.rs 核心代理 MVP 设计

- 日期：2026-06-24
- 来源：RabbitMQ Erlang 源码 → Rust 移植
- 范围：AMQP 0-9-1 单节点核心代理 MVP

## 1. 目标

将 RabbitMQ 核心代理用 Rust 重写为 MVP，做到**线协议级兼容**现有 AMQP 0-9-1 客户端（pika/Java 等）。单节点优先，不引入 Raft/Khepri。

MVP 功能边界：连接/通道握手 + direct/fanout/topic/headers 交换机 + durable 队列声明/绑定 + basic.publish（persistent）+ basic.consume/get + ack + publisher confirms + basic.qos 预取 + 消息落盘重启不丢。

## 2. 移植策略

**架构忠实、实现 idiomatic**：保留 RabbitMQ 的组件边界、actor 监督树与 AMQP 操作语义，每个 Rust 模块/actor 都能对应到具体 Erlang 模块（便于逐模块追踪进度），但内部用 idiomatic Rust + `ractor` 实现，不做逐行翻译。

单节点 MVP：`MetadataStore` 本地实现，未来可替换为分布式后端。

## 3. Workspace / Crate 布局

| Rust crate | 对应 Erlang | 职责 |
|---|---|---|
| `rabbitmq-common` | `rabbit_common` | 共享类型、错误、AMQP 常量 |
| `amqp-codec` | `rabbitmq_codegen` 生成模块 | 从 `amqp-rabbitmq-0.9.1.json` 生成帧编解码 |
| `rabbit-core` | `rabbit`（核心） | 交换机/路由、消息模型、通道逻辑 |
| `rabbit-queue-classic` | `rabbit_classic_queue*` + `rabbit_backing_queue` | 经典队列持久化 |
| `rabbit-server` | `rabbit` app | 启动、监督树、TCP 监听器 |

## 4. Actor 监督树（`ractor`）

```
RabbitNodeSup（顶层）
├─ ListenerSup（TCP acceptor，对位 ranch）
├─ ConnectionSup
│   └─ ConnectionSup（每连接）
│       ├─ ConnectionReader actor   ← rabbit_amqp_reader
│       ├─ ConnectionWriter actor   ← rabbit_amqp_writer
│       └─ ChannelSup → Channel actor(s)  ← rabbit_channel
└─ QueueSup → Queue actor(s)  ← rabbit_amqqueue_process
```

每个 actor 源码标注 `// 对位: rabbit_channel.erl`。

## 5. 组件映射（Erlang → Rust）

| Erlang 模块 | Rust 组件 | 说明 |
|---|---|---|
| `rabbit_amqp_reader` | `ConnectionReader` actor | 读帧、握手状态机、分发到 channel |
| `rabbit_amqp_writer` | `ConnectionWriter` actor | 帧序列化与写出 |
| `rabbit_channel` | `Channel` actor | AMQP 方法处理（declare/publish/consume/ack…） |
| `rabbit_amqqueue_process` | `Queue` actor | 队列进程：入队、分发、ack 跟踪 |
| `rabbit_exchange` + `rabbit_exchange_type_*` | `Exchange` + `ExchangeType` trait | direct/fanout/topic/headers 路由 |
| `rabbit_backing_queue` | `BackingQueue` trait | 可插拔队列存储接口 |
| `rabbit_classic_queue_store_v2` | `MessageStore` | 分段 append-only 消息持久化 |
| `rabbit_db_exchange/queue` | `MetadataStore`（本地实现） | exchange/queue/binding 元数据 |
| 帧编解码 | `amqp-codec` | codegen 生成 |

## 6. AMQP 协议层

写一个 Rust codegen，读 `deps/rabbitmq_codegen/amqp-rabbitmq-0.9.1.json` 生成帧编解码（方法表、字段类型、域类型），含 RabbitMQ 扩展（basic.nack、confirm）。与 RabbitMQ 自身做法一致，保证线协议级兼容。

## 7. 元数据存储

单节点：`MetadataStore` trait，本地实现 = 内存 + 落盘快照。不实现 Khepri/Raft（留给后续集群子项目）。API 对齐 `rabbit_db_*`，便于未来替换。

## 8. 持久化层（方案 A：忠实分段存储）

经典队列 = 每队列索引（`queue_index`）+ 共享消息存储（`msg_store`，分段 append-only 段文件 + 索引）。对位 `rabbit_classic_queue_store_v2`。藏在 `BackingQueue` trait 后，后续可互换。

## 9. 数据流

- 发布：`Reader` 收帧 → `Channel.declare/publish` → `Exchange.route()` 匹配绑定 → 投递 `Queue` actor → `BackingQueue` 存储 → 有 consumer 则触发 deliver。
- 消费：`Queue` actor 按 prefetch 投递 → 经 `Channel` → `Writer` 发 `basic.deliver` → 等 `basic.ack` → 释放配额。

## 10. 测试策略

- 单元测试：每 crate，重点 codec、路由匹配、消息存储。
- 集成测试：起 Rust broker，用真实 pika 跑端到端用例（declare/publish/consume/ack/confirm/restart-recover）——线协议兼容的硬验收。
- 回归基准：保留 AMQP 0-9-1 典型交互帧序列作为兼容性回归集。

## 11. 阶段划分

| 阶段 | 内容 | 验收 |
|---|---|---|
| P0 脚手架 | workspace、ractor 监督骨架、codegen→codec | codec 能编解码全部 AMQP 方法 |
| P1 连接握手 | reader/writer、握手状态机、channel open | pika 能连上并开 channel |
| P2 单节点收发（内存） | direct/fanout 交换机、队列声明/绑定、publish/consume/get/ack，不落盘 | pika 端到端收发 direct/fanout |
| P3 topic/headers | topic 模式匹配、headers 交换机 | pika 跑 topic/headers 路由 |
| P4 持久化 | BackingQueue + MessageStore、durable 队列、重启恢复 | 重启后持久消息不丢 |
| P5 confirms/qos | publisher confirms、basic.qos prefetch | pika confirm + prefetch 用例通过 |

## 12. MVP 验收标准

真实 pika 客户端能：连接 AMQP 0-9-1 → 声明 direct/fanout/topic/headers 交换机与 durable 队列 → 绑定 → 发布 persistent 消息 → 以 ack + prefetch 消费 → 收到 publisher confirm → broker 重启后持久消息仍可消费。

## 13. 后续子项目（不在 MVP 内）

集群（Ra/Khepri Raft 元数据）、AMQP 1.0、MQTT、STOMP、Stream、Management HTTP API、各插件、CLI、peer discovery。每项独立 spec→plan→实现。
