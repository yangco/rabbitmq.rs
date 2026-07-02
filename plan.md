# rabbitmq.rs 移植计划

将 RabbitMQ（Erlang）核心代理移植为 Rust，目标为 **AMQP 0-9-1 核心代理**，做到与现有客户端（pika/Java 等）线协议级兼容。

> **状态（2026-07）：** MVP + 多节点 quorum 完成。**经典队列（含 SegmentStore）已彻底移除，Quorum Queue 是唯一的队列类型**（Raft 复制、磁盘持久化、严格优先级、leader 自动转发、kill-leader 故障转移、单/多节点重启恢复）。workspace 由 6 crate 缩为 5 crate。下方 P0–P5 历史规划保留作记录；持久化方案现为 quorum raft（方案 A 的 SegmentStore 已废弃）。

- 源码：`rabbitmq-server/deps/`（Erlang，核心 `deps/rabbit` 约 225 模块 / 10.2 万行）
- 设计 spec：`docs/superpowers/specs/2026-06-24-rabbitmq-rs-mvp-design.md`
- 持久化方案：A（忠实分段存储）
- 并发模型：actor 框架对位移植（`ractor`）
- 移植策略：架构忠实、实现 idiomatic；每模块标注对应 Erlang 源

## 决策摘要

| 维度 | 决策 |
|---|---|
| 目标 | 核心代理 MVP |
| 协议兼容 | 线协议级兼容（真实客户端可直连） |
| 并发模型 | actor 框架（ractor）对位 Erlang 进程 |
| MVP 边界 | 握手 + 4 种交换机 + durable 队列 + publish/consume/get/ack + 持久化 + confirms + qos |
| 持久化 | 方案 A：分段 append-only 消息存储 + 队列索引 |
| 元数据 | 本地实现（内存+快照），不接 Raft/Khepri |

## Workspace 布局

```
rabbitmq.rs/
├── Cargo.toml              # workspace
├── rabbitmq-common/        # 共享类型/错误/常量      ← rabbit_common
├── amqp-codec/             # codegen 生成的帧编解码   ← rabbitmq_codegen 产物
├── rabbit-core/            # 交换机/路由/消息模型/通道 ← rabbit
├── rabbit-queue-classic/   # 经典队列持久化           ← rabbit_classic_queue*
└── rabbit-server/          # 启动/监督树/TCP 监听     ← rabbit app
```

## Actor 监督树

```
RabbitNodeSup
├─ ListenerSup（TCP acceptor，对位 ranch）
├─ ConnectionSup
│   └─ ConnectionSup（每连接）
│       ├─ ConnectionReader   ← rabbit_amqp_reader
│       ├─ ConnectionWriter   ← rabbit_amqp_writer
│       └─ ChannelSup → Channel(s)  ← rabbit_channel
└─ QueueSup → Queue(s)  ← rabbit_amqqueue_process
```

## 组件映射

| Erlang | Rust | crate |
|---|---|---|
| `rabbit_amqp_reader` | `ConnectionReader` actor | rabbit-server |
| `rabbit_amqp_writer` | `ConnectionWriter` actor | rabbit-server |
| `rabbit_channel` | `Channel` actor | rabbit-core |
| `rabbit_amqqueue_process` | `Queue` actor | rabbit-core |
| `rabbit_exchange` + `rabbit_exchange_type_*` | `Exchange` + `ExchangeType` trait | rabbit-core |
| `rabbit_backing_queue` | `BackingQueue` trait | rabbit-queue-classic |
| `rabbit_classic_queue_store_v2` | `MessageStore` | rabbit-queue-classic |
| `rabbit_db_exchange/queue` | `MetadataStore` | rabbit-core |
| 帧编解码 | `amqp-codec`（codegen 生成） | amqp-codec |

---

## 阶段任务

### P0 — 脚手架与协议编解码
**目标**：workspace 跑通、AMQP 0-9-1 帧可全量编解码。

- [x] P0.1 初始化 Cargo workspace + 5 个 crate 骨架（lib.rs / Cargo.toml）
- [x] P0.2 引入 `ractor`、`tokio`、`bytes`、`tracing` 等依赖，锁定版本
- [x] P0.3 写 Rust codegen：读 `rabbitmq-server/deps/rabbitmq_codegen/amqp-rabbitmq-0.9.1.json`，生成方法枚举、帧结构、字段编解码（含 RabbitMQ 扩展：basic.nack、confirm）
- [x] P0.4 `amqp-codec`：实现 AMQP frame（方法帧/内容帧/心跳帧）的 encode/decode
- [x] P0.5 `amqp-codec`：方法域类型编解码（short-string/long-string/table/等）
- [x] P0.6 `rabbitmq-common`：核心类型 `ExchangeType` 枚举、`Message`、`Delivery`、错误类型
- [x] P0.7 单元测试：对每个 AMQP 方法做编解码 round-trip；覆盖边界值与 table

**P0 已完成（2026-06-25）**：codegen 覆盖全部 66 个方法；18 个测试全绿（含全方法 round-trip、内容属性、字段表、帧、边界值、错误路径）。`cargo build --workspace` + `cargo test -p amqp-codec` 全绿。

**分层调整说明**（相对原 P0.6 文字）：`Message`/`ContentMessage` 因需引用 `BasicProperties` 而放在 `amqp-codec`；`Delivery` 放在 `rabbit-core`；`AmqpError` 放在 `rabbitmq-common`。codegen 独立为 `amqp-codec-gen` crate，产物 `amqp-codec/src/generated.rs` 已 check-in，重新生成命令 `cargo run -p amqp-codec-gen`。

**验收**：codegen 覆盖规范中全部方法；编解码 round-trip 通过；`cargo test -p amqp-codec` 全绿。

**对位参考**：`rabbitmq_codegen/amqp_codegen.py`、`rabbit_framing.erl`（生成产物）。

### P1 — 连接握手与通道
**目标**：真实 pika 能完成握手并打开 channel。

- [x] P1.1 `rabbit-server`：`ractor` 顶层监督树（NodeSup → accept loop / per-connection reader+writer）
- [x] P1.2 TCP 监听器（tokio listener）→ 为每个连接 spawn reader+writer actor
- [x] P1.3 `ConnectionReader`：连接握手状态机（protocol header → Start/StartOk(auth) → Tune → TuneOk → Open → OpenOk → Running）
- [x] P1.4 `ConnectionWriter`：帧序列化与写出（单 actor 序列化写半部）
- [x] P1.5 channel 生命周期：Channel actor，Open→OpenOk、Close→CloseOk
- [x] P1.6 心跳处理：sender（间隔发送）+ 接收看门狗（2×间隔，每入站帧重置）
- [x] P1.7 集成测试：3 个确定性 Rust 集成用例（握手+开/关通道+连接关闭、错误凭证 403、空闲保持）+ pika 冒烟脚本

**验收**：pika 1.4.1 成功握手并打开 channel（PASS）；`cargo test --workspace` 39 测试全绿。

**P1 已完成（2026-06-25）**。代码评审（opus 子代理）发现 1 个 Critical（服务器侧关闭路径未 teardown，泄漏 actor/读循环/看门狗）已修复；另修 I3（心跳改为 TuneOk 后启动，对位 rabbit_reader.erl:1308）、I4（畸形 PLAIN 回 501）、M5（bind 失败 NodeSup 退出）。I1（tune 协商 clamp 而非拒绝，为兼容 pika 保留，P2 加固）、M1（读循环用协商 frame_max）等留作 P2。

**分层实现说明**：rabbit-server 改为 lib+bin（便于测试）。actor 划分对位 Erlang：ConnectionReader（rabbit_reader）/ConnectionWriter（rabbit_amqp_writer）/Channel（rabbit_channel）。监督用 ractor linking，P1 未实现重启策略（ractor 无内置策略，留作后续）。

**对位参考**：`rabbit_amqp_reader.erl`、`rabbit_amqp_writer.erl`、`rabbit_connection_sup.erl`。

### P2 — 单节点收发（内存，不落盘）
**目标**：pika 端到端用 direct/fanout 收发消息。

- [x] P2.1 `MetadataStore`（内存实现）：exchange/queue/binding 增删查（`rabbit-core/metadata.rs` + `rabbit-server/broker.rs` 持 `Arc<RwLock<Broker>>`）
- [x] P2.2 `Exchange` + `ExchangeType`；`direct`、`fanout` 路由（`Metadata::route`，含默认交换机）
- [x] P2.3 队列声明/绑定方法处理（queue.declare/bind；delete/unbind 留后续）
- [x] P2.4 `Queue` actor：内存积压 + 消费者轮询（`queue.rs`）
- [x] P2.5 `basic.publish` → 内容装配 → 路由 → 入队（`content.rs` + `channel.rs`）
- [x] P2.6 `basic.consume` + `basic.get` + `basic.deliver`
- [x] P2.7 `basic.ack`（自动/手动 ack，delivery_tag 由 Channel 分配、unacked 跨队列路由）
- [x] P2.8 集成测试：4 个确定性用例（direct/fanout/默认交换机/basic.get）+ pika 端到端冒烟

**验收**：pika 声明 direct 交换机与队列、绑定、发布、消费、ack 全流程 PASS；`cargo test --workspace` 全绿（52 测试）。

**P2 已完成（2026-06-25）**。代码评审（opus 子代理）发现并修复：C2（no_ack 投递泄漏 unacked 条目）、I1（内容装配按 frame_max 限大小防 DoS）、I2（内容帧仅 Running 转发）、M4（consume 不存在的队列回 channel.close(404) 不挂起客户端）。**C1（队列 actor 生命周期/exclusive/auto_delete 清理）延后**：跨连接且涉及 auto_delete/exclusive 语义（P2 范围外），留 P4 持久化阶段一并处理。

**实现说明**：`Metadata`（纯类型）在 rabbit-core；`Broker`（组合 Metadata + 活队列 actor 注册表 `Arc<RwLock>`）在 rabbit-server，每连接共享一份。delivery_tag 由 Channel 每通道分配（对位 rabbit_channel），与 Queue 内部 MsgId 解耦；ack 经 `unacked[tag]=(queue,msg_id)` 回溯对应队列。

### P3 — topic / headers 交换机
**目标**：pika 能用 topic 模式匹配与 headers 路由。

- [x] P3.1 `topic` 交换机：AMQP topic 模式匹配（`*` / `#`）—— 递归按 `.` 切词匹配，对位 `rabbit_db_topic_exchange` trie 语义
- [x] P3.2 `headers` 交换机：x-match=all/any（+ all-with-x/any-with-x）+ 头部匹配（void=存在性），对位 `rabbit_exchange_type_headers`
- [x] P3.3 路由匹配单元测试（7 个：topic `*`/`#`/`#`单独/多绑定、headers all/any/void）
- [x] P3.4 集成测试：topic 模式路由 + headers all 路由（确定性 Rust 客户端）

**验收**：topic/headers 路由单元 + 集成测试通过；`cargo test --workspace` 61 测试全绿。

**P3 已完成（2026-06-25）**。`Binding` 增加 `arguments`（headers 谓词表）；`Metadata` 新增 `route_with_headers`，Channel 路由统一走 `route_actors_with_headers`（传消息 headers）。修了默认交换机回归（`route_with_headers` 对默认/非 headers 交换机委托给 `route`）。topic 用递归匹配（trie 是大规模绑定优化，MVP 不需要）。

### P4 — 持久化（方案 A）
**目标**：durable 队列 + persistent 消息重启不丢。

- [x] P4.1 `BackingQueue` trait 定义（`rabbit-queue-classic`，对位 `rabbit_backing_queue` publish/ack 子集）
- [x] P4.2 `MessageStore`（`SegmentStore`）：分段 append-only `seg_NNNNN.msg` + 段索引 `seg_NNNNN.idx`，逐条 fsync
- [x] P4.3 队列索引：定长 17B 索引项 `[msg_id][offset][state]`，可原地改状态
- [x] P4.4 durable 队列声明时创建存储 + 元数据 append-only `meta.wal` 落盘（durable 实体；绑定仅 durable exchange）
- [x] P4.5 启动时恢复：重放 meta.wal + 每 durable 队列 `SegmentStore::open` 扫描段索引重建
- [x] P4.6 段文件垃圾回收：整段全 ack 删除 `.msg`+`.idx`（部分回收/死键留后续）
- [x] P4.7 集成测试：发布 persistent → 重启 broker → 消息恢复（+transient 不恢复、GC、exclusive/auto_delete 拆除、删队列持久、torn-WAL 容忍）

**验收**：broker 重启后 durable 队列与 persistent 消息完整恢复，transient 不恢复；pika 两进程 publish→restart→consume PASS；`cargo test --workspace` 84 测试全绿。

**P4 已完成（2026-06-25）**。代码评审（opus 子代理）发现 4 个 Critical 已修：C1（删 durable 队列重启后不复活，DeleteQueue/Exchange 在恢复时生效）、C2（恢复用 in-memory apply_*/remove_*，不再重复追加 meta.wal）、C3（恢复按 .msg/.idx 最大段号续写，避免覆盖 torn 段）、C4（torn meta.wal 尾记录容忍，保留有效前缀）；另修 I1（env 变量拼写）、I5（read_record 边界检查防 panic）、M4（pika 包名）。另在排查中发现并修复一个 **P0 codec bug**：内容头属性标志位映射错误（property i 应映射 bit 15-i、continuation bit 0；原为 14-i/bit 15），导致 pika 的 delivery_mode 被误读为 headers → 内容帧丢弃。该 bug 此前因 encode/decode 自洽未暴露。

**留作后续（评审 Important/Minor）**：I2 delete_queue 等 actor 终止再删目录、I3 同名 exclusive 队列拒绝、I4 auto_delete 拆离锁外做 WAL fsync、部分段回收/死键、msg_store 跨队列去重、WAL 压缩、queue.unbind 持久化、fsync 批量化、多 vhost。

**对位参考**：`rabbit_backing_queue.erl`、`rabbit_classic_queue_store_v2.erl`、`rabbit_classic_queue_index_v2.erl`。

### P5 — publisher confirms 与 basic.qos
**目标**：完整 MVP 能力，满足验收标准。

- [x] P5.1 `confirm.select` + publisher confirm（落盘后回 confirm：队列 append 后回 Confirmed(seq)，channel 归零发 basic.ack；1-based publish_seq，对位 rabbit_channel/rabbit_confirms）
- [x] P5.2 `basic.qos` prefetch 限流（per-consumer，global=false；queue 跟踪 consumer_unacked，pump 限流，ack 释放）
- [x] P5.3 集成测试：confirm 序列 1/2/3 + prefetch=1 限流释放（确定性）+ pika confirm/prefetch 冒烟
- [x] P5.4 MVP 端到端验收

**验收**：pika 全流程通过——confirm.select → publish → basic.ack；basic.qos(prefetch=1) → 限流消费。`cargo test --workspace` 86 测试全绿。

**P5 已完成（2026-06-29）**。代码评审（opus 子代理）发现 1 Critical 已修：C1（CancelConsumer 不 pump 致 prefetch 饱和消费者取消后积压滞留）；另修 I2（Close 清 unconfirmed 防队列中途死亡楔死 confirm）、I3（重复 confirm.select 回 406 PRECONDITION_FAILED）、M4（裁剪未实现 capability 广告，保留 pika 所需 publisher_confirms+basic.nack）。

**P5 范围裁剪（诚实标注）**：basic.qos global=true per-channel（跨队列信用流控，接受但按 per-consumer）、confirms multiple=true 批量、negative confirms（nack/return）、mandatory/basic.return、prefetch_size。

---

## MVP 验收标准

真实 pika 客户端能完成：连接 AMQP 0-9-1 → 声明 direct/fanout/topic/headers 交换机与 durable 队列 → 绑定 → 发布 persistent 消息 → 以 ack + prefetch 消费 → 收到 publisher confirm → **broker 重启后持久消息仍可消费**。

## 测试策略

- **单元测试**：每 crate，重点 codec、路由匹配、消息存储。
- **集成测试**：起 Rust broker，真实 pika 端到端（declare/publish/consume/ack/confirm/restart-recover）。
- **回归基准**：保留 AMQP 0-9-1 典型交互帧序列作兼容性回归集。

## ✅ MVP 完成（2026-06-29）

P0–P5 全部完成。**MVP 验收标准达成**：

- 连接 AMQP 0-9-1（pika 1.4.1 握手 + 通道）✓
- 声明 direct/fanout/topic/headers 四种交换机 + durable 队列 + 绑定 ✓
- 发布 persistent 消息 → ack + prefetch 消费 ✓
- 收到 publisher confirm（落盘后回 basic.ack）✓
- broker 重启后持久消息仍可消费（分段存储 + 恢复）✓

**测试**：`cargo test --workspace` 86 测试全绿（18 codec + 12 core + 12 queue-classic + 26 server lib + 3 handshake + 8 messaging + 7 persistence）；4 个 pika 真实客户端冒烟（握手/收发/持久化重启/confirms+prefetch）全 PASS。

**规模**：6 个 crate（rabbitmq-common / amqp-codec / amqp-codec-gen / rabbit-core / rabbit-queue-classic / rabbit-server），对位 Erlang rabbit + rabbit_common + rabbitmq_codegen + rabbit_classic_queue*。

## 后续子项目（不在 MVP 内）

集群（Ra/Khepri Raft 元数据）、AMQP 1.0、MQTT、STOMP、Stream、Management HTTP API、各插件、CLI、peer discovery。每项独立 spec→plan→实现。
