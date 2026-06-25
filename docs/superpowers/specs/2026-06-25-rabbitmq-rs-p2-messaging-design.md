# rabbitmq.rs P2 设计：单节点内存收发

- 日期：2026-06-25
- 前置：P0（AMQP 0-9-1 编解码）、P1（连接握手 + 通道）
- 范围：单节点、内存存储、direct + fanout 交换机的 basic publish/consume/get/ack

## 1. 目标

在 P1 的连接/通道之上，实现 AMQP 0-9-1 消息收发：声明交换机/队列、绑定、
`basic.publish`、`basic.consume`（push）、`basic.get`（pull）、`basic.ack`、`basic.cancel`。
真实 pika 客户端能对 direct/fanout 端到端收发。

## 2. 架构

| 组件 | 职责 | 位置 |
|---|---|---|
| MetadataStore (`Arc<RwLock<Metadata>>`) | exchanges / queues(handle+meta) / bindings | 类型在 `rabbit-core`，Arc 在 `rabbit-server` |
| Queue actor | 每队列一个：消息积压 + 消费者列表 + unacked 跟踪 | `rabbit-server/src/queue.rs` |
| Channel actor（扩展 P1） | 内容装配 + 路由 + consume/get/ack + 接收 Queue 推送 | `rabbit-server/src/channel.rs` |
| Exchange 路由（纯函数） | direct/fanout/默认交换机匹配 | `rabbit-core/src/exchange.rs` |

**并发模型**（用户选定）：每队列一个 actor，元数据共享 `Arc<RwLock<Metadata>>`。
忠实对位 Erlang `rabbit_amqqueue_process`（每队列进程）+ `rabbit_db_exchange/queue/binding`。

## 3. Actor 消息拓扑

```
Reader ─MethodFrame/Header/Body─▶ Channel ─Publish(msg)─▶ Queue actor
                                  Channel ◀─Deliver/GetResponse── Queue
                                  Channel ─Get/AddConsumer/Ack/Cancel─▶ Queue
                                  Channel ──WriteFrame──▶ Writer
```

- 读循环在 P1 基础上：`Running` 状态下把 `Header`/`Body` 帧转发到对应 Channel
  （P1 是丢弃）。
- **delivery_tag 由 Channel 生成**（每通道单调），对位 `rabbit_channel` 的
  `next_delivery_tag`。Channel 记 `unacked: HashMap<u64, (ActorRef<QueueMsg>, MsgId)>`。
- Queue 内部用 `MsgId: u64`（单调）跟踪消息生命周期；与 delivery_tag 解耦。

## 4. 发布路径（content assembly + 路由）

AMQP 0-9-1：`basic.publish` 方法帧紧跟 content-header + 0+ content-body。
Channel 装配状态机：

1. `MethodFrame(basic.publish)` → `pending = Some(PendingPublish{exchange, routing_key, mandatory, immediate})`
2. `ContentHeader{body_size, properties}` → `pending_content = Some(PendingContent{body_size, properties, body: vec![]})`
3. `ContentBody(bytes)` → 累加到 `pending_content.body`；达到 `body_size` → 组装 `ContentMessage`
4. **路由**（读 metadata）：
   - 默认交换机 `""` → 路由到名为 routing-key 的队列（若存在）
   - 否则查 exchange：
     - fanout → 所有绑定到该 exchange 的队列
     - direct → 绑定 routing-key 等于 message.routing-key 的队列
   - 每个目标队列 actor `.send(Publish(msg.clone()))`
   - 对位 `rabbit_exchange_type_{direct,fanout}.erl` + `rabbit_db_binding:match_routing_key`

## 5. 消费路径

- **basic.consume**：Channel 查 queue actor → `AddConsumer{channel_ref, consumer_tag, no_ack}`
  → 回 `consume-ok(consumer_tag)`。consumer_tag 为空则服务端生成。Queue 若有积压立即推送。
- **push 投递**：Queue 有消息且有消费者 → 轮询选一个 → 发 `Deliver{consumer_tag, msg_id, message}`
  给 Channel → Channel 分配 delivery_tag，编码 `basic.deliver(tag)`+content-header+content-body 写出；
  非 no_ack 则记 `unacked[tag] = (queue_ref, msg_id)`。消息从积压移到 unacked（auto-ack 则丢弃）。
- **basic.get**（pull）：Channel 发 `Get` 给 Queue → Queue 回 `GetResponse{Option<(msg_id, message, message_count)>}`
  → Channel 发 `get-ok(message-count)`+content 或 `get-empty`。
- **basic.ack(tag)**：Channel 查 `unacked[tag]` → 发 `Ack(msg_id)` 给对应 Queue → Queue 从 unacked 移除。
- **basic.cancel(consumer_tag)**：Channel 发 `CancelConsumer`。

## 6. 元数据 + 路由（`rabbit-core`）

```rust
Exchange { name, exchange_type, durable }
Binding  { exchange, queue, routing_key }
QueueMeta { name, durable, exclusive, auto_delete }
QueueHandle { meta: QueueMeta, actor: ActorRef<QueueMessage> }
Metadata { exchanges: HashMap<String, Exchange>,
           queues: HashMap<String, QueueHandle>,
           bindings: HashMap<String, Vec<Binding>> }
route(metadata, exchange, routing_key) -> Vec<ActorRef<QueueMessage>>  // 纯函数
```

对位 `rabbit_exchange_type_direct/fanout` + `rabbit_db_binding`。默认交换机 `""`
隐式 direct，按队列名匹配。

## 7. 范围裁剪（留后续阶段）

**不实现**：
- basic.qos / prefetch（P5，无流控——Queue 全速推送）
- mandatory / basic.return（忽略 mandatory 标志）
- durable/persistent 落盘（P4，durable 标志存储但忽略）
- 事务 (tx)
- publisher confirms（P5）
- `amq.*` 保留名强制
- 队列/交换机参数严格等价校验（重复声明同参直接 ok）

**exchange 类型**：仅 direct + fanout（topic/headers 是 P3）。

## 8. 测试

- **单元**：路由匹配（direct 精确、fanout 全部、默认交换机）、内容装配状态机、
  delivery_tag 分配/ack 映射、Queue 消费者轮询。
- **集成**（确定性 Rust 客户端）：声明 direct/fanout 交换机+队列+绑定 → publish →
  consume 收到 + ack；basic.get 拉取；多消费者轮询。
- **pika 冒烟**：pika 端到端收发 direct/fanout。

## 9. 验收

真实 pika 客户端能：声明 direct/fanout 交换机与队列、绑定、`basic.publish`、
`basic.consume` 收到消息并 `basic.ack`、`basic.get` 拉取。多消费者轮询投递正确。
