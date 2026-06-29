# rabbitmq.rs P5 设计：publisher confirms + basic.qos prefetch

- 日期：2026-06-29
- 前置：P4（持久化 + 重启恢复）
- 范围：publisher confirms（落盘后回 confirm）+ basic.qos per-consumer prefetch
- 目标：MVP 端到端验收——pika confirm.select → publish persistent → 收 basic.ack；basic.qos(prefetch) → 消费者限流

## 1. Publisher confirms（对位 rabbit_channel.erl + rabbit_confirms.erl）

忠实 RabbitMQ：confirm.select 后每 publish 分配单调 publish_seqno（**1-based**，对位
`publish_seqno = 1` 初始）；persistent 到 durable 队列在**落盘后**回 confirm，transient
/非 durable 在**接受后**回 confirm。

- **confirm.select**（`Confirm.Select`，含 nowait）：Channel 置 `confirm_mode=true`，
  `next_publish_seq=1`，回 `Confirm.SelectOk`（unit 变体）。
- **publish（confirm 模式）**：`seq = next_publish_seq++`；记 `unconfirmed[seq] = 目标队列数 N`。
  路由到 N 个队列，每个 `QueueMessage::Publish` 携带 `confirm: Option<(ActorRef<ChannelMessage>, u64)>`。
  - N=0（unroutable，非 mandatory）：立即发 `basic.ack(delivery_tag=seq, multiple=false)`。
- **Queue 处理 Publish**：persistent+ durable → `backing.append`（fsync）完成；其余立即。
  若 `confirm=Some`，向 Channel 发 `ChannelMessage::Confirmed(seq)`。
- **Channel 收 Confirmed(seq)**：`unconfirmed[seq] -= 1`；归零发 `basic.ack(delivery_tag=seq, multiple=false)`。
- delivery_tag 即 publish_seqno（1-based），对位 rabbit_channel `publish_seqno`。
- multiple=false（逐条；RabbitMQ 批量 multiple 留后续）。
- 对位 `send_or_record_confirm`（rabbit_amqqueue_process.erl:659）+ `rabbit_confirms`。

## 2. basic.qos prefetch（per-consumer，global=false）

忠实 RabbitMQ per-consumer 语义（global=false）：prefetch 限制每个 manual-ack 消费者的
未 ack 消息数；prefetch_count=0 = 无限；auto-ack 消费者不受限。

- **basic.qos**（`Basic.Qos{prefetch_size, prefetch_count, global}`）：Channel 存
  `prefetch_count`（忽略 prefetch_size，对位 RabbitMQ 仅用 count）。回 `Basic.QosOk`（unit）。
  `global=true`（per-channel，跨队列信用流控）**接受但按 per-consumer 处理**——
  诚实标注为已知限制（per-channel 需 queue↔channel 信用反压，留后续；非静默误处理而是
  退化为更严格的 per-consumer）。note 写明。
- **AddConsumer** 携带 `prefetch: u16`（取自 channel 当前 prefetch_count；0=无限）。
- **Queue 投递限流**：
  - `Consumer` 增加 `prefetch: u16`；`QueueState` 增加 `consumer_unacked: HashMap<consumer_tag, u32>`。
  - `pump`/deliver_to：manual-ack 消费者仅当 `consumer_unacked[tag] < prefetch`（prefetch=0 不限）才投递；
    投递后 `consumer_unacked[tag] += 1`。auto-ack 不跟踪、不限。
  - **Queue 的 unacked 记录补 consumer_tag**（`unacked: HashMap<msg_id, (consumer_tag, QueuedMessage)>`）。
  - `Ack(msg_id)`：查 consumer_tag，`consumer_unacked[tag] -= 1`，移除 unacked，然后 `pump`（释放配额恢复投递）。
- 消息到达 + ack 释放都驱动 `pump`，自然实现限流。

## 3. 文件改动
- `channel.rs`：Confirm.Select 处理；confirm_mode/next_publish_seq/unconfirmed 跟踪；
  publish 分配 seq + 路由带 confirm；Confirmed 处理 → basic.ack；Basic.Qos 处理（存 prefetch）；
  AddConsumer 带 prefetch；新增 ChannelMessage::Confirmed。
- `queue.rs`：Publish 增 confirm 字段；append 后回 Confirmed；Consumer 增 prefetch；
  consumer_unacked 跟踪；deliver_to/pump 限流；Ack 释放配额 + pump；unacked 记 consumer_tag。
- 测试：`tests/messaging.rs` 加 confirm 序列 + prefetch 限流用例；`tests/pika_confirms_qos.py` 冒烟。

## 4. 范围裁剪（诚实标注）
- basic.qos `global=true` per-channel（跨队列信用流控）——接受但退化为 per-consumer，note。
- publisher confirms 的 `multiple=true` 批量、negative confirms（nack/return）、mandatory/basic.return。
- prefetch_size（RabbitMQ 也仅用 count）。

## 5. 验收
- pika：confirm.select → publish persistent → 收到 `basic.ack(delivery_tag=seq)`；
  basic.qos(prefetch=1) → 消费者最多 1 条未 ack（发 2 条只收 1 条，ack 后收第 2 条）。
- 集成测试：confirm 序列 1,2,3 对应 publish；prefetch=1 限流；prefetch=0 不限。
- `cargo test --workspace` 全绿。
