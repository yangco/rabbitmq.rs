> **已废弃（SUPERSEDED 2026-07）：** 本文档描述的经典队列 SegmentStore 持久化已随经典队列一并移除。Quorum Queue 现为唯一队列类型，持久化由 raft 日志 + 磁盘 SM 承担（`<data>/quorum/<name>/store.json`、`<data>/cluster/`）。本文保留作历史记录。

# rabbitmq.rs P4 设计：持久化 + 重启恢复 + 队列生命周期

- 日期：2026-06-25
- 前置：P3（四种交换机收发）
- 范围：durable 交换机/队列/绑定 + persistent 消息落盘 + 重启恢复 + 分段存储 GC + 队列生命周期清理（P2 评审 C1）

## 1. 目标

durable 队列的 persistent 消息持久化到磁盘，broker 重启后恢复（元数据 + 消息）；
transient 消息不落盘。整段全 ack 时回收段文件。exclusive/auto_delete 队列正确拆除。
真实 pika：发布 persistent → 重启 broker → 消费恢复。

## 2. 存储布局

```
<data_dir>/                      默认 ./data（env RABBITMQ_RS_DATA 覆盖）
  meta.wal                       元数据操作日志（append-only）
  queues/<queue>/
    seg_00000.msg                段文件：消息记录（append-only）
    seg_00000.idx                段索引：每条消息 偏移+状态（定长 17B，可原地改）
    seg_00001.msg / .idx ...
```
单 vhost（`/`）MVP。`MessageStore` 每 durable 队列一个目录。

## 3. 记录格式

- **消息记录**（`.msg`，append-only）：
  `[len:u32 BE][msg_id:u64][props_len:u32][props_bytes][body_len:u32][body_bytes]`
  `props_bytes` 复用 P0 的 `BasicProperties::encode/decode`。
- **索引项**（`.idx`，定长 17B）：
  `[msg_id:u64][offset:u64][state:u8]`，state：0=available / 1=delivered(unacked) / 2=acked。
- **元数据 WAL 记录**（`meta.wal`，append-only）：`[op:u8][...]`，op ∈ {declare_exchange, delete_exchange, declare_queue, delete_queue, bind}。各含 name 长度前缀字段；bind 含 queue/exchange/routing_key/arguments。

## 4. 写入路径（对位 rabbit_msg_store / rabbit_classic_queue_store_v2）

- publish **persistent** 消息（`delivery_mode==2`）到 **durable** 队列：
  append `.msg` 记录 + append `.idx`(state=0)，`fsync`（逐条，对位 per-publish 落盘）。
  当前段满（消息条数达 `SEGMENT_MAX_ENTRIES` 阈值）滚动新段。
- transient 消息（`delivery_mode!=2`）或非 durable 队列：仅内存，不落盘。
- deliver：`.idx` 对应项 state→1（原地改）。ack：state→2。

## 5. GC（已全 ack 段回收）

ack 后若该段全部索引项 state=2 → 删除 `seg_NNNNN.msg` + `seg_NNNNN.idx`。
逐段回收（对位 plan「已全 ack 段回收」）。每段维护 ack 计数避免全扫。
**不做**部分 ack 段回收/死键（RabbitMQ v2 有，留后续）。

## 6. 恢复（启动时）

1. 重放 `meta.wal` → 重建 durable 交换机/队列/绑定；为 durable 队列 spawn Queue actor。
2. 每 durable 队列 `MessageStore::open` 扫描各段（段序），读 `.idx`，
   state≠2（available=0 或 delivered=1）的消息按 段序+偏移 重新入队（state=1 视为 available 重投，对位崩溃重投）。
3. 恢复完成，开始监听。

## 7. BackingQueue trait + Queue actor 集成

```rust
trait BackingQueue: Send {
    fn append(&mut self, msg_id: MsgId, props: &BasicProperties, body: &[u8]) -> io::Result<()>;
    fn mark_delivered(&mut self, msg_id: MsgId) -> io::Result<()>;
    fn mark_acked(&mut self, msg_id: MsgId) -> io::Result<()>;
}
struct SegmentStore { dir, current_seg, seg_ack_counts, ... }  // MessageStore impl
```
Queue actor 持 `backing: Option<Box<dyn BackingQueue>>`（durable 时 Some）。
- Publish：若 `delivery_mode==2` 且 backing=Some → `backing.append`。
- deliver_to：若 backing=Some → `backing.mark_delivered`。
- Ack：若 backing=Some → `backing.mark_acked`（触发可能 GC）。
非 durable / transient：backing=None 或不调用。

durable 元数据在 Channel 的 declare/bind 处理器追加 `meta.wal`（仅 durable 实体；绑定仅当 exchange durable 时记录）。

## 8. 队列生命周期（P2 评审 C1）

- **exclusive** 队列：其声明连接关闭时拆除（删 actor + Broker 注册；非 durable 删目录，durable 保留）。
- **auto_delete** 队列：最后一个 consumer 取消时拆除。
- 共享 durable 队列跨连接保留。
- 连接关闭时 reader 的 `begin_close`：对每个 channel 的 exclusive/auto_delete 队列触发拆除。

## 9. 范围裁剪（留后续）

部分 ack 段回收（死键）、msg_store 跨队列去重、WAL 压缩、queue.unbind 持久化、fsync 批量化、
durable 队列中 transient 消息的细节边界、删除队列的持久化（delete_queue op 记了但 GC 目录留后续细化）。

## 10. 验收

- 声明 durable 交换机+队列+绑定 → 发布 N 条 persistent → 停 broker → 重启 → 消费全部恢复。
- transient 消息不恢复。
- 填满一段并全 ack → 段文件被 GC 删除（目录少一个 seg_*）。
- pika 端到端：publish(persistent) + restart + consume 通过。
- `cargo test --workspace` 全绿。
