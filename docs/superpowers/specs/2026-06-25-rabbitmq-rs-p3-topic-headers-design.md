# P3 设计 + 计划：topic / headers 交换机

- 日期：2026-06-25
- 前置：P2（direct/fanout 收发）
- 范围：topic 交换机（AMQP 模式匹配 `*`/`#`）+ headers 交换机（x-match = all/any，含 all-with-x/any-with-x）

## 1. 设计

P3 主要是**纯路由逻辑**——P2 的 Channel/Broker 已处理路由分发，只需在 `Metadata::route` 补 topic/headers 两个分支，并把消息 headers 表传到路由函数。

### topic 匹配（对位 `rabbit_db_topic_exchange` trie 语义）
routing key 与 binding key 都按 `.` 切词。`*` 匹配恰好一词，`#` 匹配零或多词。递归匹配（标准 AMQP topic 算法）：
```
topic_match(pattern_words, key_words):
  (空, 空) → true
  ("#", rest) → 若 key 空：match(rest, [])；否则 match(rest, key) || match(pattern, key[1:])
  (非空, 空) → false
  ("*" 或首词相等, key[1:]) → match(pattern[1:], key[1:])
  否则 false
```
对位 `rabbit_db_topic_exchange:trie_match_v3` + `trie_match_skip_any_v3`（trie 是大规模绑定优化，MVP 用递归）。

### headers 匹配（对位 `rabbit_exchange_type_headers`）
绑定参数（`arguments` FieldTable）含 `x-match`（longstr，默认 `all`）+ 各匹配项。消息 headers 来自 `BasicProperties.headers`。
- `match(key, val)`: val 为 `void` → 消息 headers 含该 key 即匹配；否则消息 headers 中该 key 的值 == val。
- `all`/`all-with-x`: 所有匹配项 match=true（空表算 true）。
- `any`/`any-with-x`: 至少一项 match=true（空表算 false）。
- `with-x` 变体：参与匹配的键含 `x-` 前缀（普通变体跳过 `x-` 前缀键）。`x-match` 本身恒跳过。
- 对位 `match_all`/`match_any`/`match`/`match_x`。

### 路由 context 传递（用户选定：闭包）
`Metadata::route` 签名不变（返回队列名），但增加一个**带 context 的路由**入口，headers 通过闭包/参数传入：
- `route(&meta, exchange, routing_key)` 保持（direct/fanout/topic 用 routing_key）。
- 新增 `route_with_headers(&meta, exchange, routing_key, headers: &FieldTable)` → Channel 在路由时用消息 headers 调用，headers 分支用 `headers`，其他分支忽略它。
- `Broker.route_actors` 对应增加 `route_actors_with_headers`。

## 2. 文件

- 修改 `rabbit-core/src/metadata.rs`：`route` 补 topic 分支；新增 `route_with_headers`（headers 分支）；加 `topic_match` 辅助。
- 修改 `rabbit-server/src/broker.rs`：`route_actors_with_headers`。
- 修改 `rabbit-server/src/channel.rs`：`route_and_publish` 改用带 headers 的版本（从 `ContentMessage.properties.headers` 取）。
- 测试：`metadata.rs` 加 topic/headers 单元测试；`tests/messaging.rs` 加 topic + headers 集成用例；pika topic 冒烟（可选）。

## 3. 任务（TDD，内联执行）

- **P3-T1 topic 匹配 + 路由**：`topic_match` 纯函数 + `route` topic 分支 + 单元测试（`*`、`#`、`#.#`、空 key、多级、不匹配）。
- **P3-T2 headers 匹配 + 路由**：`route_with_headers` headers 分支 + 单元测试（all/any/void/with-x）。
- **P3-T3 接入 Channel**：`route_and_publish` 用 `route_actors_with_headers`（传消息 headers）。
- **P3-T4 集成测试**：topic 模式路由（`logs.error.*` 等）+ headers 路由（x-match all/any）；可选 pika topic 冒烟。

## 4. 验收
pika/topic：声明 topic 交换机，按 `*`/`#` 绑定，发布不同 routing key，消费者收到正确子集。
headers：x-match all/any 按头部匹配正确投递。`cargo test --workspace` 全绿。
