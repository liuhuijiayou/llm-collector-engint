# 架构与运行模型

## 当前数据流

```text
Kubernetes Pods ─→ Discovery ─→ 每个实例的内存实例列表

KV Event ────────→ 每实例 Kafka Consumer ─→ KV Cache handler（Layer B→C→D）
Metrics Event ───→ 每实例 Kafka Consumer ─→ Metrics 占位 handler（暂无生产端产出）

Redis ───────────→ leader lease
HTTP ────────────→ /healthz + 内嵌前端
```

KV Cache service 已实现 Layer B→C→D：解码领域批次、用 Sequence Cursor 判定可信度、应用到内存分片缓存；当前仍不写 Redis（Layer E 待补）。Metrics service 为占位空实现。HTTP `/v1` 业务路由和 gRPC 方法尚未实现。

## Layer E / F 计划

以上是**当前**数据流。按分层设计，KV Cache 路径最终由六层构成：

| Layer | 职责 | 文档 |
| --- | --- | --- |
| A: Kafka Ingress | 从 Kafka 拉取原始消息，解码 msgpack 传输信封并按 `Topic` 路由 | `pkg/consumer`、`pkg/consumer/events` |
| B: Decode & Normalize | 从信封 `Payload` 再解一层 msgpack，得到 SGLang 原生 `KVEventBatch` | `pkg/kvevent` |
| C: Sequence Cursor | 基于 `engine_seq` 去重、顺序判断、gap 识别与 barrier 处理 | `pkg/cursor` |
| D: Sharded Apply Workers | 将可信事件应用到内存 HashCache，维护正反向索引 | [layer-d-sharded-apply-workers.md](layer-d-sharded-apply-workers.md) |
| **E: Redis Sink** | **异步批量把内存账本变更写入 Redis，作为 snapshot / WAL** | [layer-e-redis-sink.md](layer-e-redis-sink.md) |
| **F: Recovery & Observation** | **启动时从 Redis 恢复并追 Kafka 补齐，同时暴露 ready/lag/gap/stale/redis_ack 指标** | [layer-f-recovery-observation.md](layer-f-recovery-observation.md) |

Redis 接入规范复用 [redis-usage.md](redis-usage.md) 中 meta-manager 已跑通的 kedis 范式。

## 模块

| 模块 | 当前职责 |
| --- | --- |
| `pkg/config` | 从 Kconf 解析运行配置，从环境变量读取 HTTP/gRPC 端口 |
| `pkg/redis` | 创建和关闭 Kedis 客户端 |
| `pkg/leader` | 使用 Redis key `lucario:leader` 维护 Kafka handler 的 leader 状态 |
| `pkg/discovery` | 每个实例监听多个 Kubernetes 集群中的推理 Pod，维护本地实例列表 |
| `pkg/consumer` | 每个实例使用独立 group，按 partition 同步校验和处理 Kafka 事件，由框架自动提交 offset；`Retry` 结论在 `Dispatch` 内有界退避重试 |
| `pkg/consumer/events` | Layer A msgpack 传输信封定义、解码、校验与处理路由判别 |
| `pkg/kvevent` | Layer B 领域事件契约与 `KVEventBatch` 解码 |
| `pkg/cursor` | Layer C Sequence Cursor：去重、gap 识别、clear barrier 与 stale 状态机 |
| `pkg/kvcache` | KV 事件 service，编排 Layer B→C→D 并维护内存分片缓存与前缀匹配查询 |
| `pkg/metrics` | Metrics 事件占位 service；当前同步接收事件但不执行操作 |
| `pkg/api/http` | `/healthz`、停机 gate 和内嵌前端 |
| `pkg/api/grpc` | 注册空的 Lucario gRPC service，并在实例退出时拒绝请求 |

## Kafka 处理与提交

Consumer group 由 `KWS_SERVICE_NAME`、`KWS_SERVICE_PAZ`、`KWS_SERVICE_STAGE` 和 Pod 名最后一段组成并转为小写。每个实例使用不同 group，因此都会收到完整事件流。handler 执行时会收到当前 `isLeader` 状态。

同一 partition 内的事件按 Kafka 顺序同步处理；不同 partition 由 consumer group 并发处理。callback 返回后，Kafka 框架自动标记消息并按其默认周期提交 offset。进程在提交前崩溃或发生 rebalance 时可能重复消费，当前项目接受该语义，handler 必须保持幂等。

合法事件会在 callback 内调用对应 handler。每条 Kafka record value 是 Layer A 的 msgpack 传输信封 `events.KafkaKVEventMessage`；由于信封不带类型判别字段，处理路由依据其 `Topic`（ZMQ 主题过滤器）判定，空值与 `kv` 都归为 KV 事件。

handler 返回 `events.Result`，其 `Disposition` 决定后续动作：

- `Ack`：处理成功，callback 直接返回。
- `Retry`：在 `Dispatch` 内以 100ms 起始、5s 上限的指数退避重试，最多 6 次。因框架自动提交 offset，重试期间会阻塞该 partition 的后续消息，故必须有界；重试耗尽后按丢弃处理。consumer 关闭时立即中止等待中的重试。
- `Drop`：不可重试的协议/数据错误，直接丢弃。

msgpack 解码失败、传输层校验不通过、未知 disposition、重试耗尽或 handler panic 的事件，都会记录 topic、partition、offset、payload 大小和 SHA-256 后跳过。

## 生命周期

1. 创建文件日志；随后 Kconf、Redis、Kubernetes discovery、Kafka 和 KESS 共用一个 1 分钟启动期限。
2. 启动 HTTP listener；此时 ready 和 active 均为 false。
3. 初始化领域 service，启动 Kafka consumer 与 KESS gRPC server；HTTP listener 已建立且 KESS 首次注册后设置 active 和 ready。后续 KESS 心跳失败只由 SDK 记录，不改变 ready。Kafka 不作为正向 ready 条件，但 consumer 在启动或运行时退出会触发进程退出。
4. 实例独立竞争 Redis lease；elector 发布保守的本地 lease deadline，handler 仅在当前时间早于该 deadline 时收到 `isLeader=true`。
5. 失租时只把 `isLeader` 设为 false，其他组件和健康状态保持不变，然后继续竞选。
6. 收到 SIGINT/SIGTERM 或 HTTP、Kafka、KESS、elector 失败时，立即清除 ready/active/leader；Kafka、KESS、HTTP、elector 和 Discovery 并行停止，KESS 优先 graceful stop，随后关闭 Redis，全部共用一个 10 秒停机期限，超时后强制退出。
