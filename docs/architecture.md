# 架构与运行模型

## 当前数据流

```text
Kubernetes Pods ─→ Discovery ─→ leader 内存实例列表

KV Event ────────→ Kafka Consumer ─→ KV Cache 占位 handler ─→ Ack
Metrics Event ───→ Kafka Consumer ─→ Metrics 占位 handler ──→ Ack

Redis ───────────→ Ping + leader lease
HTTP ────────────→ /healthz + 内嵌前端
```

KV Cache 和 Metrics service 当前不写 Redis，也不维护本地 KV 索引。HTTP `/v1` 业务路由和 gRPC 方法尚未实现。

## Layer E / F 计划

以上是**当前**数据流。按分层设计，KV Cache 路径最终由六层构成：

| Layer | 职责 | 文档 |
| --- | --- | --- |
| A: Kafka Ingress | 从 Kafka 拉取原始消息，保留 topic/partition/offset/header | `pkg/consumer` |
| B: Decode & Normalize | 解码 msgpack payload，统一成标准 `PlacementEvent` | 待补 |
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
| `pkg/leader` | 使用 Redis key `lucario:leader` 获取、续租和释放单 leader lease |
| `pkg/discovery` | 监听多个 Kubernetes 集群中的推理 Pod，维护 leader 本地实例列表 |
| `pkg/consumer` | 校验、分类和并发处理 Kafka 事件，按 partition 顺序标记并批量提交 offset |
| `pkg/kvcache` | KV 事件占位 service；当前对事件返回 `Ack` |
| `pkg/metrics` | Metrics 事件占位 service；当前对事件返回 `Ack` |
| `pkg/api/http` | `/healthz`、leader gate 和内嵌前端 |
| `pkg/api/grpc` | 注册空的 Lucario gRPC service，并拒绝非 leader 请求 |

## Kafka 并发与提交

同一 partition 内，相同事件类型顺序处理，KV 与 Metrics 类型可以并行处理。只有从 partition 队首开始连续完成的事件才会标记 offset，因此后完成的事件不会越过仍在 Retry 的前序事件提交。

每个 partition 最多保留 `kafka_partition_queue_capacity` 条未连续完成的消息。容量满后 Kafka callback 阻塞，直到前序事件完成并标记 offset，或当前 consumer session 被取消。

`Ack` 和 `Drop` 会推进 offset；`Retry` 以 100ms 开始指数退避，最大间隔为 5 秒。标记的 offset 达到配置批次或提交周期后同步提交。

## 生命周期

1. 创建文件日志并加载 Kconf。
2. 启动 HTTP listener；此时 ready 和 active 均为 false。
3. 等待 Redis Ping 成功，然后让候选副本 ready 并竞争 lease。
4. leader 初始化 Kubernetes discovery、领域 service、Kafka consumer 和 KESS gRPC server，再设置 active。
5. 失租时立即清除 active/ready，取消 leader context，并等待 leader 组件停止。
6. 收到 SIGINT/SIGTERM 或 HTTP server 失败时，先清除 active/ready、取消 context，等待 elector 和 leader 清理完成，再关闭 HTTP 与 Redis。
