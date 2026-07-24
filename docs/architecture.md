# 架构与运行模型

## 当前数据流

```text
Kubernetes Pods ─→ Discovery ─→ 每个实例的内存实例列表

KV Event ────────→ 每实例 Kafka Consumer ─→ KV Cache 占位 handler ─→ Ack
Metrics Event ───→ 每实例 Kafka Consumer ─→ Metrics 占位 handler ──→ Ack

Redis ───────────→ leader lease
HTTP ────────────→ /healthz + 内嵌前端
```

KV Cache 和 Metrics service 当前不写 Redis，也不维护本地 KV 索引。HTTP `/v1` 业务路由和 gRPC 方法尚未实现。

## 模块

| 模块 | 当前职责 |
| --- | --- |
| `pkg/config` | 从 Kconf 解析运行配置，从环境变量读取 HTTP/gRPC 端口 |
| `pkg/redis` | 创建和关闭 Kedis 客户端 |
| `pkg/leader` | 使用 Redis key `lucario:leader` 维护 Kafka handler 的 leader 状态 |
| `pkg/discovery` | 每个实例监听多个 Kubernetes 集群中的推理 Pod，维护本地实例列表 |
| `pkg/consumer` | 每个实例使用独立 group 校验、分类和并发处理 Kafka 事件，按 partition 顺序标记并批量提交 offset |
| `pkg/kvcache` | KV 事件占位 service；当前对事件返回 `Ack` |
| `pkg/metrics` | Metrics 事件占位 service；当前对事件返回 `Ack` |
| `pkg/api/http` | `/healthz`、停机 gate 和内嵌前端 |
| `pkg/api/grpc` | 注册空的 Lucario gRPC service，并在实例退出时拒绝请求 |

## Kafka 并发与提交

Consumer group 由 `KWS_SERVICE_NAME`、`KWS_SERVICE_PAZ`、`KWS_SERVICE_STAGE` 和 Pod 名最后一段组成并转为小写。每个实例使用不同 group，因此都会收到完整事件流。handler 执行时会收到当前 `isLeader` 状态。

同一 partition 内，相同事件类型顺序处理，KV 与 Metrics 类型可以并行处理。只有从 partition 队首开始连续完成的事件才会标记 offset，因此后完成的事件不会越过仍在 Retry 的前序事件提交。

每个 partition 最多保留 `kafka_partition_queue_capacity` 条未连续完成的消息。容量满后 Kafka callback 阻塞，直到前序事件完成并标记 offset，或当前 consumer session 被取消。

`Ack` 和 `Drop` 会推进 offset；`Retry` 以 100ms 开始指数退避，最大间隔为 5 秒。标记的 offset 达到配置批次或提交周期后同步提交。

## 生命周期

1. 创建文件日志并加载 Kconf。
2. 启动 HTTP listener；此时 ready 和 active 均为 false。
3. 每个实例初始化 Kubernetes discovery 和领域 service，发起 Kafka consumer 与 KESS gRPC server 启动，然后设置 active 和 ready；任一常驻组件启动失败会触发退出。
4. 实例独立竞争 Redis lease；elector 发布保守的本地 lease deadline，handler 仅在当前时间早于该 deadline 时收到 `isLeader=true`。
5. 失租时只把 `isLeader` 设为 false，其他组件和健康状态保持不变，然后继续竞选。
6. 收到 SIGINT/SIGTERM 或 HTTP、Kafka、KESS 失败时，立即清除 ready/active/leader 并停止 Kafka；先给 KESS 最多 10 秒收尾，再等待 consumer 和 elector 关闭并释放 lease，最后给 HTTP 最多 10 秒收尾。
