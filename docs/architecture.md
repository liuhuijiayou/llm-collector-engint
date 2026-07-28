# 架构与运行模型

## 当前数据流

```text
Kubernetes Pods ─→ Discovery ─→ 每个实例的内存实例列表

KV Event ────────→ 每实例 Kafka Consumer ─→ KV Cache 占位 handler
Metrics Event ───→ 每实例 Kafka Consumer ─→ Metrics 占位 handler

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
| `pkg/consumer` | 每个实例使用独立 group，按 partition 同步校验和处理 Kafka 事件，由框架自动提交 offset |
| `pkg/kvcache` | KV 事件占位 service；当前同步接收事件但不执行操作 |
| `pkg/metrics` | Metrics 事件占位 service；当前同步接收事件但不执行操作 |
| `pkg/api/http` | `/healthz`、停机 gate 和内嵌前端 |
| `pkg/api/grpc` | 注册空的 Lucario gRPC service，并在实例退出时拒绝请求 |

## Kafka 处理与提交

Consumer group 由 `KWS_SERVICE_NAME`、`KWS_SERVICE_PAZ`、`KWS_SERVICE_STAGE` 和 Pod 名最后一段组成并转为小写。每个实例使用不同 group，因此都会收到完整事件流。handler 执行时会收到当前 `isLeader` 状态。

同一 partition 内的事件按 Kafka 顺序同步处理；不同 partition 由 consumer group 并发处理。callback 返回后，Kafka 框架自动标记消息并按其默认周期提交 offset。进程在提交前崩溃或发生 rebalance 时可能重复消费，当前项目接受该语义，handler 必须保持幂等。

合法事件会在 callback 内调用对应 handler。非法 JSON、未知类型、缺少必要字段或 handler panic 的事件会记录 topic、partition、offset、payload 大小和 SHA-256 后跳过。应用不重试，handler 不返回处理结果。

## 生命周期

1. 创建文件日志；随后 Kconf、Redis、Kubernetes discovery、Kafka 和 KESS 共用一个 1 分钟启动期限。
2. 启动 HTTP listener；此时 ready 和 active 均为 false。
3. 初始化领域 service，启动 Kafka consumer 与 KESS gRPC server；HTTP listener 已建立且 KESS 首次注册后设置 active 和 ready。后续 KESS 心跳失败只由 SDK 记录，不改变 ready。Kafka 不作为正向 ready 条件，但 consumer 在启动或运行时退出会触发进程退出。
4. 实例独立竞争 Redis lease；elector 发布保守的本地 lease deadline，handler 仅在当前时间早于该 deadline 时收到 `isLeader=true`。
5. 失租时只把 `isLeader` 设为 false，其他组件和健康状态保持不变，然后继续竞选。
6. 收到 SIGINT/SIGTERM 或 HTTP、Kafka、KESS、elector 失败时，立即清除 ready/active/leader；Kafka、KESS、HTTP、elector 和 Discovery 并行停止，KESS 优先 graceful stop，随后关闭 Redis，全部共用一个 10 秒停机期限，超时后强制退出。
