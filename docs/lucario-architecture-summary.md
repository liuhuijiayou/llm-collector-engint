# Lucario 架构图文字说明

本说明配套 [lucario-architecture.drawio](lucario-architecture.drawio)，内容依据 `docs/architecture.html`（更新日期：2026-08-03）整理，不替代现有架构文档。

## 1. 系统定位

Lucario 不直接连接推理引擎。SGLang 通过 ZMQ PUB 产生 KV Cache 事件，`llm-engine-collector` 负责首次消费、补充 `cluster_name` 与 `pod_uid`，再将 typed msgpack envelope 写入 Kafka。Lucario 从 Kafka 间接消费事件，维护进程内 PrefixHash 索引，并把可恢复状态同步到 Redis。

- Kafka 是可重放的持久化输入和恢复事实源。
- Redis 保存 leader lease、KV snapshot 与 sequence cursor，不属于在线查询路径。
- 在线查询读取 Layer D 的进程内完整索引；`MatchPrefix` 已在包内实现，但尚未通过 HTTP 或 gRPC 暴露。

## 2. Leader-only 运行模型

多个 Lucario 副本可以同时启动，但只有取得 Redis `lucario:leader` lease 的副本才会：

1. 从 Redis 恢复 snapshot 和 cursor；
2. 启动固定 Consumer Group 的 Kafka Consumer；
3. 等待所有配置 partition 追平；
4. 打开 HTTP/gRPC active gate 与健康检查 ready 状态。

等待选主、恢复或追平期间，HTTP listener 虽已建立，但 `/healthz` 返回 503，其他 HTTP 请求和 gRPC unary 请求会被 gate 拒绝。运行中失去 lease 时，服务会清除 active/ready 并终止当前进程，由下一任 leader 使用同一 Consumer Group 接续。

## 3. A→F 六层处理链路

| 层 | 模块 | 主要职责 |
| --- | --- | --- |
| A · Kafka Ingress | `pkg/consumer` | 拉取 Kafka record，严格解码 typed envelope，按顶层 type 路由并控制重试、Mark 与 Commit。 |
| B · Decode & Normalize | `pkg/kvevent` | 将透明传输的 payload 解码为 SGLang 原生 `KVEventBatch`。 |
| C · Sequence Cursor | `pkg/cursor` | 按 instance/rank 去重，识别连续序列、gap、stale 与 clear barrier。 |
| D · In-memory Index | `pkg/kvcache` | 原子维护 PrefixHash 正向节点索引和 worker 反向索引，并提供最长连续前缀匹配。 |
| E · Redis Sink | `pkg/kvsink` | 将 staged delta 同步、幂等写入 Redis，业务数据完成后最后写 cursor。 |
| F · Recovery & Ready | `pkg/kvrecover` | leader 启动时恢复 snapshot/cursor，并在 Kafka catch-up 后开放服务。 |

一条可信变更的提交顺序是：`Evaluate → Stage → Redis Flush → Memory Commit → Kafka Commit`。当前所有变更由全局 mutation mutex 串行化；Stage 和 Redis I/O 期间不持有 Cache 读写锁，所以查询继续看到上一份完整提交状态，不会读到半个 batch。

## 4. 一致性与失败处理

系统遵守核心不变量 `C ≤ R`：`C` 是 Kafka Consumer Group 已提交 offset，`R` 是 Redis 已完整持久化的数据水位。只有 Redis Flush 成功后，Kafka offset 才允许提交。

- Redis 临时失败返回 Retry，同一 partition 退避重试，不推进 offset。
- 协议或不可重试数据错误返回 Drop 并提交；部分领域冲突会将对应 rank 标记为 stale。
- 如果进程在 Redis 成功后、Kafka Commit 前退出，新 leader 会重放该事件；cursor 去重和 Redis 幂等写入使重复执行收敛。
- 该方案不是 Kafka、Redis、内存之间的分布式事务，而是在明确失败边界内避免把未持久化增量标记为已消费。

## 5. 外部依赖与服务出口

- Kubernetes API：Discovery 监听多个集群，维护当前推理实例列表。
- Redis：提供全局 leader lease，并保存 KV 节点、worker 反向索引及 cursor，供新 leader 快速恢复。
- HTTP/gRPC：由 active/ready gate 控制对外服务；当前业务查询 API 仍未完整开放。

## 6. 当前主要限制

- `MatchPrefix` 尚未对外暴露为 HTTP `/v1` 或 gRPC RPC。
- Metrics 领域 handler 在该文档口径下仍为空实现。
- leader epoch 仅用于观测，未参与写入 fencing。
- 全局 mutation mutex 限制写入吞吐。
- Redis 节点 Hash 和 worker Set 尚未进一步分片。
- Kafka catch-up 使用消息时间与空闲窗口近似判断，不是精确 high-watermark lag。
