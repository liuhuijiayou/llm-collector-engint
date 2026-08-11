# Lucario 架构图文字说明

本说明配套 [lucario-architecture.drawio](lucario-architecture.drawio)，内容依据 `docs/architecture.html`（更新日期：2026-08-03）整理，不替代现有架构文档。

## 1. 系统定位

Lucario 不直接连接推理引擎。SGLang 通过 ZMQ PUB 产生 KV Cache 事件，`llm-engine-collector` 负责首次消费、补充 `cluster_name` 与 `pod_uid`，再将 typed msgpack envelope 写入 Kafka。Lucario 从 Kafka 间接消费事件，维护进程内 PrefixHash 索引，并每 10 分钟把完整内存 checkpoint 写入 Redis。

- Kafka 是可重放的持久化输入和恢复事实源。
- Redis 保存 leader lease 与 KV snapshot，不属于在线查询路径；sequence cursor 只驻留内存。
- Layer D 继续维护进程内完整索引；`MatchPrefix` 接口当前固定返回空结果，等待后续重新实现。

## 2. Leader-only 运行模型

多个 Lucario 副本可以同时启动，但只有取得 Redis `lucario:leader` lease 的副本才会：

1. 从 Redis 恢复 snapshot；
2. 启动固定 Consumer Group 的 Kafka Consumer；
3. 使用自动 Mark 与后台周期 Commit 消费消息；
4. 打开 HTTP/gRPC active gate 与健康检查 ready 状态。

等待选主或恢复期间，HTTP listener 虽已建立，但 `/healthz` 返回 503，其他 HTTP 请求和 gRPC unary 请求会被 gate 拒绝。运行中失去 lease 时，服务会清除 active/ready 并终止当前进程，由下一任 leader 使用同一 Consumer Group 接续。

## 3. A→F 六层处理链路

| 层 | 模块 | 主要职责 |
| --- | --- | --- |
| A · Kafka Ingress | `pkg/consumer` | 拉取 Kafka record，严格解码 typed envelope，按顶层 type 路由；成功后自动 Mark/Commit，Retry 阻塞当前 partition。 |
| B · Decode & Normalize | `pkg/kvevent` | 将透明传输的 payload 解码为 SGLang 原生 `KVEventBatch`。 |
| C · Sequence Cursor | `pkg/cursor` | 按 instance/rank 去重；连续序列正常推进，gap 告警后继续应用，保留 stale 与 clear barrier 处理显式数据错误。 |
| D · In-memory Index | `pkg/kvcache` | 原子维护 PrefixHash 正向节点索引和 worker 反向索引；查询算法暂时置空。 |
| E · Periodic Snapshot | `pkg/kvsnapshot` | 每 10 分钟写一代 versioned 全量快照；active 损坏时回退 previous。 |
| F · Recovery | `pkg/kvsnapshot` | leader 启动时 best-effort 恢复最近完整 snapshot；无可用快照时从空内存启动。 |

一条可信变更的提交顺序是：`Evaluate → Validate → Memory Apply → Cursor Commit → Kafka Commit`。整个 batch 在一次内存写锁内按 EventIndex 发布，查询不会读到半个 batch；Redis 完全退出事件热路径。

## 4. 一致性与失败处理

Redis 是 best-effort checkpoint，不再与 Kafka committed offset 建立 `C ≤ R` 水位。崩溃后允许恢复到最近完整 generation；缺失 Store 表现为 false negative，旧 Remove 依赖后续事件或 Clear 收敛，长期泄漏由 WorkerPrefix TTL mark-sweep 兜底回收。

- Redis 快照失败只告警，内存更新与 Kafka 消费继续推进。
- 协议或不可重试数据错误返回 Drop 并提交；部分领域冲突会将对应 rank 标记为 stale。
- 如果进程在两次快照之间退出，新 leader 可能恢复到早于 Kafka committed offset 的近似状态；系统接受暂时的 false negative/幽灵 placement。
- 该方案不是 Kafka、Redis、内存之间的分布式事务，目标是让 Redis 完全退出高压消费热路径。

## 5. 外部依赖与服务出口

- Kubernetes API：Discovery 监听多个集群，维护当前推理实例列表。
- Redis：提供全局 leader lease，并保存分块、校验过的两代完整 KV snapshot。
- HTTP/gRPC：由 active/ready gate 控制对外服务；当前业务查询 API 仍未完整开放。

## 6. 当前主要限制

- `MatchPrefix` 查询算法尚未实现，也未对外暴露为 HTTP `/v1` 或 gRPC RPC。
- Metrics 领域 handler 在该文档口径下仍为空实现。
- 每个 model 的 mutation mutex 会串行化该 model 的写入。
- Placement TTL 已实现为 WorkerPrefix 粒度的后台 mark-sweep，详见 consistency.md 第 7 节。
