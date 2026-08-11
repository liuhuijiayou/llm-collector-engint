# Lucario 总体架构与运行模型

本文描述当前代码已经实现的总体架构。各层的协议、存储和一致性细节见文末专题文档。

## 1. 系统定位与当前边界

Lucario **不直接连接推理引擎**。SGLang 推理引擎先通过 ZMQ PUB 产生 KV Cache 事件；上游项目 `llm-engine-collector` 通过 ZMQ SUB 首次消费三帧消息，补充实例元数据并生产到 Kafka；Lucario 再从 Kafka 间接消费所需事件，维护可按累计 `PrefixHash` 查询的内存索引，并周期性把完整 checkpoint 写入 Redis。

当前实现状态：

- Lucario 内部的 KV Cache Layer A→F 已接入主启动流程，包括事件解码、序列校验、内存索引、周期性 Redis 快照和启动恢复。
- Kubernetes Discovery 已实现，维护本进程的推理实例列表。
- `MatchPrefix` 接口仍保留，但算法已暂时置空并固定返回空结果，等待后续重新设计。
- HTTP 提供 `/healthz`、EngineMetrics 历史查询和内嵌前端。
- gRPC 提供模型当前 EngineMetrics 查询。
- collector 生产的 `engine_metrics` typed envelope 使用 `{cluster_name,pod_uid}` 匹配 Discovery；Leader 保存当前快照并写入 Redis 历史。

对 Lucario 而言，Kafka 是可重放的持久化输入和恢复事实源（source of truth）；事件的原始生产者是推理引擎，Kafka 记录由 `llm-engine-collector` 生产。Redis 是 Lucario 自用的恢复 snapshot，不在在线查询路径上，也不面向其他项目提供数据。

上游 collector 的职责边界：

- 通过 Kubernetes 服务发现识别引擎实例和各 DP rank 的 KV Event ZMQ endpoint；
- 按 `(InstanceName, DPRank)` 建立 ZMQ SUB，接收 `[topic, sequence, payload]` 三帧消息；
- 只解析帧结构和 8 字节大端序 `sequence`，不解码或修改 SGLang 原生 `KVEventBatch` payload；
- 附加 `cluster_name` 与 `pod_uid`；Kafka SDK 按 `pod_uid` 选择 partition，保证同一 Pod 的消息进入同一 partition；
- 在实例退出、重启、配置变化或消息超限等场景合成 `AllBlocksCleared` 清理事件。

## 2. 总体拓扑

```text
SGLang Inference Engine
  └── ZMQ PUB: [topic, sequence, payload]
        │
        ▼
llm-engine-collector
  ├── ZMQ SUB 首次消费
  ├── 附加 cluster_name / pod_uid，保留原始 payload
  └── Kafka Producer（按 pod_uid 选择 partition）
        │
        ▼
Kafka KV Events ────────────────► Lucario 当前 leader
                                    │
Kubernetes API ──► Discovery ──────┤

Redis ──► leader lease ────────────┤
Redis ◄─► snapshot + cursor ───────┤
                                    ├──► A Kafka 信封解码与路由
                                    │    B KVEventBatch 解码
                                    │    C Sequence Cursor
                                    │    D 内存 PrefixHash 索引
                                    │    E Redis Sink（同步持久化）
                                    │    F Kafka Catch-Up / Ready Gate
                                    ├──► HTTP : /healthz + Metrics 历史 + 内嵌前端
                                    └──► KESS gRPC : 当前 Metrics

在线 MatchPrefix ─────────────────► 当前返回空结果（待重新实现）
```

只有取得 `lucario:leader` lease 的进程才会恢复 snapshot、启动 Kafka Consumer 并最终对外激活。Consumer group 固定为 `${KWS_SERVICE_NAME}-${KWS_SERVICE_PAZ}-${KWS_SERVICE_STAGE}-kv-leader` 的小写形式，不包含 Pod 名，因此接任 leader 能从同一 group 的已提交 offset 继续。等待选主期间 HTTP listener 已建立，但 `/healthz` 返回 `503`，其他 HTTP 请求和所有 gRPC unary 请求被 active gate 拒绝。

## 3. KV Cache 六层数据链路

| Layer | 包 | 当前职责 |
| --- | --- | --- |
| A: Kafka Ingress | `pkg/consumer`、`pkg/consumer/events` | 从 collector 写入的 Kafka topic 拉取 record；严格解码 typed msgpack 信封，按顶层 `type` 路由，并将 cluster/pod 身份归一化为内部 `InstanceName` |
| B: Decode & Normalize | `pkg/kvevent` | 从信封 `Payload` 再解一层 msgpack，得到 SGLang 原生 `KVEventBatch` |
| C: Sequence Cursor | `pkg/cursor` | 按 `(InstanceName, AttnDPRank)` 去重、判断连续性、识别 gap、stale 和 clear barrier |
| D: In-memory Index | `pkg/kvcache` | 原子维护 PrefixHash 正向节点索引和 worker 反向索引；查询暂时置空 |
| E: Periodic Snapshot | `pkg/kvsnapshot` | 每 10 分钟生成 versioned 全量 checkpoint，保留 active 与 previous 两代 |
| F: Snapshot Recovery | `pkg/kvsnapshot` | leader 启动时恢复最近一代完整 checkpoint；无可用快照时从空 Cache 启动 |

### 3.1 事件与游标语义

引擎到 collector 的原始消息与用户提供的协议示例一致：

```text
SGLang ZMQ multipart
├── frame[0] topic
├── frame[1] sequence（8 字节大端 uint64）
└── frame[2] payload（原生 msgpack KVEventBatch）
```

collector 把三帧整理为 typed KV event：`{type:"kv", event:{cluster_name,pod_uid,topic,sequence,payload}}`。Layer A 将 `(cluster_name,pod_uid)` 编码成下游沿用的内部 `InstanceName`；其中 `payload` 仍不透明透传，由 Layer B 解码为 `KVEventBatch(ts, events, attn_dp_rank)`，再得到 `BlockStored`、`BlockRemoved` 或 `AllBlocksCleared`。

### 3.2 Kafka typed envelope

Lucario Layer A 只接受包含完整 `type/event` 的 typed envelope：

```text
KafkaKVEnvelope{type: "kv", event: {cluster_name,pod_uid,topic,sequence,payload}}
KafkaKVEnvelope{type: "engine_metrics", event: {...}}
```

`events.DecodeMessage` 严格校验 `type/event` 外层：`type="kv"` 解出内层 KV event 并规范化实例身份；`type="engine_metrics"` 保留内层 event 的原始 msgpack 并路由到 Metrics handler。Kafka 路由只由顶层 `type` 决定，透传的 ZMQ `Topic` 不参与分派；缺少外层字段、未知 type 或损坏 MsgPack 按不可重试协议错误 `Drop`。历史 typed KV 的 `event.instance_name` 暂时仍可被 Layer A 接受，但无 `type/event` 的历史扁平格式已废弃。

每个 `(InstanceName, AttnDPRank)` 有独立游标，状态为：

- `uninitialized`：尚无已提交起点；第一条普通非零增量会报告 gap，但仍作为 best-effort 基线应用。
- `healthy`：连续序号正常应用；向前 gap 告警后仍应用并跳到当前序号；旧序号视为重复并忽略。
- `stale`：忽略普通增量，直到收到单独成批的 `AllBlocksCleared`。

`AllBlocksCleared` 必须是 batch 中唯一事件。它是可信重置屏障，可从任意状态清空该 rank 并重新建立 healthy cursor。`sequence=0` 是不参与连续序列的合成事件：可以修改数据，但不推进游标。

### 3.3 写入事务边界

一条合法变更按以下顺序执行：

```text
Kafka Decode / Validate
  → 投递 InstanceName Actor
  → Kafka callback 正常返回
  → 框架 Mark + 后台周期 Commit
  → Actor 内 Layer C Evaluate
  → WorkerKey 事务锁
  → workerHashes 分片锁
  → PrefixHash 分片锁（升序获取）
  → Layer D Validate + Apply/Clear
  → Layer C Commit Cursor
```

`pkg/kvcache.Service` 通过 WorkerKey 条带锁保持单流事务顺序；正向索引按
PrefixHash 分片，反向索引按 WorkerKey 分片，不同 Worker 修改不相交 shard 时
可以并行。Redis 不在事件路径上；读取多个 shard 时按编号加锁，因此只会看到
一个 batch 应用前或应用后的完整内存状态。

临时内存处理失败返回 `Retry`，Consumer 对同一 partition 指数退避并持续重试，不提交 offset。周期快照失败只告警，不影响事件处理。协议错误、非法领域数据等不可重试问题返回 `Drop` 并提交 offset；parent 冲突等错误还会把对应流标记为 stale。handler panic 和未知 disposition 不提交 offset。

## 4. 一致性模型

Consumer 使用框架自动 Mark 与后台周期 Commit，不再逐消息同步提交。Redis 是近似 checkpoint，不再保证与 Kafka committed offset 的精确水位关系。正式内存以 batch 为单位原子可见；sequence gap 会记录缺失范围但仍应用当前及后续独立 placement 事件。崩溃恢复可能缺少最近 Store，或短暂恢复已经 Remove 的 placement，后续由 placement 粒度 TTL 收敛。

失租竞态有两道门控：handler 应用内存前检查 lease，Ack/Drop 准备提交 Kafka 前 Consumer 再次检查 lease。运行中一旦收到失租通知，主流程清除 active/ready 并退出；下一任 leader 使用相同 group 从已提交 offset 接续。

详细边界见 [consistency.md](consistency.md)。

## 5. Redis 数据模型

Redis key 使用 `redis_sink_prefix` 加业务前缀，主要结构如下：

| Key | 类型 | 用途 |
| --- | --- | --- |
| `{prefix}kv:full-snapshot:pointer` | MsgPack String | 单 Key 保存当前与上一代 generation ID，供原子发布和损坏回退 |
| `{prefix}kv:full-snapshot:gen:{id}:manifest` | String | 版本、分块数、长度和 SHA-256 |
| `{prefix}kv:full-snapshot:gen:{id}:chunk:{n}` | String | MsgPack 全量快照分块 |
| `lucario:leader` | String + TTL | 全局 leader lease；不受 `redis_sink_prefix` 影响 |

快照以 MsgPack payload 分块保存，manifest 带 SHA-256；pointer 使用单 Key Lua CAS
发布，active 损坏时回退 previous。旧版 active/previous 双 Key 会在首次成功保存时
自动迁移。恢复从唯一 placement 列表重建正反向索引。

更多编码和幂等写入细节见 [layer-e-redis-sink.md](layer-e-redis-sink.md)，恢复细节见 [layer-f-recovery-observation.md](layer-f-recovery-observation.md)。

## 6. 启动、就绪与停机

### 6.1 启动顺序

1. 初始化文件日志，并创建 1 分钟总启动期限。
2. 加载 Kconf，创建 Redis client、HTTP listener、leader elector 和 Kubernetes Discovery。
3. 创建 KV Cache、Metrics、Kafka Consumer 和 KESS gRPC server，但此时 API 仍 inactive/not-ready。
4. 竞争 Redis leader lease；未在启动期限内获得 lease 则启动失败。
5. 获得 lease 后，在 Kafka 启动前尝试恢复最近完整 snapshot；Redis 不可用时允许空 Cache 启动。
6. 启动 10 分钟周期快照任务和稳定 group 的 Kafka Consumer。
7. 启动并注册 KESS gRPC server，然后打开 gRPC active、HTTP active 和 `/healthz` ready。

### 6.2 运行与失败

- HTTP、Kafka Consumer、KESS、leader elector 任一异常退出都会终止进程。
- leader lease 在启动恢复或正常服务阶段丢失都会终止当前进程。
- Kafka 故障按 Consumer 机制重试。Redis 快照失败只告警，不阻塞 partition；下个周期重新尝试。
- KESS 首次启动成功是服务激活前置条件；当前代码没有在后续心跳层面修改 ready 的额外逻辑。

### 6.3 停机顺序

收到 SIGINT/SIGTERM 或核心组件失败后，立即清除 HTTP ready/active、gRPC active 和本地 leader deadline；随后在同一个 10 秒期限内并行停止 HTTP、Kafka、KESS、elector 和 Discovery。退出前在 2 秒子期限内 best-effort 保存一次完整快照，最后关闭 Redis client。

## 7. 模块职责

| 模块 | 当前职责 |
| --- | --- |
| `cmd/lucario` | 依赖装配、leader-only 启动、快照恢复、生命周期与停机协调 |
| `pkg/config` | Kconf 和端口配置解析，Layer E/F 默认值与危险组合校验 |
| `pkg/redis` | 创建和关闭 Kedis client |
| `pkg/leader` | 使用 Redis TTL key 获取、续租和释放 leader lease，发布保守本地 deadline |
| `pkg/discovery` | 监听多个 Kubernetes 集群中的推理 Pod，维护本地实例索引 |
| `pkg/consumer` | Kafka 消费、partition 内顺序重试、自动 Mark/Commit 与 leader 门控 |
| `pkg/consumer/events` | Layer A 传输信封、校验与路由 |
| `pkg/kvevent` | Layer B KV 领域协议与 msgpack 解码 |
| `pkg/cursor` | Layer C per-rank sequence 状态机 |
| `pkg/kvcache` | Layer D 内存账本、原子 apply/clear、全量导出/恢复、WorkerPrefix TTL 兜底回收；查询接口暂时返回空结果 |
| `pkg/kvsnapshot` | 周期性版本化 Redis 全量快照、双 generation 回退 |
| `pkg/kvsink`、`pkg/kvrecover` | 未接入主流程的旧增量持久化兼容代码 |
| `pkg/metrics` | Metrics 事件占位 handler |
| `pkg/api/http` | `/healthz`、active gate 和内嵌前端 |
| `pkg/api/grpc` | 空 LucarioService 注册和 active unary interceptor |

## 8. 关键运行配置

除原有 KESS、Kafka、Redis、lease 和 Discovery 配置外，当前关键配置包括：

| 配置 | 含义 | 默认行为 |
| --- | --- | --- |
| `kafka_partition_count` | 旧 catch-up 配置兼容字段 | 可省略，当前不再使用 |
| `redis_sink_enabled` | 启用周期性快照写入（兼容旧配置名） | 未配置时开启 |
| `recovery_enabled` | 启动时加载完整快照 | 未配置时开启 |
| `redis_sink_prefix` | KV snapshot key 环境隔离前缀 | 空串 |
| `redis_snapshot_interval_seconds` | 完整快照周期 | 10 分钟 |
| `redis_snapshot_generation_ttl_seconds` | generation 数据兜底回收周期 | 24 小时，必须长于快照周期 |
| `recovery_timeout_seconds` | 近似恢复启动预算；超时后空 Cache 启动 | 5 秒 |
| `kv_prefix_ttl_enabled` | 启用 WorkerPrefix TTL 兜底回收 | 未配置时开启 |
| `kv_prefix_ttl_seconds` | 单个 WorkerPrefix 无刷新时的最长存活时间 | 24 小时 |
| `kv_ttl_sweep_interval_seconds` | 后台 mark-sweep 周期 | 1 小时，必须短于 TTL |

配置禁止“开启 Sink、关闭 Recovery”的组合，避免进程从空内存开始并覆盖已有 snapshot。两层可同时显式关闭，用于保留无持久化的旧行为。

## 9. 当前限制与后续方向

- `MatchPrefix` 查询算法暂未实现，接口固定返回空结果，也尚未通过 HTTP/gRPC 暴露。
- Metrics service 仍为空实现。
- Layer A 严格接受 collector typed envelope，并保留历史 typed KV 的 `instance_name` 兼容；后续协议变更仍需用跨仓库契约测试保持一致。
- 热门 PrefixHash 仍会形成必要的 shard 竞争；需要用真实共享前缀比例持续校准 shard 数量。
- 完整快照会产生 O(placement 数) 的复制与编码成本；快照重叠时直接跳过本轮。
- WorkerPrefix TTL 已实现为后台 mark-sweep（默认 24 小时 TTL、1 小时周期），只兜底回收内存，不做读侧过滤；TTL 窗口内由 gap 丢失 Remove 产生的幽灵 placement 仍只能等待后续事件或 Clear 收敛。
- Worker 级清理尚未实现：Pod 销毁后 `WorkerState` 与 `ModelCache` 仍驻留 `sync.Map`。正常路径由 collector 合成的 `AllBlocksCleared` 覆盖，残留由 PrefixHash 级 TTL 兜底。

## 10. 专题文档

- [Kafka 事件契约](kafka-events.md)
- [Layer A / B 消息解码说明](layer-a-b-kafka-decode.html)
- [Layer D：内存 Apply 与索引](layer-d-sharded-apply-workers.md)
- [Layer E：周期性 Redis Snapshot](layer-e-redis-sink.md)
- [Layer F：恢复与观测](layer-f-recovery-observation.md)
- [一致性模型](consistency.md)
- [存储状态](storage.md)
- [HTTP 与 gRPC 接口](api.md)
- [Redis 接入规范](redis-usage.md)
- [前端开发与调试](frontend.md)
