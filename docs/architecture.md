# Lucario 总体架构与运行模型

本文描述当前代码已经实现的总体架构。各层的协议、存储和一致性细节见文末专题文档。

## 1. 系统定位与当前边界

Lucario **不直接连接推理引擎**。SGLang 推理引擎先通过 ZMQ PUB 产生 KV Cache 事件；上游项目 `llm-engine-collector` 通过 ZMQ SUB 首次消费三帧消息，补充实例元数据并生产到 Kafka；Lucario 再从 Kafka 间接消费所需事件，维护可按累计 `PrefixHash` 查询的内存索引，并把索引变更同步持久化到 Redis，以便 leader 重启或切换后快速恢复。

当前实现状态：

- Lucario 内部的 KV Cache Layer A→F 已接入主启动流程，包括事件解码、序列校验、内存索引、Redis Sink、启动恢复和 Kafka 追平。
- Kubernetes Discovery 已实现，维护本进程的推理实例列表。
- `MatchPrefix` 内存查询能力已在 `pkg/kvcache` 实现，但尚未通过 HTTP 或 gRPC 对外暴露。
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

在线 MatchPrefix ─────────────────► Layer D 内存索引（当前仅包内能力）
```

只有取得 `lucario:leader` lease 的进程才会恢复 snapshot、启动 Kafka Consumer 并最终对外激活。Consumer group 固定为 `${KWS_SERVICE_NAME}-${KWS_SERVICE_PAZ}-${KWS_SERVICE_STAGE}-kv-leader` 的小写形式，不包含 Pod 名，因此接任 leader 能从同一 group 的已提交 offset 继续。等待选主期间 HTTP listener 已建立，但 `/healthz` 返回 `503`，其他 HTTP 请求和所有 gRPC unary 请求被 active gate 拒绝。

## 3. KV Cache 六层数据链路

| Layer | 包 | 当前职责 |
| --- | --- | --- |
| A: Kafka Ingress | `pkg/consumer`、`pkg/consumer/events` | 从 collector 写入的 Kafka topic 拉取 record；严格解码 typed msgpack 信封，按顶层 `type` 路由，并将 cluster/pod 身份归一化为内部 `InstanceName` |
| B: Decode & Normalize | `pkg/kvevent` | 从信封 `Payload` 再解一层 msgpack，得到 SGLang 原生 `KVEventBatch` |
| C: Sequence Cursor | `pkg/cursor` | 按 `(InstanceName, AttnDPRank)` 去重、判断连续性、识别 gap、stale 和 clear barrier |
| D: In-memory Index | `pkg/kvcache` | 原子维护 PrefixHash 正向节点索引和 worker 反向索引，提供最长连续前缀匹配 |
| E: Redis Sink | `pkg/kvsink` | 将 staged delta 同步、幂等地写入 Redis；业务数据成功后才写 cursor 完成标记 |
| F: Recovery & Ready | `pkg/kvrecover` | leader 启动时恢复 snapshot/cursor，等待所有 Kafka partition 追平后开放服务 |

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

- `uninitialized`：没有可信起点，普通非零增量会触发 gap 并进入 `stale`。
- `healthy`：只接受 `LastSequence + 1`；旧序号视为重复并忽略。
- `stale`：忽略普通增量，直到收到单独成批的 `AllBlocksCleared`。

`AllBlocksCleared` 必须是 batch 中唯一事件。它是可信重置屏障，可从任意状态清空该 rank 并重新建立 healthy cursor。`sequence=0` 是不参与连续序列的合成事件：可以修改数据，但不推进游标。

### 3.3 写入事务边界

一条可信的变更按以下顺序执行：

```text
Layer C Evaluate
  → Layer D Stage（计算净 StagedDelta，不修改正式内存）
  → Layer E Redis Flush
      1. pipeline 写业务 Hash/Set
      2. 回收空节点
      3. 单独写 cursor 作为完成标记
  → Layer D Apply/Clear（提交正式内存）
  → Layer C Commit Cursor
  → Handler Ack
  → Kafka Mark + 同步 Commit
```

`pkg/kvcache.Service` 的 `mutationMu` 当前把所有变更链路串行化。Stage 与 Redis I/O 期间不持有 Cache 的读写锁，因此查询仍可读取上一份完整提交的状态；查询不会看到半个 batch。

Redis Flush 或临时处理失败返回 `Retry`，Consumer 对同一 partition 指数退避并持续重试，不提交 offset。协议错误、非法领域数据等不可重试问题返回 `Drop` 并提交 offset；parent 冲突等错误还会把对应流标记为 stale。handler panic 和未知 disposition 不提交 offset。

## 4. 一致性模型

Consumer 启用 `ManualCommit + ManualMark`。定义：

- `C`：consumer group 已提交的 Kafka offset；
- `R`：Redis 已完整持久化的数据水位。

系统通过“先 Redis、后 Kafka Commit”维持核心不变量 `C ≤ R`。进程若在 Redis 成功后、Kafka Commit 前退出，新 leader 会重放该事件；Redis 命令和 Layer C 去重均按可重复执行设计。

这不是 Kafka、Redis 和内存之间的分布式事务。当前保证的是：

- 未持久化的可重试增量不会推进 Kafka offset；
- 正式内存只暴露已成功持久化的 batch；
- Redis 部分写入可由整批幂等重试收敛；
- sequence gap 会失败安全地将单个 rank 标记为 stale，而不是继续应用不可信增量。

失租竞态有两道门控：handler Flush 前检查 lease，Ack/Drop 准备提交 Kafka 前 Consumer 再次检查 lease。运行中一旦收到失租通知，主流程清除 active/ready 并退出；下一任 leader 使用相同 group 从已提交 offset 接续。

详细边界见 [consistency.md](consistency.md)。

## 5. Redis 数据模型

Redis key 使用 `redis_sink_prefix` 加业务前缀，主要结构如下：

| Key | 类型 | 用途 |
| --- | --- | --- |
| `{prefix}kv:node:{hash}` | Hash | PrefixNode；`__parent` 保存父 hash，其余 field 保存 placement |
| `{prefix}kv:worker:{instance}:{rank}` | Set | worker 拥有的 hash，兼作节点枚举反向索引 |
| `{prefix}kv:workers` | Set | 当前仍有 placement 的 worker 注册表 |
| `{prefix}kv:cursor:{instance}:{rank}` | String | `state|sequence`，带 TTL |
| `{prefix}kv:cursor-workers` | ZSet | cursor worker 注册表；score 为过期时间，保证 clear 后仍能枚举 cursor |
| `{prefix}kv:leader:epoch` | String | 预留的 leader epoch 观测 key，当前不做 fencing |
| `lucario:leader` | String + TTL | 全局 leader lease；不受 `redis_sink_prefix` 影响 |

Layer F 不使用全库 `SCAN`：它从 `kv:workers` 和未过期的 `kv:cursor-workers` 枚举 worker，通过 `SSCAN` 读取 worker→hash 反向索引，再以 pipeline `HGETALL` 加载节点。加载后会校验并在内存中修复正反向索引不一致，但不反写 Redis。

更多编码和幂等写入细节见 [layer-e-redis-sink.md](layer-e-redis-sink.md)，恢复细节见 [layer-f-recovery-observation.md](layer-f-recovery-observation.md)。

## 6. 启动、就绪与停机

### 6.1 启动顺序

1. 初始化文件日志，并创建 1 分钟总启动期限。
2. 加载 Kconf，创建 Redis client、HTTP listener、leader elector 和 Kubernetes Discovery。
3. 创建 KV Cache、Metrics、Kafka Consumer 和 KESS gRPC server，但此时 API 仍 inactive/not-ready。
4. 竞争 Redis leader lease；未在启动期限内获得 lease 则启动失败。
5. 获得 lease 后，在 Kafka 启动前从 Redis 恢复 Layer D snapshot 和 Layer C cursor。
6. 注入 Redis Sink，启动稳定 group 的 Kafka Consumer。
7. 启动并注册 KESS gRPC server；等待 Kafka catch-up。期间 HTTP/KESS 保持不可用。
8. 所有配置 partition 满足新鲜消息水位或 idle 窗口后，Recovery 进入 `ready`，再同时打开 gRPC active、HTTP active 和 `/healthz` ready。

Catch-up 不使用 offset lag，因为底层 Kafka 封装不暴露 high watermark。每个 partition 在消息已处理且 Kafka 已提交后更新进度；判定条件是消息时间足够新，或连续达到 idle 窗口且没有 in-flight 消息。空 partition 经过完整 idle 窗口也视为追平。

### 6.2 运行与失败

- HTTP、Kafka Consumer、KESS、leader elector 任一异常退出都会终止进程。
- leader lease 在启动恢复、catch-up 或正常服务阶段丢失都会终止当前进程。
- Kafka 或 Redis 暂时故障可在消息处理路径中通过分层重试吸收；长期不恢复会阻塞对应 partition，而不是越过失败消息。
- KESS 首次启动成功是服务激活前置条件；当前代码没有在后续心跳层面修改 ready 的额外逻辑。

### 6.3 停机顺序

收到 SIGINT/SIGTERM 或核心组件失败后，立即清除 HTTP ready/active、gRPC active 和本地 leader deadline；随后在同一个 10 秒期限内并行停止 HTTP、Kafka、KESS、elector 和 Discovery。KESS 优先 graceful stop，必要时强制停止；最后关闭 Redis client。

## 7. 模块职责

| 模块 | 当前职责 |
| --- | --- |
| `cmd/lucario` | 依赖装配、leader-only 启动、恢复/追平 gate、生命周期与停机协调 |
| `pkg/config` | Kconf 和端口配置解析，Layer E/F 默认值与危险组合校验 |
| `pkg/redis` | 创建和关闭 Kedis client |
| `pkg/leader` | 使用 Redis TTL key 获取、续租和释放 leader lease，发布保守本地 deadline |
| `pkg/discovery` | 监听多个 Kubernetes 集群中的推理 Pod，维护本地实例索引 |
| `pkg/consumer` | Kafka 消费、partition 内顺序处理、重试、显式 mark/commit 和 catch-up 进度 |
| `pkg/consumer/events` | Layer A 传输信封、校验与路由 |
| `pkg/kvevent` | Layer B KV 领域协议与 msgpack 解码 |
| `pkg/cursor` | Layer C per-rank sequence 状态机 |
| `pkg/kvcache` | Layer D 内存账本、staging、原子 apply/clear 和前缀匹配 |
| `pkg/kvsink` | Layer E Redis schema、同步幂等写入、重试与内部指标 |
| `pkg/kvrecover` | Layer F snapshot loader、一致性修复、catch-up 协调器 |
| `pkg/metrics` | Metrics 事件占位 handler |
| `pkg/api/http` | `/healthz`、active gate 和内嵌前端 |
| `pkg/api/grpc` | 空 LucarioService 注册和 active unary interceptor |

## 8. 关键运行配置

除原有 KESS、Kafka、Redis、lease 和 Discovery 配置外，当前关键配置包括：

| 配置 | 含义 | 默认行为 |
| --- | --- | --- |
| `kafka_partition_count` | Catch-up 期望检查的 partition 数 | 必填且必须为正数 |
| `redis_sink_enabled` | 启用 Layer E | 未配置时开启 |
| `recovery_enabled` | 启用 Layer F snapshot 恢复 | 未配置时开启 |
| `redis_sink_prefix` | KV snapshot key 环境隔离前缀 | 空串 |
| `redis_sink_shards` | Sink worker 锁分片数 | 8 |
| `redis_sink_max_retry` | 单次 Flush 内部最大重试次数 | 10 |
| `redis_cursor_ttl_seconds` | cursor 静默保留期 | 72 小时 |
| `recovery_scan_batch_size` | worker Set 的 SSCAN COUNT | 500 |
| `recovery_load_concurrency` | 并行 worker 加载数 | 4 |
| `recovery_pipeline_depth` | 单批 HGETALL 节点数 | 500 |
| `recovery_timeout_seconds` | snapshot 加载与 catch-up 各自的超时 | 5 分钟 |
| `catchup_freshness_seconds` | 消息足够新阈值 | 5 秒 |
| `catchup_idle_seconds` | partition 无新消息追平阈值 | 3 秒 |

配置禁止“开启 Sink、关闭 Recovery”的组合，避免进程从空内存开始并覆盖已有 snapshot。两层可同时显式关闭，用于保留无持久化的旧行为。

## 9. 当前限制与后续方向

- HTTP `/v1` 与 gRPC 业务接口尚未实现，`MatchPrefix` 还不能被远端调用。
- Metrics service 仍为空实现。
- Layer A 严格接受 collector typed envelope，并保留历史 typed KV 的 `instance_name` 兼容；后续协议变更仍需用跨仓库契约测试保持一致。
- Redis leader epoch 只有观测接口，没有 fencing；正确性主要依赖 lease deadline、稳定 Kafka group 和提交前二次检查。
- 当前 KV mutation 使用全局 `mutationMu` 串行，吞吐扩展前需要重新验证跨 worker 并发下的 Redis 与游标提交顺序。
- Redis 节点 Hash 和 worker Set 尚未二次分片，超大 key 需要依赖观测后再确定拆分策略。
- Catch-up 使用消息时间/空闲窗口近似追平，不是精确的 Kafka high-watermark lag。

## 10. 专题文档

- [Kafka 事件契约](kafka-events.md)
- [Layer A / B 消息解码说明](layer-a-b-kafka-decode.html)
- [Layer D：内存 Apply 与索引](layer-d-sharded-apply-workers.md)
- [Layer E：Redis Sink](layer-e-redis-sink.md)
- [Layer F：恢复与观测](layer-f-recovery-observation.md)
- [一致性模型](consistency.md)
- [存储状态](storage.md)
- [HTTP 与 gRPC 接口](api.md)
- [Redis 接入规范](redis-usage.md)
- [前端开发与调试](frontend.md)
