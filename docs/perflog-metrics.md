# Lucario Perf 指标

Lucario 的 perf 指标通过 `pkg/perf` 上报（`perf.Record`，底层复用
`infra-framework-go.git/perflog.Log6`，namespace 取 `PERFLOG_NAMESPACE` 环境变量）。
设计参照 rayquaza 的 `utils.Record` 范式：值为 int（耗时用微秒），tag 最多 6 个，
常量集中定义在 `pkg/perf/metrics.go`。

## Tag 约束

只允许低基数 tag：`model`、`role`（pd/prefill/unspecified）、`event_type`（kv/engine_metrics）、
`rpc`、`status`。**禁止** `pod_ip`、`pod_uid`、`prefix_hash` 等高基数字段，
Worker/Pod 维度下钻走 slog（`kv msg sample`、`kv cache model stats`）。

## 指标清单

### Kafka 消费

| Metric | 语义 | Tags | 打点位置 |
| --- | --- | --- | --- |
| `kafka.msg.count` | 完成传输信封解码的 Kafka record 数 | `event_type` | `consumer.prepare` |
| `kv.event.count` | 单 batch 内 KV Event 数（仅成功解码且持有 lease 时统计） | `model`, `role` | `kvcache.Service.Handle` |

### 内存规模

由 `StartStatsLogger` 的周期 tick 复用 `Cache.Stats()` 采样，不在事件热路径上计算。

| Metric | 语义 | Tags |
| --- | --- | --- |
| `cache.model.workers` | 单 (model, role) 分片下的 Worker 数 | `model`, `role` |
| `cache.model.hashes` | 单分片下的 hash 块总数 | `model`, `role` |
| `cache.worker.hashes.max` | 单分片内最热 Worker 的 hash 数（倾斜检测） | `model`, `role` |
| `cache.hashes.total` | 全局 hash 块总数 | 无 |
| `cache.workers.total` | 全局 Worker 总数 | 无 |

### WorkerPrefix TTL 兜底回收

由 `StartTTLSweeper` 的周期 tick（默认 1 小时）上报，不在事件热路径上计算。
机制说明见 `docs/consistency.md` 第 7 节。

| Metric | 语义 | Tags |
| --- | --- | --- |
| `cache.ttl.evicted` | 本轮回收的孤立 PrefixHash 数 | `model`, `role` |
| `cache.ttl.protected` | 过期但因存在新鲜后代而保留的数量 | `model`, `role` |
| `cache.ttl.sweep_cost_us` | 单轮 mark-sweep 耗时（微秒） | 无 |

`cache.ttl.evicted` **正常应恒为 0**；持续非零说明 `BlockRemoved` 事件在丢失，
是幽灵 PrefixHash 泄漏的直接证据，建议配置告警。`cache.ttl.protected` 反映
「热前缀 UpdatedAt 不会被刷新」这一引擎行为的实际规模，可用于校验 TTL 取值。
Worker 维度下钻走 slog（`kv prefix TTL evicted orphan hashes`）。

### gRPC 查询

统一由 `recordRPC` 在 RPC handler defer 中上报，覆盖参数校验失败等非 2xx 路径。

| Metric | 语义 | Tags |
| --- | --- | --- |
| `rpc.cost_us` | RPC 端到端耗时（微秒） | `rpc`, `status`, `model` |
| `rpc.count` | 请求数 | `rpc`, `status`, `model` |

`status` 取值：`ok` / `miss`（QueryCacheMatches 全未命中）/ `unavailable` / `invalid_argument`。
