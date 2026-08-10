# Lucario Perf 指标

Lucario 的 perf 指标通过 `pkg/perf` 上报（`perf.Record`，底层复用
`infra-framework-go.git/perflog.Log6`，namespace 由 kconf
`perf_namespace_test` 切换，见下文「namespace 切换」）。设计参照 rayquaza 的
`utils.Record` 范式：值为 int（耗时用微秒），tag 最多 6 个，常量集中定义在
`pkg/perf/metrics.go`。

## 聚合语义（重要）

`perf.Record` 的 `value` 是**瞬时值**——单次打点那一刻的读数，perflog 以行式
存储把每条 `Record` 落成一行。**它不是累计计数器**：`sum` / `avg` / `max` /
`last` 的选择取决于 metric 自身语义，错用聚合会得到误导性结论。下表给出每个
metric 的正确聚合方式：

| Metric | 语义类型 | 推荐聚合 | 备注 |
| --- | --- | --- | --- |
| `kafka.msg.count` | counter | `sum(value)` | 每条 record +1；`sum` 得窗口总量 |
| `kv.event.count` | counter (per-batch) | `sum(value)` 总量 / `avg(value)` 批大小 | 每条打点 = 该 batch 的事件数 |
| `rpc.count` | counter | `sum(value)` | 每个 RPC +1 |
| `rpc.cost_us` | duration | `avg(value)` / `quantile` | 单次 RPC 耗时；`sum` 无意义 |
| `cache.ttl.evicted` | counter (per-sweep) | `sum(value)` | 每轮 mark-sweep 的回收数；`sum` 得窗口总量 |
| `cache.ttl.protected` | counter (per-sweep) | `sum(value)` | 同上 |
| `cache.ttl.sweep_cost_us` | duration | `avg(value)` / `max(value)` | 单轮 sweep 耗时 |
| `cache.lru.evicted_workers` | counter (per-cycle) | `sum(value)` | 每轮 LRU 检查的淘汰数 |
| `cache.lru.evicted_hashes` | counter (per-cycle) | `sum(value)` | 同上 |
| `cache.lru.check_cost_us` | duration | `avg(value)` / `max(value)` | 单轮 LRU 检查耗时 |
| `cache.model.workers` | gauge | `avg(value)` / `last(value)` | 采样时刻的 Worker 数 |
| `cache.model.hashes` | gauge | `avg(value)` / `last(value)` | 采样时刻的 hash 块数 |
| `cache.worker.hashes.max` | gauge (per-tick max) | `avg(value)` 倾斜均值 / `max(value)` 历史最热 | `.max` 指跨 Worker 取 max，**不是**历史最大；历史最大要 `max(value)` |
| `cache.hashes.total` | gauge | `avg(value)` / `last(value)` | 采样时刻全局 hash 块总数 |
| `cache.workers.total` | gauge | `avg(value)` / `last(value)` | 采样时刻全局 Worker 总数 |

### 命名陷阱

- **`*.count` 后缀**：`kafka.msg.count` / `kv.event.count` / `rpc.count` 名字像
  累计计数器，但 perflog 是行式存储，每条 `Record` 是一次瞬时打点（delta）。
  读单行 `value` 没意义，要 `sum` 才得到窗口总量。
- **`cache.worker.hashes.max`**：`.max` 是「该分片内跨 Worker 取 max」（倾斜
  检测），不是「窗口内历史最大」。历史最大要 `max(value)`。
- **`cache.ttl.evicted` / `cache.lru.evicted_*`**：名字像「累计被回收数」，
  实际是「本轮被回收数」（per-cycle delta）。`avg` 会得到接近 0 的值，告警
  失效；告警用 `sum(value) > 0` 或 `max(value) > 0`。

### Tag 一致性

`cache.ttl.evicted` / `cache.ttl.protected` 带 `model, role` tag，可下钻到分片；
`cache.lru.evicted_workers` / `cache.lru.evicted_hashes` 无 tag——LRU 淘汰是
**全局跨 model** 选最冷 Worker，无法自然归因到单一 (model, role)，故只上报全局
总量，按 model 归因走 slog（`kv cache LRU evicted worker hashes`）。

## namespace 切换

`pkg/perf` 默认上报到生产 namespace `public.cloud.lucario`。kconf 配置
`perf_namespace_test: true` 后，进程启动时 `cmd/lucario/main.go` 调用
`perf.SetTestNamespace(true)`，切到 `public.cloud.lucario.test`，把压测/灰度
产生的脏数据隔离到独立的 grafana 数据源。切回生产只需删掉该字段或置 false。

> 注意：`SetTestNamespace` 必须在任何 `perf.Record` 调用前执行；`main.go` 在
> `config.Load()` 之后、构造任何子组件之前调用，保证此约束。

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
