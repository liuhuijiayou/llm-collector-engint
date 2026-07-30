# Layer F：Recovery & Observation 设计方案

## 1. 文档目标

本文设计 Lucario 的 Layer F 首版实现。

Layer F 负责：

1. **启动恢复**：从 Redis 加载 snapshot 到 Layer D 内存账本（`pkg/kvcache.Cache`），重建正向与反向索引；
2. **追 Kafka 补齐**：以 Layer E 写入的 `kv:kafka_offset:*` 为起点回放 Kafka，直到追到分区末尾（或某个 stale 阈值内）；
3. **暴露运行时可观测性**：`ready / lag / gap / stale / redis_ack / recovery_phase` 等关键指标；
4. 把 `ready` 状态作为 HTTP `/healthz`、gRPC 服务对外可用的 gate。

Redis 的定位（与 Layer E 一致）：**Redis 只服务于本项目重启快速恢复内存**——Layer F 是它的唯一读者；Kafka 才是 SoT。

Layer F **不负责**：Redis 写入（在 Layer E）、查询本身、Kafka 消费框架（复用 `pkg/consumer`）。

---

## 2. 在整体架构中的位置

```text
                       ┌──────────────────────┐
Redis (RedisJSON) ─────┤  Layer F: Recovery   │
                       │  · Snapshot Load     │──► pkg/kvcache.Cache
                       │  · Kafka Catch-Up    │──► 复用 Layer A/B/C/D
Kafka ─────────────────┤  · Ready Gate        │──► HTTP / gRPC
                       │  · Metrics Exporter  │──► Prometheus
                       └──────────────────────┘
```

Layer F 与 Leader lease 强耦合：**只有 leader 才启动 Layer F**；失租时立即置 `ready=false` 并停止后续流程。

---

## 3. 恢复流程

```text
Leader Elected
   │
   ▼
[Phase 1] Redis Snapshot Load
   · SCAN {prefix}kv:node:*   （COUNT=500 分批）
   · 对每个 hash：JSON.GET {prefix}kv:node:{hash} $
     一次拿回 {parent, updated_at, placements{...}}
   · 根据 placements 的 field 名解析出 (instance, rank, medium)，重放到内存
   · SCAN {prefix}kv:worker:*  重建 workerHashes 反向索引
   · 校验：node.placements 与 workerHashes 双向一致（Layer D §6.3 不变量）
   · 读取每个 worker 的 kv:cursor:{instance}:{rank}，初始化 Layer C Sequence Cursor
   · 读取每个 partition 的 kv:kafka_offset:{topic}:{partition}，作为 Kafka seek 起点
   │
   ▼
[Phase 2] Kafka Catch-Up
   · 对每个 partition：seek 到 kv:kafka_offset 之后
   · 复用 pkg/consumer / Layer B/C/D 主链路正常处理
   · Layer C 已具备的幂等/去重/Clear Barrier 语义会天然吸收 Redis 与 Kafka 之间的重复
   · 追到 highWatermark - currentOffset < stale_threshold（默认 32）后进入 Phase 3
   │
   ▼
[Phase 3] Ready
   · 置 lucario_ready = 1
   · HTTP /healthz 与 gRPC 才对外可用
```

Phase 1 使用非阻塞的 `SCAN` + `JSON.GET` pipeline（`COUNT=500`，pipeline 一次 fetch 500 个 node JSON），避免 `KEYS *` 阻塞 Redis。若单个 node JSON 体积很大（触发 Layer E 的 `lucario_redis_node_bytes_max` 报警阈值），loader 侧应降低 pipeline 深度。

同时 SCAN `kv:worker:*` 重建反向索引时，对每个 set 采样 SCARD，上报 `lucario_redis_worker_set_size_max`；若发现 SCARD > 100k，为后续拆分决策（按 hash range 二次分片）提供数据。

---

## 4. Snapshot 校验与自愈

首版校验策略：**发现即报告 + 修正内存，不写回 Redis**（保留 evidence 便于事后分析）。

| 场景 | 处理 | 指标 |
| --- | --- | --- |
| `node.placements` 含某 worker/medium，但 `worker:{...}` set 中不含 hash | 内存反向索引补上 hash | `snapshot_inconsistency_total{kind="missing_reverse"}` |
| `worker:{...}` set 含 hash，但 `node:{hash}` 不存在或 `placements` 无该 worker 任意 field | 从内存反向索引移除并告警 | `snapshot_inconsistency_total{kind="dangling_reverse"}` |
| `node:{hash}` 存在但 `placements` 为空对象 | 内存不加载该 node（与 Layer D §5.4 语义对齐：无 placement 节点应回收） | `snapshot_inconsistency_total{kind="orphan_node"}` |
| `node:{hash}.parent` 引用的父 hash 在 snapshot 中不存在 | 保留当前 node，标记 root（`ParentHash=nil`）；靠 Kafka catch-up 修复 | `snapshot_inconsistency_total{kind="dangling_parent"}` |

上述场景在 Kafka catch-up 阶段会被后续事件覆盖，最终收敛到正确状态。

---

## 5. 与 Leader Lease 的耦合

- 复用 `pkg/redis/client.go` 与现有 `pkg/leader` 的 `lucario:leader` lease；
- **只有 leader 才启动 Layer E 的 Enqueue 和 Layer F 的 Recovery**；
- Leader 失租：
  1. 立即 `lucario_ready = 0`；
  2. 取消 Layer F 的 recovery context；
  3. 停 Layer E sink（丢弃 in-flight delta 是安全的）；
  4. 新 leader 起来后走完整 recovery。
- **首版不做旧 leader fencing（Q4 结论）**；`kv:leader:epoch` 字段预留，Layer E 通过 `lucario_stale_leader_write_suspected_total` 上报观测数据，第二版按需引入 Lua CAS 强 fencing。

---

## 6. 关键指标

以 Prometheus 命名，通过 `/metrics` endpoint 暴露：

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `lucario_ready` | Gauge | 0/1，Layer F 已完成 catch-up |
| `lucario_recovery_phase` | Gauge | 0=idle,1=snapshot,2=catchup,3=ready |
| `lucario_recovery_snapshot_nodes_loaded` | Counter | Phase 1 加载的 PrefixNode 数量 |
| `lucario_recovery_snapshot_duration_seconds` | Histogram | Phase 1 端到端耗时 |
| `lucario_recovery_catchup_events_total` | Counter | Phase 2 处理的 Kafka 事件数 |
| `lucario_kafka_lag{topic,partition}` | Gauge | `highWatermark - currentOffset` |
| `lucario_cursor_gap_total{worker}` | Counter | Layer C 检出的 gap 次数 |
| `lucario_event_stale_total{worker}` | Counter | Layer C drop 的 stale 事件数 |
| `lucario_redis_ack_lag{shard}` | Gauge | 内存已 apply seq - Redis 已 ack seq（由 Layer E 上报） |
| `lucario_redis_flush_failed_total` | Counter | Layer E 最终失败的 flush 次数 |
| `lucario_redis_node_bytes_max` | Gauge | Q3 监控：最大 node JSON 序列化字节数（正向 Big Key） |
| `lucario_redis_worker_set_size_max` | Gauge | Q3 监控：最大 `kv:worker:*` Set 的 SCARD（反向 Big Set） |
| `lucario_stale_leader_write_suspected_total` | Counter | Q4 观测：Layer E 检测到的 epoch 不一致次数 |
| `lucario_snapshot_inconsistency_total{kind}` | Counter | §4 自愈次数（missing_reverse / dangling_reverse / orphan_node / dangling_parent） |

`lucario_ready` 由 HTTP `/healthz` 直接返回，用作 K8s readiness probe 与 gRPC gate。

---

## 7. 配置项

新增到 `pkg/config/config.go`：

```go
type Recovery struct {
    Enabled          bool          `yaml:"enabled"`             // 默认 true
    ScanBatchSize    int64         `yaml:"scan_batch_size"`     // SCAN COUNT，默认 500
    CatchUpStaleLag  int64         `yaml:"catchup_stale_lag"`   // Phase2→3 阈值，默认 32
    LoadConcurrency  int           `yaml:"load_concurrency"`    // Phase1 并行度，默认 4
    Timeout          time.Duration `yaml:"timeout"`             // 整体超时，默认 5m
}
```

对应 yaml：

```yaml
recovery:
  enabled: true
  scan_batch_size: 500
  catchup_stale_lag: 32
  load_concurrency: 4
  timeout: 5m
```

---

## 8. 代码落位

| 新文件 | 职责 |
| --- | --- |
| `pkg/kvrecover/loader.go` | Snapshot 扫描与内存重建（`SCAN kv:node:* + JSON.GET`），产出 `Cache` 与 cursor/offset 初值 |
| `pkg/kvrecover/coordinator.go` | Recovery 三阶段状态机；暴露 `Ready()`、`Phase()` |
| `pkg/kvrecover/verify.go` | §4 一致性校验与自愈 |
| `pkg/kvrecover/metrics.go` | Layer F 指标 |
| `pkg/api/http/metrics.go`（改） | 挂载 Prometheus handler；`/healthz` 读 `lucario_ready` |
| `cmd/lucario/main.go`（改） | Leader Elected 之后先跑 Recovery，再启动 Sink 与对外服务 |

Coordinator 接口示意：

```go
type Coordinator interface {
    Run(ctx context.Context) error   // 阻塞直到 Phase 3 或 ctx 取消
    Phase() Phase                    // Idle / Snapshot / CatchUp / Ready
    Ready() bool
}

type LoadResult struct {
    Cache        *kvcache.Cache
    WorkerSeq    map[kvcache.WorkerKey]int64
    KafkaOffsets map[TopicPartition]int64
}
```

---

## 9. 与 meta-manager Redis 使用范式的对齐

| meta-manager 惯例 | Layer F 采纳方式 |
| --- | --- |
| kedis 薄封装 + `redis.Cmdable` 原生 API | 复用 `pkg/redis/client.go`；RedisJSON 命令通过 `client.Do("JSON.GET", ...)` 透传 |
| KCC 资源名走配置 | 复用 `cfg.Redis.ResourceName` |
| 关键路径重试 + 告警 | Snapshot Load 单个 key 失败重试 3 次，仍失败则记 `snapshot_inconsistency_total{kind="read_error"}` 并跳过；Recovery 整体失败则 crash，由 K8s 拉起 |
| 单测 Fake / miniredis | Coordinator 与 Loader 使用 `miniredis`；RedisJSON 支持不足时 fallback 到 real Redis docker |

---

## 10. 不做的事情（首版明确边界）

- 不做增量 recovery（每次都做全量 snapshot load）；
- 不做多副本 recovery 竞态处理；
- 不做手工 admin API（如 force-clear、reset-cursor），后续通过运维 CLI 增补；
- 不做 recovery 中途接受查询（Phase < 3 时 `/healthz` 一律返回 not ready）；
- 不做 Kafka replay 数据量的硬限制；`Recovery.Timeout` 是唯一兜底。

以上边界在下一次协议演进（引入 Generation / Branch Sharding）时重新评估。
