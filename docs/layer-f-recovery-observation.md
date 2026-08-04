# Layer F：Recovery & Observation 设计方案

## 1. 文档目标

本文设计 Lucario 的 Layer F 首版实现。

Layer F 负责：

1. **启动恢复**：从 Redis 加载 snapshot 到 Layer D 内存账本（`pkg/kvcache.Cache`），重建正向与反向索引，并回填 Layer C 游标；
2. **追 Kafka 补齐**：从 consumer group 已提交的 offset 继续消费，直到追平；
3. **暴露运行时可观测性**：`ready / phase / 不一致计数 / Big Key 采样` 等；
4. 把 `ready` 状态作为数据就绪的信号。

> **实现修正（2026-08-02）—— 三项前提变更**：
>
> 1. **不使用 `SCAN`**。kedis 的 `Scan` 是永远返回 `ErrKedisNotSupport` 的桩函数
>    （`kedis/commands.go:192`）。改用新增的 `kv:workers` 注册表作为枚举入口（§3）。
> 2. **不使用 `kv:kafka_offset` 与 seek**。`fwkafka` 不暴露 seek，重放起点恒为
>    consumer group 已提交的 offset；Layer E 改为同步 flush 后 `C ≤ R` 恒成立，
>    该 key 已删除。
> 3. **仅获得 lease 的 Leader 恢复并消费**。所有接任者使用不含 Pod 名的稳定
>    consumer group；Standby 不推进 offset。详见 §5。

Redis 的定位（与 Layer E 一致）：**Redis 只服务于本项目重启快速恢复内存**——Layer F 是它的唯一读者；Kafka 才是 SoT。

Layer F **不负责**：Redis 写入（在 Layer E）、查询本身、Kafka 消费框架（复用 `pkg/consumer`）。

---

## 2. 在整体架构中的位置

```text
                       ┌──────────────────────┐
Redis (原生 Hash) ─────┤  Layer F: Recovery   │
                       │  · Snapshot Load     │──► Cache + cursor.Tracker
                       │  · Kafka Catch-Up    │──► 复用 Layer A/B/C/D
Kafka ─────────────────┤  · Ready Gate        │──► 数据就绪信号
                       │  · Metrics           │──► healthz
                       └──────────────────────┘
```

> **实现修正**：Layer F 在本实例获得 Leader lease 后执行，并且严格早于 Consumer。

---

## 3. 恢复流程

> **实现修正**：触发点为「Leader Elected 之后、Consumer 启动之前」。

```text
本实例获得 Leader lease
   │
   ▼
[Phase 1] Redis Snapshot Load
   · SMEMBERS {prefix}kv:workers            → worker 全集（替代 SCAN）
   · 并发（LoadConcurrency，默认 4）：
       SSCAN {prefix}kv:worker:{i}:{r} COUNT 500   → 该 worker 的 hash 集合
   · 汇总去重后 pipeline 分批（PipelineDepth，默认 500）：
       HGETALL {prefix}kv:node:{hash}        → __parent + placement fields
   · 由 field 名解析出 (instance, rank, medium)，重建内存账本
   · 校验并自愈：满足 Layer D §6.3 双向一致不变量（§4）
   · GET {prefix}kv:cursor:{i}:{r}           → 回填 Layer C 的 (state, sequence)
   │
   ▼   Cache.Restore + Tracker.Restore
[Phase 2] Kafka Catch-Up
   · 启动 pkg/consumer，从 group 已提交的 offset 继续（无需 seek）
   · Layer C 的幂等/去重/Clear Barrier 语义天然吸收 C..R 区间的重复
   · 用消息时间水位判定追平（见下），而非 offset lag
   │
   ▼
[Phase 3] Ready
   · Coordinator.Ready() 转真
```

### 3.1 为何能用反向索引替代 SCAN

关键不变量：`cache.go:203` 保证「无 placement 的 node 立即回收」，Layer E 也在
flush 后用 `HLEN == metaFieldCount` 做同样的回收。因此
**「所有 worker Set 的并集」恒等于「所有 node」**，三层精确查询与全库扫描等价。

`kv:workers` 注册表是这条链的入口——没有它就无法列出 worker，也就无法拿到反向索引。

#### 已知问题：Clear 后 cursor 无法枚举

当前 `kv:workers` 同时承担“节点目录”和“cursor 目录”两种生命周期。Clear 成功时，
Sink 会删除该 worker 的反向索引并执行 `SREM kv:workers`，同时保留
`kv:cursor:{instance}:{rank} = healthy|clearSequence` 作为新的可信序列基线。

如果进程在 Clear 后、下一次 Store 前重启，Loader 从 `kv:workers` 无法枚举到该
worker，因此不会读取仍然存在的 cursor。Tracker 恢复为 `StateUninitialized`，
下一条 `clearSequence+1` 增量会被判为 Gap，并将该流标记为 Stale。

候选修复是拆分两个注册表：

- `kv:data-workers`：只枚举仍有 placement 的 worker，Clear 后移除；
- `kv:cursor-workers`：枚举已建立可信 cursor 的 worker，Clear 后保留；
- Recovery 分别从两个注册表恢复节点和 cursor；
- 兼容升级时读取旧 `kv:workers`，与新数据目录取并集；
- `cursor-workers` 仅在明确的 worker 永久删除，或满足安全的延迟 GC 条件时清理。

在该修复落地前，本问题保持开放，不应假设 Clear 后的 cursor 能跨重启恢复。

### 3.2 追平判定：时间水位而非 offset lag

原方案的 `highWatermark - currentOffset < 32` **无法实现**：`fwkafka` 完全封装了
sarama，`KSConsumerSession` 只有 `Commit` / `MarkOffsetByContext` / `Context`，
不暴露 `HighWaterMarkOffset`。

可用的唯一信号是 `MessageContext.TimeStamp`（`kafka/consumer.go:310` 确认由
`msg.BlockTimestamp` 填充）。Consumer 按 partition 记录进度，且只在业务成功、
Kafka offset 已 Mark/Commit 后更新完成水位；正在 Redis 重试的 partition 保持
`InFlight=true`。每个 partition 的判定条件二者其一：

- `now − lastMessage.TimeStamp ≤ CatchUpFreshness`（默认 5s）——已在处理实时流量；
- 连续 `CatchUpIdle`（默认 3s）没有新消息——分区已消费到底。

只有配置的全部 partition 都满足条件，整体才进入 Ready。「从未收到消息」也算追平
（等满 idle 窗口后）：否则空 partition 会使环境永远 not ready。

`kafka_partition_count` 必须与 Topic 的实际分区数一致；当前 `kv_event_test` 配置为 4。

### 3.3 Big Key 采样

`SSCAN` 遍历每个 worker Set 后采样 `SCARD`，汇总为 `Stats.WorkerSetMax`；
若发现 > 100k，为后续拆分决策（按 hash range 二次分片）提供数据。
单节点 field 数过大时应下调 `PipelineDepth` 以避免单次响应过大。

---

## 4. Snapshot 校验与自愈

首版校验策略：**发现即报告 + 修正内存，不写回 Redis**（保留 evidence 便于事后分析）。

> **实现补充**：自愈是**必需的而非可选的**。`Cache.Restore` 会强校验 Layer D §6.3
> 的不变量，任何残留的不一致都会让整个恢复失败、进程起不来。与其如此，不如自愈
> 到一个自洽状态，再靠 Kafka 重放补齐。

| 场景 | 处理 | kind |
| --- | --- | --- |
| `node` 含某 worker 的 placement，但反向索引不含该 hash | 补上反向索引 | `missing_reverse` |
| 反向索引含 hash，但 node 不存在或不含该 worker 的 placement | 从反向索引移除 | `dangling_reverse` |
| node 存在但只剩元数据字段（无 placement） | 不加载该 node（对齐 Layer D §5.4） | `orphan_node` |
| `__parent` 指向的 hash 不在 snapshot 中 | 保留 node 与原 ParentHash，仅告警；父节点可能被合法地单独删除 | `dangling_parent` |
| 注册表含该 worker，但其反向索引 Set 为空 | 跳过该 worker | `empty_worker_set` |
| worker 存在但无持久化游标 | **不填充**，令其为 `StateUninitialized` | `missing_cursor` |
| 单个 key 读取或解析失败 | 跳过并计数 | `read_error` |

两处关键设计取舍：

- **`dangling_parent` 保留节点而非丢弃**。它自身的 placement 仍然有效，只是链路
  信息暂时不完整。`MatchPrefix` 会在断链处停止匹配，属于安全降级。
- **`missing_cursor` 不猜 healthy**。缺游标时留空，Tracker 视为
  `StateUninitialized`，要求一个 Clear Barrier 才建立可信基线。猜 healthy 会把
  不可信事件应用进索引。

反向索引清空后必须连带删除该 worker 条目——`Cache.Restore` 不接受空集合。

上述偏差在 Kafka catch-up 阶段会被后续事件覆盖，最终收敛到正确状态。

---

## 5. 与 Leader Lease 的关系

最终方案使用 Leader-only 消费：选主先于恢复，恢复先于 Consumer。Consumer group
使用固定后缀 `kv-leader`，不含 Pod 名，因此新 Leader 从上一任已提交 offset 接续。

| 关注点 | 归属 |
| --- | --- |
| 内存账本构建与恢复 | **仅当前 leader**，获得 lease 后读取最新 snapshot |
| Kafka 消费与 offset | **仅当前 leader**，稳定 group + 手动提交 |
| Redis 写入 | **仅当前 leader**，由 `Service.flush` 再次校验 lease 状态 |

- Standby 不恢复、不消费、不推进 offset；
- Leader 失租后停止标记 offset并退出，由下一任 Leader 重新恢复；
- **首版不做旧 leader fencing（Q4）**；`kv:leader:epoch` 预留，仅计数
  `StaleLeaderWriteSuspected` 观测。

---

## 6. 关键指标

> **实现修正**：首版**不引入 Prometheus 依赖**，用原子计数器 + `Snapshot()` 暴露。
> 下表为语义定义，具体字段名见 `pkg/kvrecover.Stats` 与 `pkg/kvsink.Metrics`。

| 语义 | 来源 |
| --- | --- |
| ready（数据已就绪） | `Coordinator.Ready()` |
| recovery phase（idle/snapshot/catchup/ready） | `Coordinator.Phase()` |
| snapshot 加载的 worker / node / placement 数 | `Stats.Workers` / `NodesLoaded` / `PlacementsTotal` |
| snapshot 端到端耗时 | `Stats.Duration` |
| 各类不一致自愈次数 | `Stats.Inconsistencies[kind]`（§4 七类） |
| 最大 `kv:worker:*` SCARD（反向 Big Set） | `Stats.WorkerSetMax` |
| flush 最终失败次数 | `kvsink.Metrics.FlushFailed`（**核心告警项**） |
| epoch 不一致次数（Q4 观测） | `kvsink.Metrics.StaleLeaderWriteSuspected` |

已删除的指标及原因：

- `lucario_kafka_lag` —— `fwkafka` 不暴露 `HighWaterMarkOffset`，无法计算（§3.2）；
- `lucario_redis_ack_lag` —— 同步 flush 后恒为 0，失去意义。

**readiness 以数据就绪为边界**：HTTP/KESS 可以在 catch-up 期间完成监听
和注册，但 API 保持 inactive，`/healthz` 保持 not-ready。只有
`WaitForCatchUp` 成功且 `Coordinator.Ready()` 为真后，`main.go` 才同时激活
HTTP/gRPC 并调用 `SetReady(true)`。catch-up 超时、核心组件退出或
leader lease 丢失都会终止启动，不允许用过期 snapshot 降级对外服务。

---

## 7. 配置项

> 实现修正：本项目 `pkg/config` 使用 `sigs.k8s.io/yaml` 严格解析 Kconf，保留 JSON tag，字段平铺。

Layer F 相关字段（完整列表见 layer-e-redis-sink.md §7）：

```go
KafkaPartitionCount     int   `json:"kafka_partition_count"`      // 必填，必须与 Topic 一致
RecoveryEnabled         *bool `json:"recovery_enabled"`            // 默认 true
RecoveryScanBatchSize   int64 `json:"recovery_scan_batch_size"`    // SSCAN COUNT，默认 500
RecoveryLoadConcurrency int   `json:"recovery_load_concurrency"`   // 默认 4
RecoveryPipelineDepth   int   `json:"recovery_pipeline_depth"`     // 默认 500
RecoveryTimeoutSeconds  int   `json:"recovery_timeout_seconds"`    // 默认 300
CatchUpFreshnessSeconds int   `json:"catchup_freshness_seconds"`   // 默认 5
CatchUpIdleSeconds      int   `json:"catchup_idle_seconds"`        // 默认 3
```

`CatchUpStaleLag` 已删除（无法计算 lag，见 §3.2），替换为
`CatchUpFreshnessSeconds` + `CatchUpIdleSeconds`。

---

## 8. 代码落位

| 文件 | 职责 |
| --- | --- |
| `pkg/kvrecover/loader.go` | 三层精确查询重建 snapshot，产出 `LoadResult` |
| `pkg/kvrecover/coordinator.go` | 三阶段状态机；`LoadSnapshot` / `WaitForCatchUp` / `Phase` / `Ready` |
| `pkg/kvrecover/verify.go` | §4 一致性校验与自愈（`reconcile`） |
| `pkg/kvcache/restore.go` | `Cache.Restore` 回填入口（含不变量强校验）与 `Snapshot` |
| `pkg/cursor/tracker.go`（改） | 新增 `Restore` / `ParseState`；未知 state 降级为 Stale（失败安全） |
| `pkg/consumer/consumer.go`（改） | 暴露 `LastMessageTime()` / `LastReceivedAt()` 供追平判定 |
| `cmd/lucario/main.go`（改） | `setupRecovery`：**consumer 启动之前**完成 Phase 1 并注入 Sink |

实际接口（与原设计的差异：拆分为两个显式阶段，而非单个阻塞 `Run`）：

```go
func (c *Coordinator) LoadSnapshot(ctx context.Context) error   // Phase 1，必须在 consumer 启动前
func (c *Coordinator) WaitForCatchUp(ctx context.Context, progress Progress) error  // Phase 2→3
func (c *Coordinator) Phase() Phase
func (c *Coordinator) Ready() bool

type LoadResult struct {
    Nodes        map[kvcache.PrefixHash]*kvcache.PrefixNode
    WorkerHashes map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}
    Cursors      map[cursor.Key]cursor.Snapshot   // 含 state，非仅 sequence
    Stats        Stats
}
```

拆分的原因：Phase 1 必须阻塞在 consumer 启动之前（`Restore` 要求空 Cache），
而 Phase 2 必须在 consumer 运行期间后台进行。单个 `Run` 无法表达这个时序。

`KafkaOffsets` 字段已删除（不再使用 seek）；`WorkerSeq map[WorkerKey]int64` 改为
`Cursors map[cursor.Key]cursor.Snapshot`（须带 state）。

---

## 9. 与 meta-manager Redis 使用范式的对齐

| meta-manager 惯例 | Layer F 采纳方式 |
| --- | --- |
| kedis 薄封装 + `redis.Cmdable` 原生 API | 仅用原生 `SMEMBERS` / `SSCAN` / `HGETALL` / `GET` / `Pipeline` |
| KCC 资源名走配置 | 复用 `cfg.RedisResource` |
| 关键路径重试 + 告警 | 单个 key 失败重试 `MaxRetry`（默认 3）次，仍失败则记 `read_error` 并跳过；整体失败则启动失败，由 K8s 拉起 |
| 单测 Fake / miniredis | Loader 与 Coordinator 测试全部使用 `miniredis`（改用原生 Hash 后完全可行） |

**工程约束**：`pkg/kvrecover` 与 `pkg/kvsink` 一样**不得导入 `pkg/redis`**，
而是自定义最小 `Commands` 接口。原因：`pkg/redis` 传递引入 kedis →
`internal/kess`，其 `init()` 在缺少 kess-agent 配置时直接 `Fatalf`
（`internal/kess/kess.go:44`），使整个包无法在本地单测。

编解码不重复实现：`pkg/kvsink/export.go` 导出 key 与 field 的编解码能力供本包复用。
两侧各写一份会导致任何一侧的改动静默破坏往返一致性。

---

## 10. 不做的事情（首版明确边界）

- 不做增量 recovery（每次都做全量 snapshot load）；
- 不做多副本 recovery 竞态处理（恢复是纯读，天然安全）；
- 不做手工 admin API（如 force-clear、reset-cursor），后续通过运维 CLI 增补；
- ~~不做 recovery 中途接受查询~~ → **实现修正**：进程 readiness 与数据 readiness
  分离（§6）。Phase < 3 时查询会返回不完整结果，由调用方结合 Phase 判断；
- 不做 Kafka replay 数据量的硬限制；`RecoveryTimeoutSeconds` 是唯一兜底；
- 不引入 Prometheus endpoint。

以上边界在下一次协议演进（引入 Generation / Branch Sharding）时重新评估。
