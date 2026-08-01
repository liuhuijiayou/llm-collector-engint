# Layer E：Redis Sink 设计方案

## 1. 文档目标

本文设计 Lucario 的 Layer E 首版实现。

Layer E 位于 Layer D（`pkg/kvcache` 内存 PrefixHash 账本）之后，负责把内存账本的**变更**异步、批量写入 Redis，作为**本项目重启时快速恢复内存缓存**用的 snapshot / WAL，而不是查询主路径。

Redis 的定位（明确）：

- **唯一读者**是本项目自身的 Layer F 恢复流程；
- **不**作为 SoT（source of truth）——Kafka 才是；
- **不**服务在线查询、**不**跨项目共享、**不**用于多副本强一致；
- 目标是让进程崩溃/发版重启后**几秒内**从 Redis 拉回内存账本，再靠 Kafka replay 补齐差距。

首版遵循以下原则（与 Layer D 首版对齐，参见 [layer-d-sharded-apply-workers.md](layer-d-sharded-apply-workers.md) §20.7 / §20.8 / §21）：

- 正确性优先；
- 只处理已确认的字段与语义：`BlockStored / BlockRemoved / AllBlocksCleared`、`WorkerKey = (InstanceName, AttnDPRank)`、累计 `PrefixHash`；
- 复用 [redis-usage.md](redis-usage.md) 中 meta-manager 已经跑通的 kedis 接入范式；
- 查询继续走 Layer D 内存索引，Redis 只做持久化；
- 不引入 Generation、Branch Sharding、多版本可见性；
- **RedisJSON**：一个 PrefixNode = 一个 JSON key，Layer F 一次 `JSON.GET` 拿全。

Layer E **不负责**：查询请求、恢复流程（在 Layer F）、跨 leader 一致性（首版仍是单 leader 写，且不做 fencing）。

### 1.1 四项待确认问题的最终结论

| 编号 | 问题 | 结论 |
| --- | --- | --- |
| Q1 | Kafka offset commit 是否强等待 Redis flush？ | **否**。Kafka commit 不等 Redis；Layer E 自己维护 `kv:kafka_offset:*` 作为 recovery watermark；恢复以此为起点回放，Layer D 幂等吸收重复。 |
| Q2 | 采用 RedisJSON 还是原生 KV/Hash？ | **RedisJSON**（kedis 平台已启用模块）。一个 PrefixNode = 一个 JSON key，恢复时一次 `JSON.GET` 拿回完整节点。 |
| Q3 | 单节点 JSON value 体积上限？ | **首版不做拆分**，加 `lucario_redis_node_bytes_max` 指标，硬报警阈值 **200 KB**；达到即触发拆分方案讨论。 |
| Q4 | 首版是否引入 Leader Fencing？ | **否**。`kv:leader:epoch` key 结构预留；Layer E 每次写前 `GET` 做非原子检测，不匹配上报 `lucario_stale_leader_write_suspected_total`；不阻塞写入。 |

---

## 2. 在整体架构中的位置

```text
Layer A: Kafka Ingress
    ↓
Layer B: Decode & Normalize
    ↓
Layer C: Sequence Cursor
    ↓ DecisionApply / DecisionClearBarrier
Layer D: Sharded Apply Workers
    ├──► 查询主路径 (MatchPrefix)          // 不经过 Redis
    └──► StagedDelta ──► Layer E: Redis Sink
                              │
                              ▼
                          Redis (snapshot + WAL, RedisJSON)
```

**关键写入顺序**：

```text
Layer C 判定可信
→ Layer D 写锁内预校验并完整应用 batch，同时构造 StagedDelta
→ Layer E 收到 delta，异步 flush 到 Redis
→ Layer C Commit Cursor
→ Kafka Ack
```

首版：Layer C 的 Commit Cursor 与 Kafka Ack **不等待** Redis flush 完成。Redis 落后即通过 `lucario_redis_ack_lag` 指标观测；崩溃恢复时通过 Kafka replay 补齐差距（见 Layer F）。

---

## 3. StagedDelta 数据结构

Layer D 在写锁释放前构造一个纯值型 delta 供 Layer E 消费，避免共享指针与再加锁：

```go
// pkg/kvcache/delta.go（新增）

// StagedDelta 描述一次 ApplyBatch / ClearRank 对内存账本的净变更。
type StagedDelta struct {
    Worker  WorkerKey
    Puts    []PlacementPut     // 新增 / 刷新的 (PrefixHash, Medium)
    Removes []PrefixHash       // 该 worker 在这些 PrefixHash 上删除全部 medium
    Cleared bool               // true 表示 ClearRank(worker)
    SeqLo   int64              // 本 delta 覆盖的 engine_seq 区间 [lo, hi]
    SeqHi   int64
}

// PlacementPut 描述某个 worker/medium 在某个 PrefixHash 上的一次上架。
type PlacementPut struct {
    Hash       PrefixHash
    ParentHash *PrefixHash     // nil 表示根前缀
    Medium     string
    UpdatedAt  time.Time
}
```

改造点：

- `Cache.ApplyBatch(worker, batch)` 返回 `(StagedDelta, error)`；
- `Cache.ClearRank(worker)` 返回 `(StagedDelta{Cleared: true, Worker: worker}, error)`。

---

## 4. Redis Key Schema（RedisJSON）

统一走 `cfg.Redis.Prefix + "kv:"` 前缀，便于按环境隔离（对齐 [redis-usage.md](redis-usage.md) §4）：

| Key | 类型 | 用途 |
| --- | --- | --- |
| `{prefix}kv:node:{hash}` | **RedisJSON** | 一个 PrefixNode 的完整 JSON（含 parent / updated_at / placements 对象），Layer F 一次 `JSON.GET` 拿全 |
| `{prefix}kv:worker:{instance}:{rank}` | Set | 该 worker 拥有 placement 的 `PrefixHash` 集合（反向索引 + Clear/恢复引导） |
| `{prefix}kv:cursor:{instance}:{rank}` | String | 该 worker 已持久化的 `engine_seq` 高水位 |
| `{prefix}kv:kafka_offset:{topic}:{partition}` | String | Layer E flush 成功后可安全消费的 Kafka offset 高水位（recovery watermark） |
| `{prefix}kv:leader:epoch` | String | Leader 更替 epoch，首版仅用于观测（Q4），不参与写入 CAS |

### 4.1 `kv:node:{hash}` 的 JSON schema

```json
{
  "parent": 100,
  "updated_at": "2026-07-29T21:00:00Z",
  "placements": {
    "engine-1|0|gpu": "2026-07-29T21:00:00Z",
    "engine-1|0|cpu": "2026-07-29T20:59:00Z",
    "engine-2|1|gpu": "2026-07-29T20:58:00Z"
  }
}
```

字段说明：

- `parent`：`PrefixHash`（int64）或 JSON `null`（根节点）；
- `updated_at`：节点级最近更新时间，用于观测；
- `placements`：field 名为 `"{instance}|{rank}|{medium}"`（`|` 是分隔符，`WorkerKey` 与 medium 中禁止出现 `|`），value 为该 placement 的 `updated_at`。

### 4.2 Big Value / Big Set 监控（Q3）

覆盖**两个方向**的 Big Key 风险：

**(a) 正向 — 单节点 JSON 体积**

- 单个 `kv:node:{hash}` 的 JSON 序列化后**软阈值 100 KB / 硬报警 200 KB**；
- Layer E 每次 flush 上报 `lucario_redis_node_bytes_max`；
- 达到硬阈值触发拆分方案讨论（备选：把 `placements` 从 node JSON 剥离回原生 Hash 或 Set，恢复流程改用 `HSCAN`）；
- 附加 Histogram：`lucario_redis_flush_batch_size`、`lucario_redis_node_placements_count`（单 node placement 数）。

**(b) 反向 — 单 worker Set 大小**

除了 node JSON 的正向体积，`kv:worker:{instance}:{rank}` 这类反向索引 Set 也可能变胖：一个热点 worker 可能缓存过百万级 hash（例如显存 100 万 block 的大模型实例）。Big Set 的问题：

- Clear 场景 Lua 里 `SMEMBERS KEYS[1]` 一次拉回全部 hash → Redis 主线程阻塞几百 ms；
- 集群 slot 迁移时单 key 无法拆分，`MIGRATE` 卡住甚至超时；
- RDB dump / AOF rewrite 时该 key 拖慢子进程。

**监控**：Layer E 每次 flush 若涉及 SADD/SREM，则对相关 worker set 采样其 SCARD 上报 `lucario_redis_worker_set_size_max`。

**阈值**：软 100k field / 硬 500k。触发后备选方案：按 hash range 二次分片 `kv:worker:{i}:{r}:{shard}`（例如 `hash & 0xff` 作为 shard 后缀），Clear Lua 并行遍历多个 sub-set；反向索引依然可用于 Clear/恢复引导，只是拆成 256 份。

---

## 5. 写入策略

采用 **单 leader、按 worker sharded、批量 pipeline** 模式：

```text
Layer D ApplyBatch → chan StagedDelta（缓冲，按 WorkerKey 一致性 hash 分派）
                              │
                              ▼
              Sink shard goroutine × N（默认 8）
                              │
                              ▼
              flushLoop：累积到 BatchSize 或 FlushInterval 触发
                              │
                              ▼
              go-redis TxPipeline：JSON.SET / JSON.DEL / SADD / SREM / SET
                              │
                              ▼
              成功后：更新 kv:cursor / kv:kafka_offset / metrics
```

关键要求：

1. **按 worker 分片**：同一 `WorkerKey` 的 delta 必须由**单一** shard goroutine 顺序处理，避免 `Store→Remove→Store` 乱序覆盖。分片函数 `shardIdx = hash(WorkerKey) % Shards`。
2. **单 delta 原子性**：同一个 `StagedDelta` 内的多条 Redis 命令用 `TxPipeline` 打包；跨 delta 不做全局事务。RedisJSON 命令通过 `client.Do("JSON.SET", ...)` / `client.Do("JSON.DEL", ...)` 透传，可与原生 `SADD/SET` 放入同一 pipeline。
3. **幂等**：`JSON.SET $.placements['i|r|m']` 天然覆盖；`SADD/SREM/SET` 天然幂等；`node:{hash}.parent` 冲突由 Layer D 拒绝，Redis 永远接受已通过校验的值。
4. **重试**：单个 pipeline 失败按指数退避重试（对齐 [redis-usage.md](redis-usage.md) §9，`MaxRetry=3`）。最终失败进入 dead-letter 日志并触发 `lucario_redis_flush_failed_total` 指标；不阻塞 Layer D 主链路。
5. **Backpressure**：sink chan 满时对 Layer D 的 `Enqueue` 施加阻塞（同步等待），保证内存不会无界领先 Redis。

### 5.1 StagedDelta → RedisJSON 命令映射

**首次为某个 hash 建立节点**（当 Layer D 的 `PlacementPut` 是本 shard 首次看到该 hash 时）：

```text
JSON.SET  {prefix}kv:node:{hash}  $  '{"parent":<P|null>,"updated_at":"<ts>","placements":{}}'  NX
```

`NX` 保证只在 key 不存在时创建，避免覆盖已有 placements；已存在时下一步的 `JSON.SET $.placements[...]` 负责追加。

**追加/刷新一条 placement**：

```text
JSON.SET  {prefix}kv:node:{hash}  $.placements['<instance>|<rank>|<medium>']  '"<ts>"'
JSON.SET  {prefix}kv:node:{hash}  $.updated_at  '"<ts>"'
SADD      {prefix}kv:worker:{instance}:{rank}  <hash>
```

**删除某 worker 在某 hash 上的全部 medium**（`BlockRemoved` 路径）：

```text
JSON.DEL  {prefix}kv:node:{hash}  $.placements['<instance>|<rank>|<m1>']
JSON.DEL  {prefix}kv:node:{hash}  $.placements['<instance>|<rank>|<m2>']
...
SREM      {prefix}kv:worker:{instance}:{rank}  <hash>
```

Sink 需要在内存里维护"该 worker 在该 hash 上都占据了哪些 medium"的镜像（由 `StagedDelta.Puts` 天然提供），避免多一次 `JSON.OBJKEYS` 读回。

**Delta 尾部**（每次 flush 完成时统一写一次，聚合减少写放大）：

```text
SET  {prefix}kv:cursor:{instance}:{rank}                <SeqHi>
SET  {prefix}kv:kafka_offset:{topic}:{partition}         <offset>
```

### 5.2 Go SDK 用法

不引入新的 RedisJSON 客户端库，直接用 go-redis v7 的 `client.Do(...)` 透传命令：

```go
_, err := client.Do("JSON.SET", key, "$.placements['e-1|0|gpu']", `"2026-07-29T21:00:00Z"`).Result()
```

- 零新增依赖，与 `pkg/redis/client.go` 现状 100% 兼容；
- 未来若发现体积失控，改回原生 Hash 只需换 encoder，不改依赖；
- JSON path 参数里的字符串需要严格转义，encoder 层统一处理，禁止业务代码拼字符串。

### 5.3 ClearRank / AllBlocksCleared

`Cleared=true` 的 delta 使用 Lua 脚本原子清理，避免中间态被 Layer F 恢复看到。RedisJSON 命令在 Lua 中通过 `redis.call('JSON.DEL', ...)` 调用：

```lua
-- KEYS[1] = {prefix}kv:worker:{instance}:{rank}
-- ARGV[1] = "{instance}|{rank}|"        （worker field 前缀）
-- ARGV[2] = "{prefix}kv:node:"          （node key 前缀）
for _, h in ipairs(redis.call('SMEMBERS', KEYS[1])) do
  local nkey = ARGV[2] .. h
  local fields = redis.call('JSON.OBJKEYS', nkey, '$.placements')
  if fields and fields[1] then
    for _, f in ipairs(fields[1]) do
      if string.sub(f, 1, string.len(ARGV[1])) == ARGV[1] then
        redis.call('JSON.DEL', nkey, "$.placements['" .. f .. "']")
      end
    end
    local left = redis.call('JSON.OBJLEN', nkey, '$.placements')
    if left and left[1] == 0 then
      redis.call('DEL', nkey)
    end
  end
end
redis.call('DEL', KEYS[1])
return 1
```

（Lua 用法参考 [redis-usage.md](redis-usage.md) §6.2 的 `redis.NewScript` 范式。）

### 5.4 Kafka Offset Commit 的关系

首版：Kafka offset 由 `pkg/cursor/tracker.go` 在 Layer C Commit 后推进，**不等待 Redis flush**。Layer E 独立维护 `kv:kafka_offset:{topic}:{partition}`，代表"Redis 已 durable 的 offset 上界"。Layer F 恢复时以此为起点回放。

结论：即使 Redis 落后，进程崩溃重启后仍能从 Redis-committed offset 补齐；期间的重复事件由 Layer D 幂等（`ApplyBatch` 校验）吸收。

---

## 6. 与 meta-manager Redis 使用范式的对齐

| meta-manager 惯例 | Layer E 采纳方式 |
| --- | --- |
| `kedis.NewKedisWithOptions(resourceName, options)` | 已在 `pkg/redis/client.go`；Layer E 通过 `Client.Commands()` 拿 `redis.Cmdable`，RedisJSON 命令用 `client.Do("JSON.SET", ...)` 透传 |
| KCC 资源名走配置 | 复用 `cfg.Redis.ResourceName`；本层新增 `cfg.RedisSink.Prefix` |
| Lua 脚本保证原子性 | Clear 场景（§5.3，含 `JSON.OBJKEYS/JSON.DEL`）使用 Lua |
| `SetNX + Lua` 分布式锁 | 复用现有 `pkg/leader` 的 lease，不重复造轮子；首版不做 fencing（Q4） |
| 关键写路径重试 + 告警 | flush 走 `MaxRetry=3` + `lucario_redis_flush_failed_total` 告警 |
| 单测 Fake / miniredis | Sink 测试使用 `miniredis`；若其 RedisJSON 支持不足则 fallback 到 real Redis docker |

---

## 7. 配置项

新增到 `pkg/config/config.go`：

```go
type RedisSink struct {
    Enabled         bool          `yaml:"enabled"`
    Prefix          string        `yaml:"prefix"`            // 例 "lucario-dev-"
    Shards          int           `yaml:"shards"`            // 默认 8
    BatchSize       int           `yaml:"batch_size"`        // 默认 256 条 delta
    FlushInterval   time.Duration `yaml:"flush_interval"`    // 默认 200ms
    MaxRetry        int           `yaml:"max_retry"`         // 默认 3
    ChannelCapacity int           `yaml:"channel_capacity"`  // 默认 4096
}
```

对应 yaml：

```yaml
redis:
  resource_name: lucario
redis_sink:
  enabled: true
  prefix: lucario-dev-
  shards: 8
  batch_size: 256
  flush_interval: 200ms
  max_retry: 3
  channel_capacity: 4096
```

---

## 8. Leader 相关

- 只有 leader 才启动 Layer E 的 `Enqueue`；
- Leader 失租时立即停止 sink（丢弃 in-flight delta 是安全的，恢复流程会补齐）；
- **首版不做 fencing（Q4）**。`kv:leader:epoch` key 结构预留，Layer E 每次 flush 前 `GET kv:leader:epoch` 与本地缓存做**非原子比对**，不匹配上报 `lucario_stale_leader_write_suspected_total`，**不阻塞**写入。第二版按需引入 Lua CAS 强 fencing。

---

## 9. 代码落位

| 新文件 | 职责 |
| --- | --- |
| `pkg/kvcache/delta.go` | `StagedDelta` / `PlacementPut` 类型 |
| `pkg/kvsink/sink.go` | 主循环：sharded goroutine + pipeline flush |
| `pkg/kvsink/codec.go` | Delta → RedisJSON 命令映射（`JSON.SET/JSON.DEL` 透传 + JSON path 转义）；Clear Lua 脚本注册 |
| `pkg/kvsink/metrics.go` | Layer E 指标（见 §10） |

`Cache.ApplyBatch / ClearRank` 需要小改：在写锁内、修改索引的同时把 delta 收集到本地切片，锁释放后一次性返回。

Sink 接口示意：

```go
type Sink interface {
    Enqueue(delta kvcache.StagedDelta)  // 由 Layer D 调用，chan 满时阻塞
    Run(ctx context.Context) error      // 启动 shard goroutines
    Ready() bool                        // 首次追平（sink chan 排空 + 无未完成 flush）
    Close() error
}
```

---

## 10. Layer E 关键指标（挂在 Prometheus，Layer F 统一暴露）

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `lucario_redis_ack_lag{shard}` | Gauge | 内存已 apply seq - Redis 已 ack seq |
| `lucario_redis_flush_batch_size` | Histogram | 每次 pipeline 打包的 delta 数 |
| `lucario_redis_flush_duration_seconds` | Histogram | 单次 pipeline 端到端耗时 |
| `lucario_redis_flush_failed_total` | Counter | 最终失败的 flush 次数（重试耗尽） |
| `lucario_redis_sink_queue_depth{shard}` | Gauge | shard chan 当前长度 |
| `lucario_redis_node_bytes_max` | Gauge | 最近一批 flush 中最大 `kv:node:*` JSON 序列化后字节数（Q3 正向 Big Key 监控） |
| `lucario_redis_worker_set_size_max` | Gauge | 最近一批 flush 中最大 `kv:worker:*` Set 的 SCARD（Q3 反向 Big Set 监控） |
| `lucario_redis_node_placements_count` | Histogram | 单个 node 的 placement 数（用于观测热点） |
| `lucario_stale_leader_write_suspected_total` | Counter | Layer E 检测到本地 epoch 与 Redis epoch 不一致的次数（Q4 观测） |

---

## 11. 不做的事情（首版明确边界）

- 不做 Redis 侧的查询（`MatchPrefix` 只走内存）；
- 不做 Redis 写入的强一致（不等待 Kafka commit）；
- 不做 Branch / Generation / 多副本一致性；
- 不做 Big Value 拆分（先监控，超阈值再讨论）；
- 不做 leader fencing 的强校验（仅观测）；
- 不做 Redis 数据自愈（自愈在 Layer F 恢复阶段一次性完成）。

以上边界在下一次协议演进（引入 EngineRunID / Generation）时重新评估。
