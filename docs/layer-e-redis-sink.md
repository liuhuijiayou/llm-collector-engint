# Layer E：Redis Sink 设计方案

## 1. 文档目标

本文设计 Lucario 的 Layer E 首版实现。

Layer E 位于 Layer D（`pkg/kvcache` 内存 PrefixHash 账本）之后，负责把内存账本的**变更**同步写入 Redis，作为**本项目重启时快速恢复内存缓存**用的 snapshot，而不是查询主路径。

> **实现修正（2026-08-02）**：原设计为「异步、批量」写入，实现阶段改为
> **同步**写入。原因见 §1.2 修正 3 与 §2.1。

Redis 的定位（明确）：

- **唯一读者**是本项目自身的 Layer F 恢复流程；
- **不**作为 SoT（source of truth）——对 Lucario 而言，collector 写入的 Kafka 事件流才是可重放事实源；
- **不**服务在线查询、**不**跨项目共享、**不**用于多副本强一致；
- 目标是让进程崩溃/发版重启后**几秒内**从 Redis 拉回内存账本，再靠 Kafka replay 补齐差距。

首版遵循以下原则（与 Layer D 首版对齐，参见 [layer-d-sharded-apply-workers.md](layer-d-sharded-apply-workers.md) §20.7 / §20.8 / §21）：

- 正确性优先；
- 只处理已确认的字段与语义：`BlockStored / BlockRemoved / AllBlocksCleared`、`WorkerKey = (InstanceName, AttnDPRank)`、累计 `PrefixHash`；
- 复用 [redis-usage.md](redis-usage.md) 中 meta-manager 已经跑通的 kedis 接入范式；
- 查询继续走 Layer D 内存索引，Redis 只做持久化；
- 不引入 Generation、Branch Sharding、多版本可见性；
- **原生 Hash**：一个 PrefixNode = 一个 Redis Hash（原定 RedisJSON，实现阶段推翻，见 §1.2）。

Layer E **不负责**：查询请求、恢复流程（在 Layer F）、跨 leader 一致性（首版仍是单 leader 写，且不做 fencing）。

### 1.1 四项待确认问题的最终结论

> **实现修正（2026-08-02）**：下表的 Q1 与 Q2 在实现阶段被推翻。
> 它们假设的能力在快手内部封装（kedis / fwkafka）上不存在。
> 详见 §1.2。

| 编号 | 问题 | 结论 |
| --- | --- | --- |
| Q1 | Kafka offset commit 是否强等待 Redis flush？ | ~~否~~ → **是**（见 §1.2 修正 3） |
| Q2 | 采用 RedisJSON 还是原生 KV/Hash？ | ~~RedisJSON~~ → **原生 Hash**（见 §1.2 修正 2） |
| Q3 | 单节点 value 体积上限？ | **首版不做拆分**，保留 Big Key 监控与告警阈值 |
| Q4 | 首版是否引入 Leader Fencing？ | **否**。`kv:leader:epoch` 结构预留，仅上报 `lucario_stale_leader_write_suspected_total` 观测，不阻塞写入 |

### 1.2 实现阶段的六项修正

以下修正经代码级核验确认，已在实现中落地：

| # | 本文原方案 | 实际方案 | 原因 |
| --- | --- | --- | --- |
| 1 | `SCAN kv:node:*` 遍历全库 | 新增 `kv:workers` 注册表，`SMEMBERS` + `SSCAN` 精确枚举 | kedis 的 `Scan` 是永远返回 `ErrKedisNotSupport` 的桩函数（`kedis/commands.go:192`），能编译、仅运行时失败 |
| 2 | RedisJSON（一个 node = 一个 JSON key） | **原生 Hash**（一个 node = 一个 Hash） | kedis 未封装任何 `JSON.*` 命令；本地无 RedisJSON 环境（无 docker/redis-server，miniredis 也无 JSON 模块），整层无法单测 |
| 3 | Kafka commit 不等 Redis flush（Q1） | **同步等待 flush 成功后才返回 Ack** | fwkafka 不暴露 seek（`KSConsumerSession` 仅 3 个方法），`kv:kafka_offset` 无法作为重放起点；异步会每次崩溃丢 `C−R` 条事件 |
| 4 | — | Sink `MaxRetry` 默认 10（累计约 20s） | Sink 先吸收常见 Redis 抖动；失败上抛后 Consumer 持续退避且不提交 offset |
| 5 | `kv:cursor` 只存 `SeqHi` | 存 `"{state}\|{seq}"` | 只有序号无法区分 healthy（可接下一条）与 stale（须等 Clear Barrier），误判会把不可信事件应用进索引 |
| 6 | Clear 用 Lua 脚本（§5.3） | **删除 Lua**，用 `StagedDelta.Drops` 直接 `HDEL` | `cache.go:197` 精确知道删了哪些 `(hash, medium)`，无需回查；Lua 里 `SMEMBERS` 拉百万成员会阻塞 Redis 主线程数百毫秒 |

Consumer 改为 **Leader-only + 稳定 group**：group 名不包含 Pod 序号，只有获得
leader lease 的实例恢复 snapshot 并启动 Consumer；接任者使用同一 group 从已提交
offset 继续。处理过程中失租会返回 `Retry`，禁止把未写 Redis 的消息标记为成功。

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
    └──► StagedDelta ──► Layer E: Redis Sink（仅 leader）
                              │
                              ▼
                          Redis (snapshot, 原生 Hash)
```

**关键写入顺序**（实现修正后）：

```text
Layer C 判定可信
→ Layer D Stage（复制本 batch 触及节点，计算 StagedDelta，不修改正式内存）
→ Layer E 同步 flush 到 Redis（**等待成功**）
→ Layer D Apply/Clear 正式提交内存
→ Layer C Commit Cursor
→ 返回 Ack → Kafka offset 前进
```

### 2.1 核心不变量：C ≤ R

定义两个 per-partition 的 Kafka offset：

- **C** = consumer group 已提交的 offset；
- **R** = Redis 中的数据反映到哪个 offset（durable watermark）。

重启后的重放起点 **S = C**，且不可配置——`fwkafka` 完全封装了 sarama，
`KSConsumerSession` 只有 `Commit` / `MarkOffsetByContext` / `Context` 三个方法，
不提供 seek；`IsFirstConsumeOldest` 仅对「新 groupID 首次消费」生效。

因此必须保证 **`C ≤ R`**：若 `C > R`，则 `R+1..C` 的事件永久丢失——
Kafka 认为已消费不会重投，Redis 里又没有痕迹。其后果并非「少一点数据」：
`nodes` 是增量累积状态，丢一批 `BlockStored` 后那些 hash 永不在索引里，
而 Layer C 会因 sequence 不连续把整流打成 `StateStale`（`tracker.go:131`），
**忽略所有增量直到引擎下次重启发 `AllBlocksCleared`**。

同步等待之所以能推迟 offset：Consumer 已启用 `ManualCommit + ManualMark`，
只有 `Handle` 返回 Ack/明确 Drop 且再次确认 lease 有效后，才调用
`MarkOffsetByContext` 和同步 `Commit`；Retry 或失租均不标记 offset。

### 2.2 重试窗口必须大于上层

Sink 自身的 `MaxRetry` 默认取 **10**（累计约 20s），优先在 Sink 层吸收 Redis
主从切换与网络抖动。若最终仍失败，错误上抛到 Consumer；Consumer 会持续退避，
且使用手动标记保证该消息的 Kafka offset 不会在 Redis 成功前推进。

---

## 3. StagedDelta 数据结构

Layer D 在写锁释放前构造一个纯值型 delta 供 Layer E 消费，避免共享指针与再加锁：

```go
// pkg/kvcache/delta.go

// StagedDelta 描述一次 ApplyBatch / ClearRank 对内存账本的净变更。
type StagedDelta struct {
    Worker      WorkerKey
    Puts        []PlacementPut  // 新增 / 刷新的 (PrefixHash, Medium)
    Drops       []PlacementDrop // 精确到 medium 的删除（使 Clear 免于 Lua）
    Cleared     bool            // true 表示 ClearRank(worker)
    SeqHi       uint64          // 本 delta 覆盖到的 engine_seq 高水位
    CursorState string          // Layer C 状态，与 SeqHi 一起持久化
}

// PlacementPut 描述某个 worker/medium 在某个 PrefixHash 上的一次上架。
type PlacementPut struct {
    Hash       PrefixHash
    ParentHash *PrefixHash // nil 表示根前缀
    Medium     string
    UpdatedAt  time.Time
}

// PlacementDrop 描述某个 worker 在某个 PrefixHash 上的一次下架。
type PlacementDrop struct {
    Hash        PrefixHash
    Media       []string // 精确的 medium 列表，无需回查 Redis
    NodeRemoved bool     // 节点是否已无任何 placement
}
```

改造点：

- `Cache.StageBatch` / `StageClearRank` 在临时视图中构造 delta，不修改正式内存；
- Redis 成功后才调用 `Cache.ApplyBatch` / `ClearRank` 提交正式内存；
- Service 用全局 mutation lock 串行化 Stage → Flush → Commit，查询不持有该锁。

与原设计的两处差异：`Removes []PrefixHash` 改为 `Drops []PlacementDrop`
（精确到 medium，是删除 Lua 的前提）；`SeqLo` 删除（无消费者），
新增 `CursorState`（§1.2 修正 5）。

---

## 4. Redis Key Schema（原生 Hash）

> 实现修正：本节已从 RedisJSON 改为原生 Hash（§1.2 修正 2），
> 并删除了 `kv:kafka_offset`（§1.2 修正 3）。

统一走 `cfg.RedisSinkPrefix + "kv:"` 前缀，便于按环境隔离（对齐 [redis-usage.md](redis-usage.md) §4）：

| Key | 类型 | 用途 |
| --- | --- | --- |
| `{prefix}kv:node:{hash}` | **Hash** | 一个 PrefixNode：`__parent` + 每条 placement 一个 field |
| `{prefix}kv:worker:{instance}:{rank}` | Set | 该 worker 拥有 placement 的 `PrefixHash` 集合（**节点枚举目录**） |
| `{prefix}kv:workers` | Set | 成员为 `"{instance}\|{rank}"`，**新增**，替代不可用的 `SCAN` |
| `{prefix}kv:cursor:{instance}:{rank}` | String | `"{state}\|{sequence}"`，例 `"healthy\|42"` |
| `{prefix}kv:leader:epoch` | String | Leader 更替 epoch，首版仅用于观测（Q4） |

已删除 `kv:kafka_offset:{topic}:{partition}`：改为同步 flush 后 `C ≤ R` 恒成立，
不再需要独立的 recovery watermark，而框架也不提供 seek 能力来消费它。

### 4.1 `kv:node:{hash}` 的 Hash 结构

```text
kv:node:102
  __parent           → "101"                  父 hash；**空串表示根节点**
  engine-1|0|GPU     → "1785585600"           placement 的 UpdatedAt（Unix 秒）
  engine-1|0|CPU     → "1785585601"
  engine-2|1|GPU     → "1785585602"
```

三项关键编码约束（实现中均有对应单测）：

1. **根节点必须存空串，不可用 `"0"`**。`PrefixHash` 底层是 `int64`，`0` 是合法取值；
   用 `"0"` 会使恢复时无法区分「根节点」与「父 hash 恰好是 0」，而
   `query.go:37` 的链式校验依赖 `*node.ParentHash == hashes[i-1]`，判错即查询错。
2. **`__parent` 不会与 placement field 撞名**。placement field 形如
   `"{instance}|{rank}|{medium}"`，**必含至少两个 `|`**（`WorkerKey` 与 medium 禁含 `|`），
   而 `__parent` 不含 `|`。「不含 `|` 的 field」这一命名空间永久属于元数据。
3. **判断节点是否为空用 `HLEN == metaFieldCount`**（当前为 1，即只剩 `__parent`），
   而不是与 0 比较。新增元数据字段时必须同步更新该常量。

时间戳存 Unix 秒（10 字节）而非 RFC3339（20 字节）：`UpdatedAt` 仅用于观测、
不参与判定，紧凑编码能把单节点触顶 Big Key 阈值前可容纳的 placement 数提高约 40%。

### 4.2 Big Value / Big Set 监控（Q3）

覆盖**两个方向**的 Big Key 风险：

**(a) 正向 — 单节点 Hash 体积**

- 单个 `kv:node:{hash}` 的 field 数**软阈值 100k / 硬报警 500k**；
- Layer E 每次 flush 上报涉及节点的最大 field 数；
- 达到硬阈值触发拆分方案讨论（备选：按 medium 或 worker range 二次分片）；
- Unix 秒时间戳编码已把可容纳的 placement 数相比 RFC3339 提高约 40%。

**(b) 反向 — 单 worker Set 大小**

`kv:worker:{instance}:{rank}` 这类反向索引 Set 也可能变胖：一个热点 worker 可能缓存过百万级 hash（例如显存 100 万 block 的大模型实例）。Big Set 的问题：

- 集群 slot 迁移时单 key 无法拆分，`MIGRATE` 卡住甚至超时；
- RDB dump / AOF rewrite 时该 key 拖慢子进程；
- Layer F 恢复时 `SSCAN` 需要更多轮次（已用 `COUNT` 分页缓解）。

原方案担心的「Clear 场景 Lua 里 `SMEMBERS` 一次拉回全部 hash 阻塞主线程数百 ms」
已随 Lua 删除而消失（§5.3）。

**监控**：Layer E 按 `WorkerSetSampleRate` 采样 `SCARD` 上报最大值；
Layer F 在恢复时上报 `WorkerSetMax`。

**阈值**：软 100k / 硬 500k。触发后备选方案：按 hash range 二次分片
`kv:worker:{i}:{r}:{shard}`（例如 `hash & 0xff` 作为 shard 后缀），拆成 256 份。

---

## 5. 写入策略

> **实现修正**：从「异步 chan + 批量 flush」改为「**同步** flush + 按 worker 分片串行」。

```text
Layer D StageBatch / StageClearRank → StagedDelta（正式内存不变）
                          │
                          ▼
         Sink.Flush（**同步阻塞**，按 WorkerKey 取分片锁）
                          │
                          ▼
         go-redis Pipeline：HSET / HDEL / SADD / SREM / DEL（幂等业务写）
                          │
                          ▼
         成功后：空节点回收 → 单独 SET cursor → metrics → 返回 nil
                          │
                          ▼
         Layer D Apply/Clear → commit cursor → Kafka Commit
```

关键要求：

1. **按 worker 分片串行**：同一 `WorkerKey` 的 delta 必须串行，避免
   `Store→Remove→Store` 乱序覆盖。实现为 `shardIndex = fnv(WorkerKey) % Shards`
   对应的 `sync.Mutex`（而非 goroutine + chan，因为已改同步）。
2. **不假设跨分片原子性**：生产 Redis 由 Proxy 路由到多个 Master。在未确认
   Proxy 的 `MULTI/EXEC` 约束前只使用普通 `Pipeline` 降低往返，不把它视为事务。
   一批命令可能部分成功，但不能出现数据永久丢失。
3. **幂等**：`HSET/HDEL/SADD/SREM/SET` 均天然幂等，因此重试安全。
   `parent` 冲突由 Layer D 拒绝，Redis 永远只接受已通过校验的值。
4. **重试**：指数退避，`MaxRetry` 默认 **10**（§2.2 说明为何不是 3）。最终失败
   向上报错，使调用方返回 `Retry` 且**不推进 cursor**。
5. **Backpressure**：同步模式下天然存在——Redis 慢就直接阻塞消费，
   内存不可能无界领先 Redis。无需 chan 容量配置。

### 5.1 StagedDelta → Hash 命令映射

> 实现修正：全部改为原生 Hash 命令（§1.2 修正 2）。

**追加/刷新一条 placement**（`Puts` 路径）：

```text
HSET  {prefix}kv:node:{hash}  __parent  "<P 或空串>"
HSET  {prefix}kv:node:{hash}  "<instance>|<rank>|<medium>"  "<unix 秒>"
SADD  {prefix}kv:worker:{instance}:{rank}  <hash>
SADD  {prefix}kv:workers  "<instance>|<rank>"
```

`HSET __parent` 每次都写：它是幂等的，且 Layer D 已保证同一 hash 的 parent 不冲突。
这比先 `HEXISTS` 再决定少一次往返。

**删除某 worker 在某 hash 上的若干 medium**（`Drops` 路径）：

```text
HDEL  {prefix}kv:node:{hash}  "<instance>|<rank>|<m1>"  "<instance>|<rank>|<m2>"  ...
SREM  {prefix}kv:worker:{instance}:{rank}  <hash>
DEL   {prefix}kv:node:{hash}                     （仅当 NodeRemoved）
```

`Drops` 自带精确的 medium 列表（来自 `cache.go:197`），因此**无需回读 Redis**。

**Delta 尾部**：

```text
SET  {prefix}kv:cursor:{instance}:{rank}  "<state>|<SeqHi>"
```

cursor 不与业务命令放进同一个 Pipeline。执行顺序固定为：业务 Pipeline 明确成功、
空节点回收成功、最后单独 `SET cursor`。如果任何业务命令失败或 timeout，cursor
不推进且 Kafka 不 ACK；重投会重复执行整批幂等写。如果 cursor 已执行但响应
timeout，重投同样安全。

不再写 `kv:kafka_offset`（§1.2 修正 3）。

### 5.2 空节点回收

`NodeRemoved` 由 Layer D 内存侧判定。为防内存与 Redis 短暂不一致导致节点残留，
Sink 在 flush 后对涉及的 hash 执行一次 `HLEN`，若等于 `metaFieldCount`
（即只剩 `__parent`）则 `DEL`。这保证了 Layer F 依赖的关键不变量：
**「所有 worker Set 的并集」恒等于「所有 node」**，从而可以用反向索引替代 `SCAN`。

### 5.3 ClearRank / AllBlocksCleared

> **实现修正：Lua 脚本已删除（§1.2 修正 6）。**
>
> `Cache.ClearRank` 在删除时精确知道动了哪些 `(hash, medium)`（`cache.go:197`），
> 并把这些信息原封不动放进 `StagedDelta.Drops`。Layer E 因此只需执行普通的
> `HDEL` + `SREM` + `DEL`，**无需回查 Redis 反向索引，也无需 Lua**。
>
> 这同时消除了原方案的一个真实风险：Lua 里 `SMEMBERS` 一次拉回百万级成员会
> 阻塞 Redis 主线程数百毫秒——本文 §4.2(b) 自身就担心此点。

Cleared 的 delta 执行：

```text
对 Drops 中每个 hash：
  HDEL {prefix}kv:node:{hash}  "{i}|{r}|{m1}" "{i}|{r}|{m2}" ...
  SREM {prefix}kv:worker:{i}:{r}  {hash}
  DEL  {prefix}kv:node:{hash}          （当 NodeRemoved）
最后：
  DEL  {prefix}kv:worker:{i}:{r}
  SREM {prefix}kv:workers  "{i}|{r}"
  SET  {prefix}kv:cursor:{i}:{r}  "healthy|{seq}"
```

这里不承诺跨 key 原子性。进程可能在 Clear 的部分命令完成后崩溃；由于 cursor
仍停留在旧序号，稳定 Consumer Group 会让新 leader 重放同一事件，幂等命令最终
收敛到完整状态。若未来要求在线读者看不到中间态，必须先确认 Proxy 的同分片事务、
hash tag 或 Lua 能力，不能直接依赖 `TxPipeline`。

### 5.4 Kafka Offset Commit 的关系

> **实现修正（§1.2 修正 3）**：不再维护 `kv:kafka_offset`。

Layer E 的 flush 同步完成后，Layer C 才 Commit Cursor，`Handle` 才返回 Ack；
Consumer 在再次确认 lease 有效后才 `MarkOffsetByContext` 并同步 `Commit`。
因此 `C ≤ R` 恒成立，`S = C ≤ R` 自动满足不丢数据的前提，无需独立的
recovery watermark，也无需 seek 能力。

恢复时 `C..R` 区间是重复事件，由双层去重吸收：Layer C 判 `DecisionDuplicate`
直接 Ack；即使漏判，Layer D 的 `ApplyBatch` 本身也是幂等的。

---

## 6. 与 meta-manager Redis 使用范式的对齐

| meta-manager 惯例 | Layer E 采纳方式 |
| --- | --- |
| `kedis.NewKedisWithOptions(resourceName, options)` | 已在 `pkg/redis/client.go`；Layer E 通过 `Client.Commands()` 拿 `redis.Cmdable`，仅用原生 Hash/Set 命令 |
| KCC 资源名走配置 | 复用 `cfg.RedisResource`；本层新增 `cfg.RedisSinkPrefix` |
| Lua 脚本保证原子性 | 当前**不使用 Lua，也不依赖跨分片事务**（§5.3）；`Drops` 自带精确信息，普通 Pipeline + 幂等重试保证最终收敛 |
| `SetNX + Lua` 分布式锁 | 复用现有 `pkg/leader` 的 lease；首版不做 fencing（Q4） |
| 关键写路径重试 + 告警 | flush 走 `MaxRetry=10` + `FlushFailed` 计数器告警 |
| 单测 Fake / miniredis | Sink 与 Loader 测试均使用 `miniredis`（改用原生 Hash 后完全可行，无需 docker） |

附加一项本项目特有的工程约束：**`pkg/kvsink` 与 `pkg/kvrecover` 均不得导入
`pkg/redis`**，而是各自定义所需的最小 `Commands` 接口。原因：`pkg/redis` 传递
引入 kedis → `internal/kess`，而后者的 `init()` 在缺少 kess-agent 配置时直接
`Fatalf`（`internal/kess/kess.go:44`），使整个包无法在本地单测。

---

## 7. 配置项

> 实现修正：本项目 `pkg/config` 使用 `sigs.k8s.io/yaml` 严格解析 Kconf，
> 保留 JSON tag，并采用平铺字段而非嵌套 struct，以对齐既有风格。

新增到 `pkg/config/config.go` 的 `Runtime`：

```go
// Layer E：Redis Sink。指针类型以区分「未配置」与「显式关闭」。
RedisSinkEnabled  *bool  `json:"redis_sink_enabled"`   // 默认 true
RedisSinkPrefix   string `json:"redis_sink_prefix"`
RedisSinkShards   int    `json:"redis_sink_shards"`    // 默认 8
RedisSinkMaxRetry int    `json:"redis_sink_max_retry"` // 默认 10

// Layer F：Recovery。
RecoveryEnabled         *bool `json:"recovery_enabled"`            // 默认 true
RecoveryScanBatchSize   int64 `json:"recovery_scan_batch_size"`    // 默认 500
RecoveryLoadConcurrency int   `json:"recovery_load_concurrency"`   // 默认 4
RecoveryPipelineDepth   int   `json:"recovery_pipeline_depth"`     // 默认 500
RecoveryTimeoutSeconds  int   `json:"recovery_timeout_seconds"`    // 默认 300
CatchUpFreshnessSeconds int   `json:"catchup_freshness_seconds"`   // 默认 5
CatchUpIdleSeconds      int   `json:"catchup_idle_seconds"`        // 默认 3
```

`BatchSize` / `FlushInterval` / `ChannelCapacity` 已删除：同步 flush 没有攒批窗口。

**一项配置组合被显式拒绝**：`redis_sink_enabled=true` 且 `recovery_enabled=false`。
这会让进程重启后从空账本开始，并立刻把空状态刷回 Redis，等于主动销毁唯一的
恢复数据源。校验位于 `Runtime.validateLayerEF()`。

---

## 8. Leader 相关

- Redis 写入由 `kvcache.Service.flush` 中的 `isLeader` 门控（见 §1.2 末尾）；
  只有获得 lease 的实例启动 Consumer；
- Leader 失租后 `flush` 返回 `Retry` 且不标记 Kafka offset，主流程随即退出服务；
  下一任 Leader 重新加载 snapshot，并使用稳定 group 重放未提交消息；
- **首版不做 fencing（Q4）**。`kv:leader:epoch` key 结构预留，`CheckLeaderEpoch`
  做**非原子比对**，不匹配则计数 `StaleLeaderWriteSuspected`，**不阻塞**写入。

---

## 9. 代码落位

| 文件 | 职责 |
| --- | --- |
| `pkg/kvcache/delta.go` | `StagedDelta` / `PlacementPut` / `PlacementDrop` 类型 |
| `pkg/kvcache/restore.go` | Layer F 的回填入口 `Restore` 与 `Snapshot`（含不变量校验） |
| `pkg/kvsink/redis.go` | 最小 `Commands` 接口（刻意不导入 `pkg/redis`，见 §6） |
| `pkg/kvsink/codec.go` | key / field 编解码纯函数 |
| `pkg/kvsink/sink.go` | 同步 `Flush` + 分片锁 + 重试 + 空节点回收 |
| `pkg/kvsink/export.go` | 向 Layer F 导出编解码能力，避免两侧各写一份 |
| `pkg/kvsink/metrics.go` | Layer E 指标（原子计数器，见 §10） |

Sink 接口（`pkg/kvcache/interface.go`）：

```go
// Sink 由 Layer E 实现。Flush 必须同步完成——它是 C ≤ R 的实现点。
type Sink interface {
    Flush(delta StagedDelta) error
}
```

与原设计的差异：没有 `Enqueue` / `Run` / `Ready` / `Close`。同步模型下不需要
后台 goroutine，也不需要单独的 readiness——追平判定归 Layer F 的 Coordinator。

---

## 10. Layer E 关键指标

> 实现修正：首版**不引入 Prometheus 依赖**，用 `sync/atomic` 计数器 +
> `Metrics.Snapshot()` 暴露，由 Layer F 的 healthz 统一输出。

| 字段 | 含义 |
| --- | --- |
| `FlushTotal` | flush 调用总次数 |
| `FlushFailed` | 重试耗尽后仍失败的次数（**核心告警项**） |
| `FlushRetries` | 重试次数累计 |
| `FlushDurationNanos` | 累计耗时，除以 `FlushTotal` 得均值 |
| `PutsTotal` / `DropsTotal` / `ClearsTotal` | 各类变更的累计条数 |
| `NodesReclaimed` | 空节点回收次数 |
| `WorkerSetSizeMax` | 采样到的最大 `kv:worker:*` SCARD（Q3 反向 Big Set 监控） |
| `NodeFieldsMax` | 采样到的最大 `kv:node:*` HLEN（Q3 正向 Big Key 监控） |
| `StaleLeaderWriteSuspected` | 本地 epoch 与 Redis epoch 不一致的次数（Q4 观测） |

已删除 `lucario_redis_ack_lag`：同步 flush 后该值恒为 0，失去意义。
已删除 `lucario_redis_sink_queue_depth`：没有队列了。

---

## 11. 不做的事情（首版明确边界）

- 不做 Redis 侧的查询（`MatchPrefix` 只走内存）；
- ~~不做 Redis 写入的强一致（不等待 Kafka commit）~~ →
  **已改为同步等待**（§1.2 修正 3）；
- 不做 Branch / Generation / 多副本一致性；
- 不做 Big Value 拆分（先监控，超阈值再讨论）；
- 不做 leader fencing 的强校验（仅观测）；
- 不做 Redis 数据自愈（自愈在 Layer F 恢复阶段一次性完成）；
- 不引入 Prometheus endpoint（用原子计数器，零新依赖）。

以上边界在下一次协议演进（引入 EngineRunID / Generation）时重新评估。
