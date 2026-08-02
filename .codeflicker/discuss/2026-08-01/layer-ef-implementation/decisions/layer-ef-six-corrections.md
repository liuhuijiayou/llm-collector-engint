# 决策记录：Layer E / F 实现方案对设计文档的六项修正

> 日期：2026-08-01 | 状态：待用户最终确认
> 相关文档：`docs/layer-e-redis-sink.md`、`docs/layer-f-recovery-observation.md`

## 背景

设计文档按「标准开源 Redis + 标准 Kafka 客户端」编写，但项目实际使用快手内部封装
（`kedis` / `fwkafka`），这两层封装出于运维安全考虑砍掉了部分能力。经代码级核验，
文档中有六处方案在当前基础设施上无法落地或存在正确性缺陷。

---

## D1：放弃 `SCAN`，改用 worker 注册表枚举

### 证据
`kedis` 的 `Scan` 是永远返回错误的桩函数（`kedis/commands.go:192`）：
```go
// Scan kcc NotSupport
func (ke *Kedis) Scan(cursor uint64, match string, count int64) *redis.ScanCmd {
	err := fmt.Errorf("%w. use KccScan instead", ErrKedisNotSupport)
	cmd.SetErr(err)
	return cmd
}
```
危险性：**能编译、`go vet` 不报错，仅运行时失败**。按文档硬写会在首次 leader 恢复时静默失败。

替代品 `KccScan(shardIdx, ...)` 需显式分片下标，且 kedis 自身单测注释表明
「infraCppRedisStagingTest1 这个资源是 proxy，**且**支持 kcc_scan」——即非所有 KCC 资源都支持。

### 决策
新增全局 `{prefix}kv:workers` Set（成员 `"{instance}|{rank}"`），恢复走三层精确查询：
`SMEMBERS kv:workers` → 逐 worker `SSCAN kv:worker:{i}:{r}` → 按 hash 批量 `HGETALL`。

可行性依据：`SMembers`(:577)、`SScan`(:201)、`HGetAll`(:385) 在 kedis 中均原生支持
（仅**全局** `Scan` 被禁，`SScan` 可用）。

### 理论保证
`cache.go:203` 强制「无 placement 的 node 立即回收」，故
**「所有 worker Set 的并集」== 「所有 node」**，反向索引本身即完备目录。

### 否决方案
- `KccScan` 遍历分片：泄漏 Redis 分片拓扑到业务逻辑，扩容时行为变化，且资源支持性未知
- 按文档写 `SCAN`：运行时必然失败

---

## D2：放弃 RedisJSON，改用原生 Hash

### 证据
- kedis 对支持的命令均有包装方法（`SAdd`/`HGetAll` 都有），**`JSON.*` 一个都没有**
- 文档 §1.1 称「kedis 平台已启用模块」，但代码中无任何依据
- 本地无法验证：`docker` / `redis-server` 均未安装；`miniredis` 的 `cmd_*.go` 无 JSON 实现
- kedis 未暴露 `Do()` 透传（文档 §5.2 假设有），只能类型断言或走 `TxPipeline().Do()`，
  后者绕开了 kedis 的分片路由与权重容错

### 决策
一个 `PrefixNode` = 一个 Redis Hash：
```text
kv:node:{hash}
  __parent        → 父 hash 的十进制字符串，空串表示根节点
  {inst}|{rank}|{medium} → UpdatedAt 的 Unix 秒
```

### 理由
`Placements` 本就是扁平的 `map[PlacementKey]Placement`，**天生是 Hash 的形状**；
套 JSON 反而增加 path 转义复杂度与出错面。且文档 §4.2(a) 自己把
「把 placements 剥离回原生 Hash」列为 Big Key 逃生方案——直接从 Hash 起步等于跳过一次必然返工。

### 关键编码约束
1. **根节点必须用空串，不能用 `"0"`**：`PrefixHash` 是 `int64`，`0` 是合法 hash 值。
   用 `"0"` 会导致恢复时无法区分「根节点」与「父 hash 恰为 0」，
   而 `query.go:37` 依赖 `*node.ParentHash == hashes[index-1]` 做链式校验，判错即查询结果错误。
2. **`__parent` 不会与 placement field 撞名**：placement field 必含 ≥2 个 `|`
   （文档 §4.1 规定 WorkerKey 与 medium 禁含 `|`），`__parent` 不含 `|`。
   「不含 `|` 的 field」这一命名空间永久属于元数据。
3. **时间戳存 Unix 秒**：`UpdatedAt` 仅用于观测，不参与判定。
   10 字节 vs RFC3339 的 20 字节，把 200KB 硬阈值下的 placement 上限从约 2500 推高到约 3500。
4. **判断 node 是否为空用 `HLEN == 1`**（只剩 `__parent`）而非 `== 0`。
   建议定义具名常量，避免未来新增元数据字段时漏改。

---

## D3：核心不变量 C ≤ R —— 改为同步确认 flush（推翻文档 Q1）

### 术语
| 符号 | 含义 |
| --- | --- |
| C | Kafka consumer group 已提交的 offset |
| R | Redis 数据反映到的 offset（durable watermark） |
| S | 重启后的重放起点 |

### 两种「落后」
- `HighWatermark − R`：**无害**，必然存在（引擎持续产事件），重放可补
- `C − R`：**致命**，即每次崩溃的丢数据量，恰等于文档 §10 的 `lucario_redis_ack_lag`

### 缺陷
文档 Q1 决定「Kafka commit 不等 Redis flush」，打算用 `kv:kafka_offset` 作为恢复起点补救。
但 `fwkafka` 不暴露 seek —— `KSConsumerSession` 仅有 `Commit` / `MarkOffsetByContext` / `Context`
（`kafka/consumer.go:187-202`），底层 `ksarama.ConsumerGroupSession` 为私有字段，
框架注释明言「为了收敛, 不把 ConsumerGroupSession 开放给用户」。
`IsFirstConsumeOldest` 仅对「新 groupID 首次消费」生效，对长期运行的 group 无效。

**故 S = C 是框架唯一行为，不可配置。** 于是：
```
C = 1000, R = 950  →  S = 1000 > R+1  →  offset 951..1000 永久丢失
```

### 为何遗漏致命
`nodes` 是增量累积状态，非可重算的派生值。丢一批 `BlockStored` 后：
- 那些 hash 永远不在索引里
- 后续 `BlockRemoved` 静默失败（`cache.go:192`）
- Layer C 因 sequence 不连续将整流打成 `StateStale`（`tracker.go:131`），
  **忽略所有增量直到引擎下次重启发 `AllBlocksCleared`**

对跑数天不重启的推理实例，等于该 worker 索引报废。

### 决策
既然 S 无法拉回，就让 R 追上 C。写入顺序改为：
```text
Layer D 应用 batch + 构造 StagedDelta
→ Layer E flush 到 Redis（等待成功）        ← R 前进
→ Layer C CommitApply                       ← 顺序关键，见下
→ 返回 events.Ack → offset mark             ← C 前进
```
`C ≤ R` 恒成立，`S = C ≤ R` 满足不变量。**`kv:kafka_offset` key 变多余，seek 需求消失。**

### 实现要点
1. **不需要改 `pkg/consumer`**。`consumer.go:216` 的 `process()` 返回成功后才
   `complete()` → `committer.mark()` → `MarkOffsetByContext`。
   只需让 `handleApply` 在 flush 确认后才返回 `Ack`，顺序保证自动成立。
2. **flush 必须在 `CommitApply` 之前**：
   - flush 成功、commit 失败 → 重投时判 `DecisionApply`，重走一遍（幂等，仅多一次写）
   - commit 成功、flush 失败 → 重投时判 `DecisionDuplicate` 直接 Ack，**那批 delta 永久不进 Redis**
3. **三条路径都要改**，易漏：
   - `handleApply`(:163)
   - `handleSynthetic`(:174) —— synthetic 也改了内存
   - `handleClearBarrier`(:151) —— **最关键**：内存清了、Redis 没清、崩溃 →
     恢复后 Redis 把已删数据重新载入，且 cursor 是 Healthy（`tracker.go:189`）无任何异常信号，
     `MatchPrefix` 返回不存在的 placement。**静默正确性错误，比丢事件更难排查。**
4. flush 失败返回 `events.Retry`（`consumer.go:123` 有 100ms 起、上限 5s 的指数退避），
   替代文档 §5 的「dead-letter 日志、不阻塞主链路」——后者本质是静默丢数据。

---

## D4：单 partition 串行导致的吞吐问题（文档未涉及）

### 问题
`consumer.go:201` 的 `run()` 是**每个 typeName 一个 goroutine 串行处理**：
```go
if !s.claim.process(event.value, event.ctx, s.session, event.handle) { return }
s.complete(event)
```
而所有 KV 消息的 typeName 均为 `events.TypeKV`（`consumer.go:84`），
故**单 partition 内只有一个 goroutine 跑 `handleApply`**。

采用 D3 的同步等待后，Layer E 每次只会收到 1 个 delta，
需等 `FlushInterval=200ms` 超时才刷 → **吞吐降至约 5 条/秒**。

### 决策
首版采用「收到 delta 立即 flush」（不等批），依赖 Redis pipeline 的单次往返
（内网通常 <1ms）。上线后以 `lucario_redis_flush_duration_seconds` 观测。

### 备选（第二步，按需）
让 `typeName` 带上 rank，使同 partition 内跨 rank 并行。
安全性依据：Layer C 按 `(instance, rank)` 独立判序，跨 rank 本无顺序要求。
但改动了 Kafka 消费并发模型，风险较高，故不进首版。

---

## D5：Layer C cursor 必须持久化 state，不只是 SeqHi

### 问题
`cursor.Tracker.entries` 是纯内存（`tracker.go:78`）。若不恢复，重放第一条消息时命中
`tracker.go:112`：
```go
if current.state == StateUninitialized {
	t.entries[key] = entry{state: StateStale}
	return Evaluation{Decision: DecisionGap}
}
```
**每个 worker 立即进入 Stale，忽略一切增量事件**，直到引擎重启发 `AllBlocksCleared`。
内存里躺着从 Redis 恢复的数据但永不更新 —— 比崩溃更隐蔽的故障。

文档 §4/§5.1 的 `kv:cursor:{instance}:{rank}` 只存 `SeqHi` 一个数字。
读回 `42` 无法判断该流是 `StateHealthy`（可接 43）还是 `StateStale`（须等 Clear Barrier）。
**误判为 Healthy 会把不可信事件应用进去，污染索引。**

### 决策
改为同时编码状态：`kv:cursor:engine-1:0 → "healthy|42"` / `"stale|42"`。

### 附注
`StagedDelta.SeqLo/SeqHi` 文档写 `int64`，但 `Evaluation.Sequence` 与
`entry.lastSequence` 均为 `uint64`。持久化字段建议统一为 `uint64`。

### 关键辨析：sequence ≠ offset
| | 引擎 sequence | Kafka offset |
| --- | --- | --- |
| 生成方 | sglang 引擎自身 | Kafka broker |
| 载体 | `KafkaKVEventMessage.Sequence` | `MessageContext.Offset` |
| 编号域 | 每 `(instance, rank)` 一套 | 每 `(topic, partition)` 一套 |
| 引擎重启后 | **会重置** | 永不重置 |
| 归属层 | Layer C | Layer A |

Kafka 按 `InstanceName` 分区，一个 partition 混合该实例所有 rank，
故**二者不可互推**。cursor 不能替代 offset 定位重放起点；两者必须都恢复：
- 只恢复 offset → 全流 Stale，缓存冻结
- 只恢复 cursor → 不知从何重放

`lastSequence` 的精确语义是「已成功应用且连续无洞的最高引擎序号」。
例外：`sequence == 0` 的 synthetic 事件会应用但**不推进** cursor（`tracker.go:104`）。

---

## D6：Redis 侧反向索引的真实职责是「枚举目录」

### 论证
**只存 workerHashes 不可行**：丢 `ParentHash` 使 `query.go:37` 的链式校验立即 break，
`MatchedBlocks` 永远为 1，前缀匹配能力归零；丢 `Medium` 使 `WorkerPrefixMatch.Media` 为空。
无法靠重放补回 —— 老 hash（几小时前建立、之后无新事件）的 parent 永久缺失，
而这些恰是最有价值的长期缓存前缀。

**只存 nodes 亦不可行**：信息虽完备（可一次遍历反推 workerHashes），
但 `SCAN` 被禁，无法枚举 node。

### 结论
Redis 侧反向索引的**唯一不可替代职责是充当 node 的枚举目录**，
次要职责是一致性校验（文档 §4）与 Clear 半途崩溃的残留检出。

**Clear 不需要它**：`cache.go:197` 精确知道删了哪些 `(hash, medium)`，
可原封不动放进 `StagedDelta`，Layer E 直接 `HDEL`。
故**可删除文档 §5.3 的 Clear Lua 脚本**——该脚本用 `SMEMBERS` 拉取百万成员 Set
会阻塞 Redis 主线程数百毫秒（文档 §4.2(b) 自己也担心此点）。

### 否决方案
按 hash 分片的全局目录（`kv:nodes:0..255`）：每 hash 只存一份、分片均匀有界，
但**丢失 worker 归属信息**，无法检出 Clear 半途崩溃的残留，失去一致性校验能力。
省下的空间不值这个代价。

### 成本
10 万 hash × 平均 2 worker 持有 ≈ 20 万成员 ≈ 4 MB；
写放大的 `SADD` 与 `HSET` 在同一 pipeline 内，**不增加网络往返**。

### 实现注意
`workerHashes` 成员粒度是 hash（不含 medium），与内存结构
`map[WorkerKey]map[PrefixHash]struct{}` 一致。故一个 worker 在同一 hash 上有 3 个 medium 时
Set 里仍只有一个成员。当前 `removeWorkerPlacementsLocked` 一次删除该 worker 全部 medium，
故 `SREM` 总是安全；若将来支持按 medium 精确删除（Layer D 文档 §19.2 待确认项），
则需先判断剩余 medium 数。

---

## 汇总

| # | 文档假设 | 实际情况 | 决策 | 功能损失 |
| --- | --- | --- | --- | --- |
| D1 | `SCAN kv:node:*` | kedis 运行时报 `ErrKedisNotSupport` | `kv:workers` 注册表 + `SMEMBERS`/`SSCAN` | 无 |
| D2 | RedisJSON | kedis 无封装，本地无法单测 | 原生 Hash | 无 |
| D3 | Kafka commit 不等 flush | 无 seek 能力，必丢 `C−R` 条 | 同步确认 flush 后再 Ack | 延迟增加 |
| D4 | （未涉及） | 单 partition 串行 → 5 条/秒 | 立即 flush 不等批 | 无 |
| D5 | cursor 只存 SeqHi | 缺 state 会全流 Stale 或污染索引 | 存 `"state\|seq"` | 无 |
| D6 | 双份状态持久化 | 实为「权威数据 + 枚举目录」 | 保留两者，删 Clear Lua | 无 |

三项替代方案（D1/D2/D3）的共同点：**不绕过内部封装、不依赖运维拓扑、本地可单测。**
