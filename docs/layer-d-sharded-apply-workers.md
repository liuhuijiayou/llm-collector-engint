# Layer D：PrefixHash 内存索引设计方案

> **当前状态（2026-08-06）**：写入和 Clear 已迁移为
> `(ModelName, Role) → WorkerKey → PrefixHash` 的 Worker 私有索引；每个 WorkerState
> 使用独立 RWMutex，已删除 WorkerKey 事务条带、共享 PrefixHash 正向索引分片和
> WorkerKey 反向索引分片。本文后续的共享正反向索引与分片章节仅作为历史设计记录。
> `MatchPrefix` 查询算法仍固定返回空结果，后续将基于候选 Worker 逐个读取其私有
> PrefixHash map 的语义重新实现。

## 1. 文档目标

本文设计 Lucario 的 Layer D 首版实现。

Layer D 位于 Sequence Cursor（Layer C）之后，负责将事件同步应用到内存索引；
本文原先还描述了最长连续前缀匹配，但该查询能力当前已经置空。

首版遵循以下原则：

- 正确性优先；
- 使用已确认的真实协议，不假设当前消息中不存在的字段；
- 不提前引入复杂分片、Generation、WAL 或多版本可见性；
- 先建立清晰、可测试的单机内存基线；
- 后续根据协议完善和 benchmark 结果渐进演进。

---

## 2. 已确认的协议基线

以下内容已经确认，首版设计以此为准。

### 2.1 `BlockStored.hashes` 是累计前缀 Hash

`BlockStored.hashes` 中的每个 hash 都是累计前缀 Hash，而不是只表示当前 block 内容的 LocalHash。

本文统一命名为：

```go
type PrefixHash int64
```

使用 `PrefixHash` 而不是 `SequenceHash`，是为了避免与 Kafka 消息的 `Sequence` 混淆。

### 2.2 多个 hashes 严格形成父子链

当事件为：

```text
parent = P
hashes = [A, B, C]
```

其语义严格为：

```text
P → A → B → C
```

即：

- `A` 的直接父节点是 `P`；
- `B` 的直接父节点是 `A`；
- `C` 的直接父节点是 `B`。

若 `parent=nil`，则 `hashes[0]` 是根前缀节点。

### 2.3 请求侧使用相同 Hash 算法

请求侧可以按照与引擎相同的算法，生成按顺序排列的累计 PrefixHash：

```text
[A, B, C, D]
```

因此查询可以直接按 PrefixHash 序列进行连续匹配，不需要额外引入 LocalHash。

### 2.4 Worker 的首版身份

当前消息没有 Generation / EngineRunID，因此首版 WorkerKey 为：

```go
type WorkerKey struct {
    InstanceName string
    AttnDPRank   int
}
```

### 2.5 重启识别

首版不引入 Generation。

重启依赖已有约定：

> 引擎重启后的第一条消息必须是一个独立的 `AllBlocksCleared` batch。

Layer C 将其识别为 Clear Barrier，并在 Layer D 清理成功后重置 Sequence Cursor。

### 2.6 Clear 范围

`AllBlocksCleared` 只清理当前：

```text
InstanceName + AttnDPRank
```

不会清理同一实例的其他 rank。

### 2.7 Remove 范围

首版收到 `BlockRemoved` 时，删除当前 WorkerKey 在目标 PrefixHash 上的**全部 medium placement**。

事件中的 `medium` 字段暂时保留用于日志、诊断和未来协议演进，但不限制首版删除范围。

---

## 3. 在整体架构中的位置

```text
Layer A: Kafka Ingress
    ↓ KafkaKVEventMessage
Layer B: Decode & Normalize
    ↓ KVEventBatch
Layer C: Sequence Cursor
    ↓ DecisionApply / DecisionClearBarrier
Layer D: PrefixHash Memory Index
    ↓ 实时内存前缀账本 + MatchPrefix
后续 Layer E/F: 持久化、恢复与观测
```

### 3.1 Layer D 负责

1. 将可信 `BlockStored` 应用到内存；
2. 将可信 `BlockRemoved` 应用到内存；
3. 处理当前 worker/rank 的 Clear Barrier；
4. 维护 PrefixHash 父链；
5. 维护 PrefixHash 到 placements 的正向索引；
6. 维护 WorkerKey 到 PrefixHashes 的反向索引；
7. 提供最长连续前缀查询；
8. 保证一个 batch 对查询原子可见；
9. 保证 Store / Remove / Clear 幂等。

### 3.2 Layer D 首版不负责

- Kafka offset / commit；
- msgpack 解码；
- Sequence Gap、Duplicate、Stale 判断；
- Worker Generation；
- Redis 查询或持久化；
- Snapshot / Recovery；
- Branch Sharding；
- TTL / LRU；
- 最终 worker 负载调度。

---

## 4. 为什么首版不使用 Prefix Trie

传统 Prefix Trie 通常使用当前 block 的 LocalHash 作为边：

```text
parent.Children[LocalHash] → child
```

但当前协议已经直接提供累计 PrefixHash，并且请求侧也能生成相同的 PrefixHash 序列。

因此首版只需维护：

```text
PrefixHash → PrefixNode
```

请求提供：

```text
[A, B, C, D]
```

Layer D 按顺序查找 A、B、C、D，并验证：

```text
B.ParentHash == A
C.ParentHash == B
D.ParentHash == C
```

这比同时维护 LocalHash、SequenceHash、Routing Trie 和 Structural Anchor 更简单，也更符合当前真实协议。

---

## 5. 核心数据模型

### 5.1 PrefixHash

```go
type PrefixHash int64
```

含义：从根或已有 Parent 开始，到当前 block 为止的累计前缀 Hash。

首版保留 wire 中的 `int64` 表达，避免在没有必要时进行有符号/无符号转换。

### 5.2 WorkerKey

```go
type WorkerKey struct {
    InstanceName string
    AttnDPRank   int
}
```

它与 Layer C 当前 Cursor Key 的语义一致。

### 5.3 PlacementKey 与 Placement

同一个 worker/rank 的同一个前缀可能同时存在于多个 medium：

```go
type PlacementKey struct {
    Worker WorkerKey
    Medium string
}

type Placement struct {
    Key       PlacementKey
    UpdatedAt time.Time
}
```

说明：

- Store 按 `(WorkerKey, Medium)` Upsert；
- 重复 Store 不产生重复 placement；
- Remove 首版删除当前 WorkerKey 的全部 Medium；
- `UpdatedAt` 用于观测和未来生命周期能力，不作为首版权威 TTL。

### 5.4 PrefixNode

```go
type PrefixNode struct {
    Hash       PrefixHash
    ParentHash *PrefixHash
    Placements map[PlacementKey]Placement
}
```

首版不存储 Children：

- 请求已经携带完整的 PrefixHash 顺序；
- Remove 可以通过 PrefixHash 直接定位；
- 查询不需要从父节点枚举子分支；
- 节点没有 placement 时可以直接删除，子节点仍保留自身 ParentHash。

### 5.5 Cache

```go
type Cache struct {
    mu sync.RWMutex

    // 正向索引：PrefixHash -> 节点和 placements。
    nodes map[PrefixHash]*PrefixNode

    // 反向索引：用于快速清理某个 worker/rank。
    workerHashes map[WorkerKey]map[PrefixHash]struct{}
}
```

---

## 6. 正向与反向索引

### 6.1 正向索引

```text
PrefixHash → PrefixNode → Placements
```

用途：

- Store；
- Remove；
- MatchPrefix；
- Parent 关系校验。

### 6.2 反向索引

```text
WorkerKey → PrefixHash 集合
```

用途：

- `ClearRank(worker)`；
- 避免 Clear 时扫描全部 PrefixHash；
- 后续 worker 生命周期清理。

### 6.3 索引不变量

实现必须保持：

```text
nodes[hash].Placements 中存在 worker 的任意 medium
⇔
workerHashes[worker] 中包含 hash
```

以及：

```text
PrefixNode 存在
⇒
Placements 非空
```

Clear 成功后：

```text
workerHashes 不再包含该 WorkerKey
且任何 PrefixNode 都不再包含该 WorkerKey 的 placement
```

---

## 7. 并发模型与原子可见性

### 7.1 首版使用全局 RWMutex

首版不引入 shard goroutine、Worker Sequencer 或 pending/committed visibility，而是使用单个 `sync.RWMutex`：

```text
ApplyBatch / ClearRank
→ Lock
→ 完整修改正向和反向索引
→ Unlock
```

```text
MatchPrefix
→ RLock
→ 完整读取
→ RUnlock
```

### 7.2 选择该方案的原因

当前已经有以下顺序保证：

- Kafka 按 `InstanceName` 做 partition key；
- 当前 consumer 保证同一 KV 类型在分区内有序；
- Layer C 按 `(InstanceName, AttnDPRank)` 判断 Sequence；
- Layer C 只有在 Layer D 成功后才提交 Cursor。

因此首版无需在 Layer D 再维护一套复杂的 Sequence 状态机。

### 7.3 原子可见性

写锁覆盖完整 batch，所以 Query：

- 要么看到 batch 应用前的状态；
- 要么看到 batch 完整应用后的状态；
- 不会看到只应用了一半的 batch。

Clear 也使用同一把写锁，因此不会与 Store/Remove 交错形成半清理状态。

### 7.4 返回值副本

查询返回的 placement 和 map/slice 必须是副本，调用方不得持有并修改 Cache 内部可变对象。

---

## 8. BlockStored 应用语义

### 8.1 链展开

事件示例：

```text
worker = engine-a/rank-0
medium = GPU
parent = P
hashes = [A, B, C]
```

展开为：

```text
A.ParentHash = P
B.ParentHash = A
C.ParentHash = B
```

伪代码：

```go
parent := event.Parent

for _, rawHash := range event.Hashes {
    hash := PrefixHash(rawHash)
    validateOrCreateNode(hash, parent)
    upsertPlacement(hash, worker, event.Medium)
    workerHashes[worker].Add(hash)
    parent = &hash
}
```

### 8.2 Parent 校验

若 PrefixHash 已存在：

- 已有 Parent 与新 Parent 相同：视为幂等或共享前缀；
- 已有 Parent 与新 Parent 不同：返回 Parent 冲突错误；
- 根节点的 Parent 必须保持 nil；
- 节点不能以自身为 Parent。

### 8.3 Placement Upsert

Placement Key 为：

```text
WorkerKey + Medium
```

重复 Store：

- 不增加重复 placement；
- 可以刷新 `UpdatedAt`；
- 不改变已经确认的 ParentHash。

### 8.4 Batch 预校验

为避免在应用到一半时发现 Parent 冲突，`ApplyBatch` 应在写锁内先完成整批预校验，再修改索引。

预校验至少包括：

- `Hashes` 非空；
- `Medium` 非空；
- batch 中链关系可解释；
- 已存在节点的 Parent 不冲突；
- 同一个 batch 中对同一 PrefixHash 的 Parent 定义不冲突；
- 普通 ApplyBatch 不包含 `AllBlocksCleared`。

只有整批校验通过后才执行修改。

---

## 9. BlockRemoved 应用语义

事件示例：

```text
worker = engine-a/rank-0
hashes = [A, B]
medium = GPU
```

首版有意忽略 Remove 的 medium 范围，对每个 PrefixHash：

1. 找到 PrefixNode；
2. 删除 `PlacementKey.Worker == 当前 WorkerKey` 的全部 placement；
3. 保留其他 WorkerKey 的 placements；
4. 更新当前 worker 的反向索引；
5. 若节点不再有任何 placement，删除该节点；
6. 目标不存在时视为成功。

示例：

```text
删除前：
A
├── engine-a/rank-0/GPU
├── engine-a/rank-0/CPU
└── engine-b/rank-0/GPU

收到 engine-a/rank-0 的 Remove(A)

删除后：
A
└── engine-b/rank-0/GPU
```

重复 Remove 必须幂等成功。

---

## 10. AllBlocksCleared / Clear Barrier

`AllBlocksCleared` 不通过普通 `ApplyBatch` 处理。

Layer C 识别独立 Clear Barrier 后调用：

```text
ClearRank(WorkerKey)
```

处理步骤：

1. 获取 `workerHashes[worker]`；
2. 遍历该 WorkerKey 的所有 PrefixHash；
3. 从每个节点删除该 WorkerKey 的全部 medium placement；
4. placements 为空时删除 PrefixNode；
5. 删除 `workerHashes[worker]`；
6. 返回成功；
7. Layer C 随后执行 `CommitClearBarrier`。

Clear 只影响当前 `(InstanceName, AttnDPRank)`，不影响：

- 同一实例的其他 rank；
- 其他实例；
- 其他 WorkerKey 共享的 PrefixHash placement。

重复 Clear 必须幂等成功。

---

## 11. ApplyBatch

### 11.1 处理流程

```text
ApplyBatch(worker, batch)
→ 获取写锁
→ 预校验完整 batch
→ 按 EventIndex 顺序应用 Store / Remove
→ 同步维护正向和反向索引
→ 释放写锁
→ 返回成功
→ Layer C CommitApply
```

### 11.2 批内顺序

事件必须按原顺序执行。

例如：

```text
Store(A)
Remove(A)
Store(A)
```

最终结果应为 Store 状态，不能按事件类型重排。

### 11.3 错误前不产生部分修改

首版纯内存 Apply 不应在写入一半后返回数据错误。

实现方式：

1. 先预校验整个 batch；
2. 预校验通过后再进行不会失败的 map 修改。

如果未来增加可能失败的外部副作用，需要重新设计事务或幂等补偿边界。

---

## 12. MatchPrefix 查询

### 12.1 输入与输出

请求侧传入按顺序计算的 PrefixHash：

```text
[A, B, C, D]
```

建议接口：

```go
type WorkerPrefixMatch struct {
    Worker        WorkerKey
    MatchedBlocks int
    Media         []string
}

type PrefixMatchResult struct {
    Matches []WorkerPrefixMatch
}

func (c *Cache) MatchPrefix(
    hashes []PrefixHash,
) PrefixMatchResult
```

### 12.2 连续匹配语义

查询只统计从第 0 个 hash 开始的连续前缀。

例如某 worker 拥有：

```text
A、B、D
```

请求为：

```text
A、B、C、D
```

结果为：

```text
MatchedBlocks = 2
```

D 不能计入，因为 C 缺失。

### 12.3 候选集合求交

查询无需遍历所有 worker。

流程：

1. 从第一个 PrefixHash 的 placements 建立候选 Worker 集合；
2. 记录每个 candidate 当前可用 medium；
3. 进入下一个 PrefixHash；
4. 校验当前节点的 ParentHash 与前一个请求 hash 一致；
5. 将 candidates 与当前节点的 Worker 集合求交；
6. 某 worker 消失时，记录上一层匹配长度；
7. candidates 为空时提前结束；
8. 剩余 candidate 的匹配长度为已遍历层数。

### 12.4 Medium 返回语义

首版建议 `Media` 返回该 worker 在**最后一个成功匹配节点**上的可用 medium 集合。

暂不计算：

- 每个 medium 自身的连续前缀长度；
- 跨 medium TierPath；
- 最佳 medium；
- worker 负载排序。

这些属于后续查询增强或上层调度策略。

### 12.5 防御性 Parent 校验

即使请求已经由相同算法产生有序 PrefixHash，查询仍应验证：

```text
hashes[i].ParentHash == hashes[i-1]
```

若不一致，则从该位置停止匹配，并记录索引或请求异常指标。

---

## 13. 错误分类与 Layer C 衔接

### 13.1 永久数据错误

首版主要永久错误为 Parent 冲突：

```text
同一 PrefixHash 已存在，但 ParentHash 不同
```

这意味着：

- 协议或 Hash 关系不一致；
- 继续应用可能污染共享前缀；
- 对相同消息 Retry 不会自动恢复。

推荐处理：

```text
ApplyBatch 返回 ErrParentConflict
→ Service 将对应 WorkerKey 标记为 Stale
→ 当前 Kafka 消息 Ack/Drop
→ 等待 AllBlocksCleared Clear Barrier
```

实现 Layer D 时，需要为 `cursor.Tracker` 增加显式 `MarkStale` 能力，或者在 Service 层定义等价的隔离机制。

### 13.2 临时错误

首版只操作进程内 map，并使用同步锁，正常情况下没有可恢复的外部临时错误。

未来加入以下能力后，才可能产生 Retry：

- 异步 shard queue；
- durable WAL/outbox；
- Redis/远端 sink；
- snapshot gate；
- context timeout。

### 13.3 程序错误

例如：

- 正向索引与反向索引不一致；
- 节点存在但 placements 为空；
- Clear 后仍残留目标 WorkerKey placement。

处理：

- 记录高优先级日志和指标；
- 测试中立即失败；
- 生产中停止推进受影响 worker 的 Cursor；
- 必要时通过 Clear 重建该 worker 状态。

---

## 14. 接口建议

### 14.1 写接口

```go
type Applier interface {
    ApplyBatch(
        worker WorkerKey,
        batch kvevent.KVEventBatch,
    ) error

    ClearRank(worker WorkerKey) error
}
```

### 14.2 查询接口

```go
type PrefixReader interface {
    MatchPrefix(hashes []PrefixHash) PrefixMatchResult
}
```

### 14.3 Service 接入

`kvcache.Service` 增加：

```go
type Service struct {
    cache   *Cache
    cursors *cursor.Tracker
    // 其他已有依赖……
}
```

现有边界方法：

```go
applyBatch
clearRank
```

改为同步调用：

```go
svc.cache.ApplyBatch(...)
svc.cache.ClearRank(...)
```

保持当前一致性顺序：

```text
Layer D Apply/Clear 成功
→ Layer C Commit Cursor
→ Kafka Ack
```

---

## 15. 包与文件布局

首版建议：

```text
pkg/kvcache/
├── service.go        # Layer B/C/D 编排
├── model.go          # PrefixHash、WorkerKey、Placement、PrefixNode、查询结果
├── cache.go          # Cache、ApplyBatch、Store、Remove、ClearRank
├── query.go          # MatchPrefix
├── interface.go      # Applier、PrefixReader
├── cache_test.go
└── query_test.go
```

首版不创建：

```text
routing_trie.go
branch_router.go
anchor.go
worker_sequencer.go
shard.go
outbox.go
materializer.go
recovery.go
```

---

## 16. 首版实施步骤

### Phase D1.1：数据模型和 Store

- 定义 `PrefixHash`、`WorkerKey`、Placement 和 PrefixNode；
- 创建 Cache 和两组索引；
- 实现 Store 链展开；
- 实现 Parent 冲突预校验；
- 实现重复 Store 幂等；
- 添加索引不变量检查测试。

### Phase D1.2：Remove 和 Clear

- Remove 当前 WorkerKey 的全部 medium；
- 更新正向/反向索引；
- 空节点清理；
- Clear 当前 rank；
- 重复 Remove/Clear 幂等；
- 验证不影响其他 worker/rank。

### Phase D1.3：MatchPrefix

- 实现候选 Worker 集合逐层求交；
- 实现连续性；
- 实现 Parent 防御性校验；
- 返回最后匹配节点的 medium；
- 返回不可变结果副本。

### Phase D1.4：Service 接入

- `Service` 初始化 Cache；
- `applyBatch` 调用 Cache；
- `clearRank` 调用 Cache；
- Parent 冲突映射为 Stale；
- 保持 Layer D 成功后才 Commit Cursor。

### Phase D1.5：并发和基准测试

- `go test -race`；
- 并行 Query + Apply；
- 并行不同 worker Store；
- 大 worker Clear；
- Query P50/P95/P99；
- 全局锁等待时间；
- 节点数、placement 数和 workerHashes 数。

---

## 17. 测试计划

### 17.1 Store

- `parent → hashes[0] → hashes[1]` 正确建链；
- `parent=nil` 创建根链；
- 重复 Store 幂等；
- 相同 PrefixHash 支持多个 WorkerKey；
- 同 WorkerKey 支持多个 Medium；
- Parent 冲突拒绝整批；
- batch 内 Parent 冲突拒绝整批；
- 错误前不产生部分修改。

### 17.2 Remove

- 删除当前 WorkerKey 的全部 Medium；
- 不影响其他 WorkerKey；
- 不影响同实例其他 rank；
- 重复 Remove 成功；
- 目标不存在时成功；
- 最后一个 placement 删除后节点消失；
- 反向索引同步更新。

### 17.3 Clear

- 只清理当前 `(InstanceName, AttnDPRank)`；
- 不清理同实例其他 rank；
- 不清理其他实例；
- 不影响共享 PrefixHash 上的其他 worker；
- 重复 Clear 幂等；
- Clear 后不存在目标 WorkerKey placement；
- Clear 后删除目标 WorkerKey 的反向索引。

### 17.4 MatchPrefix

- 完整前缀命中；
- 中间缺失后停止；
- 多 WorkerKey 返回不同匹配长度；
- 第一个 hash miss 时返回空；
- Parent 不连续时停止；
- 最后命中节点正确返回 Medium；
- 查询结果不能修改内部 Cache；
- 空输入返回空结果。

### 17.5 原子性和并发

- Query 不会观察到半个 Store batch；
- Query 不会观察到半个 Remove batch；
- Query 不会观察到半个 Clear；
- 并发 Query/Apply 无 data race；
- 并发不同 worker Store 无索引不一致；
- 压测后正向/反向索引不变量仍成立。

### 17.6 Service 集成

- Layer D Apply 成功后 Cursor 才推进；
- Parent 冲突时 Cursor 不推进并进入 Stale；
- Clear 成功后 Cursor 恢复 Healthy；
- Clear 只清当前 rank；
- Duplicate/Stale 消息不进入 Layer D。

---

## 18. 首版完成标准

首版完成必须满足：

1. 已确认的 PrefixHash 链语义被正确实现；
2. Store / Remove / Clear 全部幂等；
3. Query 只返回连续前缀；
4. 一个 batch 对 Query 原子可见；
5. Clear 只影响当前 rank；
6. Parent 冲突不会部分写入；
7. Layer D 成功后 Layer C 才推进 Cursor；
8. 正向/反向索引不变量持续成立；
9. 所有单元测试、集成测试和 race test 通过；
10. benchmark 表明首版性能可接受，或能明确指出下一步瓶颈。

---

## 19. 未确认的问题

以下问题尚未确认，不阻塞纯单 Domain 首版原型，但在多模型生产部署或持久化前必须解决。

### 19.1 PrefixHash 的 Domain 隔离

暂时无法确认 PrefixHash 是否已经编码：

- model；
- LoRA；
- block size；
- hash 算法版本；
- multimodal metadata。

在确认前，部署必须保证同一个 Cache 实例只处理一个兼容 Hash Domain，不能混合不同模型或不同 Hash 算法事件。

推荐后续协议显式增加稳定的：

```text
HashDomainID
```

运行时索引再升级为：

```text
(HashDomainID, PrefixHash)
```

### 19.2 Remove 的 Medium 精确语义

首版删除当前 WorkerKey 的全部 medium。

后续需要确认：

```text
BlockRemoved.medium 是否只删除指定 medium？
```

若确认按 medium 删除，只需把 Remove 改为删除指定 `PlacementKey`，不需要重构主索引。

### 19.3 Generation / EngineRunID

当前消息没有 Generation，首版依赖 Clear Barrier 识别重启。

后续如需可靠过滤 Clear 之后延迟到达的旧进程消息，应由生产端或 collector 显式携带：

```text
Generation / EngineRunID
```

不能仅凭 Sequence 变小在 Layer D 内猜测 generation。

### 19.4 Clear Barrier 的生产端保证

首版依赖以下强约束：

- 每次引擎重启后，当前 rank 的第一条消息是独立 `AllBlocksCleared`；
- Clear 先于该 rank 的新 Store/Remove；
- Clear 只作用于当前 rank；
- Clear 之后不应继续发送旧进程事件。

其中最后一点在没有 Generation 时无法完全验证。Sequence 回退会与 Kafka 旧消息
重放混淆，Layer C 的向前 Gap 告警无法可靠识别这种情况，因此仍需 Clear Barrier
或显式 Generation。

---

## 20. 可改进点与后续演进

以下能力不进入首版。只有真实需求、协议字段或 benchmark 证明有必要时再引入。

### 20.1 Hash Domain

增加 `HashDomainID`，支持多个模型、LoRA、block size 和 Hash 算法版本安全共存。

### 20.2 Generation Fence

消息增加 Generation 后，引入：

- LogicalWorkerKey；
- WorkerKey + Generation；
- 旧 generation 事件过滤；
- generation transition；
- Recovering / Active / Quarantined 状态。

### 20.3 按 Medium 精确 Remove

确认协议后，Remove 从：

```text
删除当前 worker 的全部 medium
```

升级为：

```text
只删除当前 worker + event.medium
```

### 20.4 分片

当 benchmark 证明全局 RWMutex 或单 map 成为瓶颈后，再考虑：

1. 按 PrefixHash 分片；
2. 按 worker 分片；
3. Dynamo 风格浅层 Routing Index + Branch Shard；
4. hot branch 拆分；
5. 在线 reshard。

引入前必须用当前简单实现作为 reference model，通过 property test 证明结果等价。

### 20.5 Worker Sequencer

当 Layer D 出现多个并发写入口、异步 shard、replay 与 live event 并发时，再引入 retry-aware Worker Sequencer。

Layer C 仍负责 Gap/Duplicate；Layer D Sequencer 只负责跨异步 owner 的执行顺序和重试 join。

### 20.6 Pending / Committed Visibility

当 Apply 跨多个异步 shard 或外部 durable sink 时，再引入：

```text
Committed Index + 每 active sequence 的 StagedDelta
```

首选独立 StagedDelta，而不是把 pending 数据直接混入主索引后依赖复杂 MVCC 过滤。

### 20.7 WAL / Outbox

当 Layer C Cursor 和 Kafka offset 需要跨进程崩溃保持严格恢复语义时，再设计：

```text
Apply StagedDelta
→ WAL/Outbox fsync
→ Merge committed index
→ Layer C Commit Cursor
```

WAL、Redis materializer 和恢复协调应保持清晰的 Layer E/F 边界。

### 20.8 Snapshot / Recovery

在引入持久化后增加：

- 一致 snapshot；
- recovery watermark；
- WAL/Kafka replay；
- schema/config 校验；
- crash recovery test。

### 20.9 生命周期管理

默认由权威 Store/Remove/Clear 控制，不使用 placement TTL 猜测事实。

后续可增加：

- worker lease；
- 异常退出清理；
- 容量上限；
- 明确标记的 approximate TTL；
- 节点和 placement 指标。

### 20.10 查询增强

后续可增加：

- 每个 medium 自身的连续前缀长度；
- TierPath；
- 最佳 medium；
- worker 负载和健康过滤；
- 调度打分。

这些能力应建立在基础连续前缀匹配之上，不与首版索引正确性混合。

---

## 21. 推荐结论

Layer D 首版采用：

```text
累计 PrefixHash
+ WorkerKey(InstanceName, AttnDPRank)
+ PrefixHash → PrefixNode
+ WorkerKey → PrefixHashes 反向索引
+ 全局 RWMutex
+ 同步 ApplyBatch / ClearRank
+ 连续 MatchPrefix
+ Store/Remove/Clear 幂等
```

最关键的写入顺序：

```text
Layer C 判定可信
→ Layer D 在一个写锁内预校验并完整应用 batch
→ Layer D 返回成功
→ Layer C Commit Cursor
→ Kafka Ack
```

最关键的查询语义：

```text
请求侧生成 PrefixHash 序列
→ 从第一个 hash 开始逐层求 worker 交集
→ 任一层缺失即停止该 worker 的连续匹配
→ 返回每个 worker 的最长连续匹配 block 数
```

该方案不提前引入当前协议和规模尚不需要的复杂度，同时为后续 Hash Domain、Generation、Medium 精确删除、分片、WAL 和恢复保留清晰演进路径。
