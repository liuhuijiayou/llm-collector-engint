# 一致性机制总览

## 1. 定位

Lucario 的在线状态以内存 PrefixHash 索引为准。Kafka KV Event 直接修改内存；
Redis 不在事件提交链路中，只保存每 10 分钟一次的 best-effort 完整 checkpoint。

系统优先保证 Kafka 消费吞吐和在线查询延迟，明确接受重启后恢复到最近快照：

- 快照后新增但尚未写入 Redis 的 Store 会形成 false negative；
- 快照中存在、随后已被 Remove 的 placement 会形成 false positive；
- 后续 Worker/PrefixHash 粒度 TTL 负责限制幽灵记录寿命（见第 7 节，已启用，默认 24 小时）；
- Redis 不可用或没有快照时允许从空 Cache 启动。

## 2. 事件接收与异步应用顺序

```text
Decode / Validate
→ 投递到 InstanceName Actor 的有界队列
→ Kafka callback 正常返回
→ 框架 MarkOffset，后台周期 Commit
→ Actor 按 InstanceName 串行执行
→ Cursor Evaluate
→ 获取当前 WorkerState 私有写锁
→ 按 EventIndex Apply 完整 batch 到 Worker 私有 PrefixHash map
→ Commit 内存 Cursor
```

KV 消息在 Actor 队列接管后即可推进 Kafka offset，业务 Apply 不再位于 Kafka
提交屏障之前。这是有意选择的 best-effort 性能语义：Mark 已提交而 Actor 尚未
成功应用时发生进程退出、失租或重试耗尽，消息可能丢失；Mark 尚未提交时进程
退出，消息仍可能重放。Redis 不参与上述路径。

每个 InstanceName 使用一个懒创建的 Actor；同一实例下不同 AttnDPRank 也串行，
不同 InstanceName 可以并发。Actor Retry 使用有限预算，耗尽后记录并继续处理该
实例的下一条消息，避免永久阻塞队列。

每个 `(ModelName, Role, InstanceName, AttnDPRank)` 使用独立 WorkerState；不同 Worker
写入互不竞争，同一 Worker 的查询、快照和写入由 WorkerState RWMutex 协调。

## 3. Batch 顺序

Parent 链尚未从领域模型移除，因此 `BlockStored.hashes` 暂时仍按协议形成链。
不同 event 对同一 placement 的顺序必须保留：

```text
Store → Remove = 最终删除
Remove → Store = 最终存在
```

事件热路径不再创建 temporary Cache、before/after patch 或 `StagedDelta`。重启后第一条事件只建立本地 Cursor 基线；只有已有基线后的前跳才记为 Gap。

## 4. Sequence Cursor

每个 `(ModelName, InstanceName, AttnDPRank)` 维护内存 Cursor：

| 条件 | 行为 |
| --- | --- |
| 第一条普通事件 | 作为 best-effort 基线应用 |
| `sequence ≤ LastSequence` | Duplicate，忽略并 Ack |
| `sequence == LastSequence + 1` | 正常应用 |
| `sequence > LastSequence + 1` | 告警缺失范围，仍应用并跳到当前序号 |
| 合法 `AllBlocksCleared` | 清空该 rank，并允许 sequence reset |
| 显式 Stale | 忽略普通事件直到 Clear Barrier |

Cursor 不进入 Redis checkpoint。进程重启后的第一条消息重新建立内存水位；
Kafka 在内存应用后、后台 offset commit 前重放的消息依赖 Store/Remove 幂等收敛。

## 5. 周期性 Full Snapshot

`pkg/kvsnapshot` 默认每 10 分钟执行：

```text
ExportFullSnapshot
→ MsgPack 编码
→ 按 1 MiB 分块
→ 写全部 chunk
→ 写 manifest（大小、chunk 数、SHA-256）
→ Redis 单 Key Lua CAS 原子更新 pointer 中的 previous + active generation
→ 删除最旧 generation
```

上一轮未完成时跳过本轮。`pointer` 是一个 MsgPack String，同时保存 active 与
previous，避免分片 Redis 上的跨 Key Lua。稳定状态只保留这两代。优雅退出时
使用 2 秒超时额外尝试一次；失败不阻止退出。

发布前任一步骤失败都会立即按单 Key 清理本次 generation；临时删除失败会在后续
成功发布后重试。chunk 与 manifest 默认仍带 24 小时 generation TTL，作为进程重启后
的最终兜底。active 在保存期间被其他 writer 更新时，本次 CAS 失败且不会覆盖新指针。

不同模型允许有轻微快照时间差；每个模型自身在读锁内导出一致节点视图。

## 6. 恢复

获得 leader lease 后、Kafka Consumer 启动前：

1. 读取 active generation；
2. 校验 manifest、chunk 数、payload 大小和 SHA-256；
3. active 不可用时回退 previous；
4. 从节点/placement 列表重建正向和反向内存索引；
5. 两代均不可用或 Redis 故障时记录告警，从空 Cache 启动。

快照是近似 checkpoint，因此不再等待 Kafka catch-up 后才 Ready。Consumer 启动后
按稳定 Consumer Group 的 committed offset 继续处理新事件。

## 7. Worker Prefix TTL

TTL 按以下粒度实现：

```text
(ModelName, Role, WorkerKey, PrefixHash)
```

它的唯一职责是**兜底回收内存**，不是一致性机制。丢失的 `BlockRemoved` 会让一个
PrefixHash 永久留在内存里，长期运行必然无界增长；TTL 是这条泄漏路径的唯一防线。

因此：

- TTL 很长（默认 24 小时），健康状态下每轮应当回收 0 条；
- 查询、快照导出和 Recovery **不做** TTL 过滤：TTL 窗口内的幽灵记录本来就挡不住，
  加过滤只会在读热路径上做无用比较；
- 事件写路径完全不改，没有 TTL 链表或 LRU 侵入 `applyStoreLocked`。

### 7.1 为什么是 mark-sweep 而不是逐条判 TTL

引擎的 `BlockStored` 只上报新写入的 block。请求命中 `h1..h50`、新写 `h51..h60` 时，
事件是 `(parent=h50, hashes=[h51..h60])`，`h1..h50` 的 `UpdatedAt` **不会刷新**。于是一个
每秒都被命中、永不被引擎淘汰的 system prompt 前缀，其 `UpdatedAt` 会永远停在首次
写入时刻。逐条判 TTL 会**系统性删掉最热的祖先**，并在 map 中留下空洞，使
`longestPrefixMatch` 的二分查找失效。

所以每轮清理是一次标准的标记-清除：

| 概念 | 取值 |
| --- | --- |
| roots | `UpdatedAt` 在 TTL 内的 prefix |
| 引用边 | `ParentHash` |
| 保护规则 | 从任一 fresh 节点沿 parent 链向上，所有祖先都保护 |
| 清除 | 过期 **且** 未被保护 |

这条规则在语义上是正确的而非保守近似：引擎侧 radix tree 中子节点存在蕴含父节点
存在，所以「有一个新鲜后代」就是「祖先仍然存活」的证明。结果是被回收的集合只包含
真正的孤立子树 —— 恰好就是 Remove 丢失留下的垃圾。

每条 parent 边最多被走一次（走到已保护节点即早停），整轮仍是 O(N)。

### 7.2 锁与并发

```text
阶段一：WorkerState 读锁下扫描 + 标记，不修改状态
阶段二：按 256 条一批获取写锁删除，删前复核 UpdatedAt
```

只持 `ModelCache.lifecycleMu` 读锁（与 `ExportFullSnapshot` 一致），不阻塞在线写入。
Worker 之间有 5ms 让出，把成千上万个 Worker 的扫描摊薄到整个周期。

两阶段之间到达的 `BlockStored` 可能让某个待删节点重新成为祖先，删除后留下空洞。
这个窗口可以接受：`applyStoreLocked` 从不为 `event.Parent` 建条目，因此一次 sequence
gap 本来就会造成同样的空洞，前缀属性今天已经是 best-effort。空洞的后果是二分查找
可能高报匹配长度，引擎重算缺失部分，只损失性能，不影响输出正确性。

`UpdatedAt` 已随 FullSnapshot 持久化，因此 TTL 使用绝对时钟，重启不会重置，
泄漏的 hash 不会因频繁重启而永久续命。

### 7.3 配置与观测

| 配置 | 默认 |
| --- | --- |
| `kv_prefix_ttl_enabled` | 未配置时开启 |
| `kv_prefix_ttl_seconds` | 24 小时 |
| `kv_ttl_sweep_interval_seconds` | 1 小时，必须短于 TTL |

`cache.ttl.evicted` 正常应恒为 0；持续非零就是 `BlockRemoved` 正在丢失的直接证据，
且能定量，可用于反推 TTL 是否合理。

### 7.4 尚未覆盖的泄漏源

Worker 级清理（Pod 销毁后 `WorkerState` 与 `ModelCache` 仍驻留 `sync.Map`）尚未实现。
正常路径由 collector 在实例退出时合成 `AllBlocksCleared` 事件完成清理；该事件丢失
或 collector 先于 Pod 退出时，残留状态由上述 PrefixHash 级 TTL 兼底回收。

## 8. Leader 与失败边界

只有持有有效 lease 的 Leader 才处理 KV Event。Consumer 在业务回调正常返回前再次
检查 lease；失租、panic 或 Retry 均不会正常返回并触发框架 Mark。

主要故障行为：

| 故障 | 行为 |
| --- | --- |
| Actor 入队前失败 | 不提交 Kafka offset |
| Actor 入队并提交 offset 后、Apply 前失败 | 允许丢失并记录告警 |
| 内存 Apply 后、Kafka Commit 前崩溃 | Kafka 重放，幂等应用 |
| Kafka Commit 后、周期快照前崩溃 | Redis 恢复缺少最近变化 |
| 周期快照部分写入失败 | active 不切换，继续使用上一完整 generation |
| active 损坏 | 回退 previous |
| Redis 长时间不可用 | 在线消费继续；重启恢复质量下降 |

这里不再提供 Kafka、Redis 与内存之间的强持久化水位保证。
