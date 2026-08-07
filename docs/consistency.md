# 一致性机制总览

## 1. 定位

Lucario 的在线状态以内存 PrefixHash 索引为准。Kafka KV Event 直接修改内存；
Redis 不在事件提交链路中，只保存每 30 秒一次的 best-effort 完整 checkpoint。

系统优先保证 Kafka 消费吞吐和在线查询延迟，明确接受重启后恢复到最近快照：

- 快照后新增但尚未写入 Redis 的 Store 会形成 false negative；
- 快照中存在、随后已被 Remove 的 placement 会形成 false positive；
- 后续 Worker/PrefixHash 粒度 TTL 负责限制幽灵记录寿命，本阶段尚未启用；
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

`pkg/kvsnapshot` 默认每 30 秒执行：

```text
ExportFullSnapshot
→ MsgPack 编码
→ 按 1 MiB 分块
→ 写全部 chunk
→ 写 manifest（大小、chunk 数、SHA-256）
→ Redis Lua CAS 原子更新 previous + active generation
→ 删除最旧 generation
```

上一轮未完成时跳过本轮。稳定状态只保留 active 与 previous 两代。优雅退出时
使用 2 秒超时额外尝试一次；失败不阻止退出。

chunk 与 manifest 默认带 7 天 generation TTL，用于回收失败写入和发布冲突产生的
孤儿数据；active 在保存期间被其他 writer 更新时，本次 CAS 失败且不会覆盖新指针。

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

TTL 计划按以下粒度实现：

```text
(ModelName, Role, WorkerKey, PrefixHash)
```

每个 WorkerPrefix 使用一个 `UpdatedAt`：

- 任一 Medium 的 Store 都刷新整个 PrefixHash 的 `UpdatedAt`；
- 过期时删除该 Worker/PrefixHash 下的全部 Medium；
- 不同 Worker 的同一 PrefixHash 独立计时；
- 查询、快照导出和 Recovery 按 WorkerPrefix 过滤过期状态；
- 后台清理仅用于释放内存。

TTL 当前尚未启用，不能把快照恢复结果视为严格无幽灵记录。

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
