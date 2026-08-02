# 一致性机制总览

本文汇总 Lucario 当前已经实现的一致性机制、能够提供的保证、故障时的行为，以及仍需完成的工作。细节设计分别见：

- [架构与运行模型](architecture.md)
- [Kafka 事件契约](kafka-events.md)
- [Layer D：内存索引](layer-d-sharded-apply-workers.md)
- [Layer E：Redis Sink](layer-e-redis-sink.md)
- [Layer F：恢复与观测](layer-f-recovery-observation.md)

## 1. 一致性目标与边界

Lucario 同时维护三份状态：

| 状态 | 定位 | 主要用途 |
| --- | --- | --- |
| Kafka 事件流 | Lucario 的 Source of Truth | collector 生产并保存可重放事件历史和 Consumer Group 提交位置；原始事件来自推理引擎 ZMQ PUB |
| Redis | 可恢复 snapshot | 保存节点、反向索引和每个 worker/rank 的 sequence cursor |
| 进程内 Cache | 在线查询状态 | 为 `MatchPrefix` 提供低延迟查询 |

系统采用“单 Leader 写入、Redis 先于 Kafka 提交、内存从 Redis 恢复”的模型。Redis 不是在线查询主库，也不是 Kafka 的替代品。

当前目标是：

1. 已提交的 Kafka 消息对应的 Redis 变更不能缺失。
2. 对外 Ready 时，内存已经从 Redis 恢复，并完成当前可观察到的 Kafka 追平。
3. 重复消费、Redis 响应超时和进程崩溃不能改变最终结果。
4. 检测到 sequence gap 或不可信数据时失败安全：停止应用该流的普通增量，等待 Clear Barrier 重建可信起点。

当前不提供跨 Redis key 的事务快照，也尚未提供带 fencing token 的跨 Leader 强一致写入。相关风险列在文末 TODO。

## 2. 核心标识与状态

### 2.1 Worker 与 Cursor

独立一致性流由以下二元组标识：

```text
WorkerKey / CursorKey = (InstanceName, AttnDPRank)
```

每条流维护：

- `StateUninitialized`：没有可信起点；普通增量会触发 Gap 并转为 Stale。
- `StateHealthy`：可以接收 `LastSequence + 1`。
- `StateStale`：流已不可信；忽略普通增量，直到收到合法 `AllBlocksCleared`。
- `LastSequence`：最后一条已经成功持久化并提交的引擎序号。

Redis cursor 同时保存状态和序号：

```text
{prefix}kv:cursor:{instance}:{rank} = "{state}|{sequence}"
```

只保存 sequence 不足以恢复，因为相同序号下的 Healthy 与 Stale 具有不同处理语义。

### 2.2 三个水位

为了描述提交顺序，定义：

- `R`：Redis 已经确认持久化的业务状态及 cursor 水位。
- `M`：当前进程内 Cache/Cursor 已提交的水位。
- `C`：Kafka Consumer Group 已提交的 offset。

正常处理顺序为：

```text
Redis(R) → Memory(M) → Kafka Commit(C)
```

关键约束是 `C ≤ R`：Kafka offset 不能领先于 Redis。短暂允许 Redis 领先本进程内存或 Kafka offset，因为进程崩溃后可以从 Redis 恢复，Kafka 也允许重复投递。

`engine_seq` 是 per worker/rank 的领域顺序，Kafka offset 是 per partition 的传输顺序；两者职责不同，不能互相替代。

## 3. Leader 与 Consumer Group

### 3.1 单 Leader

`pkg/leader` 使用 Redis lease 选主：

- `SET NX` 获取 lease；
- Lua 脚本校验 token 后续租或释放；
- 本地 deadline 从 Redis 请求开始时间计算，比远端 TTL 更保守；
- deadline 到期、续租失败或 token 不匹配时立即清除本地 Leader 状态。

只有成功获得 lease 的实例才执行 snapshot 恢复并启动 Kafka Consumer。失租会使进程退出当前服务周期，API 随即切回 inactive/not-ready。

### 3.2 稳定 Consumer Group

Consumer Group 名由 service、PAZ、stage 和固定后缀 `kv-leader` 组成，不包含 Pod 名。新 Leader 因而从上一任 Leader 已提交的位置继续消费，而不是为每个 Pod 维护一份独立 offset。

启动顺序固定为：

```text
获取 Leader lease
→ 从 Redis 恢复
→ 再次确认 lease 有效
→ 启动稳定 Consumer Group
→ Kafka catch-up
→ API Ready/Active
```

这避免了等待选主期间以 follower 身份消费并提交、但没有写 Redis 的数据空洞。

## 4. Kafka 提交机制

Consumer 开启 `ManualCommit + ManualMark`。每条消息同步处理，只有以下结果会标记并提交 offset：

| 结果 | Kafka 行为 | 说明 |
| --- | --- | --- |
| `Ack` | 再次确认 lease 后 Mark + Commit | Redis、内存和 cursor 已成功 |
| 明确 `Drop` | 再次确认 lease 后 Mark + Commit | 协议错误或不可重试数据错误，不产生可信业务变更 |
| `Retry` | 不 Mark，持续指数退避 | Redis 故障等临时错误不能变成 Drop |
| panic / 关闭中断 / 失租 | 不 Mark | 交给下一任 Leader 重放 |

Retry 从 100ms 开始，最大退避 5s，并持续阻塞当前 partition，直到成功或 Consumer 关闭。Sink 内部另有一层有界重试，用于吸收短暂 Redis 抖动；最终失败仍返回 Consumer 持续重试。

Kafka Commit 前再次检查 lease。这样即使处理期间失租，旧 Leader 也不会推进稳定 Consumer Group 的 offset。

## 5. Sequence Cursor 状态机

`pkg/cursor.Tracker` 在修改 Cache 前对每个 worker/rank 做决策：

| 条件 | Decision | 行为 |
| --- | --- | --- |
| 合法 `AllBlocksCleared` | ClearBarrier | 清空该 worker/rank，建立新的 Healthy 起点 |
| `sequence == 0` | Synthetic | 应用数据但不推进连续 sequence |
| 当前 Stale | Stale | 忽略并 Ack，继续寻找 Clear Barrier |
| 当前 Uninitialized | Gap | 转为 Stale，不应用普通增量 |
| `sequence ≤ LastSequence` | Duplicate | 幂等 Ack，不重复修改状态 |
| `sequence == LastSequence + 1` | Apply | 进入正常持久化路径 |
| `sequence > LastSequence + 1` | Gap | 保留最后可信序号并转为 Stale |

Clear Barrier 在 sequence 比较前识别，因此引擎重启后即使 sequence 回退，也能重新建立可信起点。

## 6. 正常写入路径

KV 消息的提交顺序如下：

```text
Decode / Validate
→ Cursor Evaluate
→ Cache Stage
→ Redis 写业务数据
→ Redis 写 cursor 完成标记
→ Cache Apply / Clear
→ Cursor Commit
→ Handler Ack
→ Kafka MarkOffset + Commit
→ 更新该 partition 的 completed progress
```

### 6.1 Stage 而不提前修改内存

`Cache.StageBatch` 复制本 batch 触及的节点，在临时 Cache 中按原始 EventIndex 执行，然后比较执行前后状态，生成最终净差分 `StagedDelta`。

这提供两项保证：

1. Redis 失败时正式内存不变化，重试可以从同一基线生成相同 delta。
2. `Remove → Store`、`Store → Remove` 等混合 batch 保留最终语义，不会因为 Sink 分别处理 Put/Drop 而重排业务事件。

Sink 会拒绝自相矛盾的 delta，例如同一 placement 同时 Put 和 Drop、同一节点既整体删除又 Put。

Service 当前使用全局 `mutationMu` 串行化 `Stage → Flush → Cache/Cursor Commit`。等待 Redis 时不持有 Cache 锁，因此在线查询仍可读取上一份完整提交状态。

### 6.2 Redis Pipeline 与完成标记

生产 Redis 经 Proxy 分片，代码不依赖跨 key `MULTI/EXEC`。业务命令使用普通 Pipeline 减少往返，并要求每条命令可幂等重放：

- Put：`HSET node`、`SADD worker reverse index`、`SADD data worker registry`；
- Drop：`HDEL placement`、`SREM worker reverse index`，必要时 `DEL node`；
- Clear：删除 worker 反向索引，并从数据 worker 注册表移除。

Pipeline 成功后执行孤儿节点清理；全部业务写入和清理成功后，才单独写 Redis cursor。cursor 是该 worker/rank delta 的完成标记，不能与可能部分失败的业务 Pipeline 一起推进。

如果 Redis 已执行命令但响应超时，整批命令会重试。由于 delta 是最终净差分且命令幂等，重复执行应收敛到相同结果。

### 6.3 正反向索引不变量

内存和 Redis 共同维护：

- 正向索引：`PrefixHash → PrefixNode → Placements`；
- 反向索引：`WorkerKey → PrefixHash set`。

必须满足：

1. 存在 `PrefixNode` 时至少有一个 placement。
2. 正向索引中的 worker/hash 必须出现在反向索引。
3. 反向索引中的 worker/hash 必须在正向节点中至少有该 worker 的一个 placement。
4. 同一 `PrefixHash` 的 `ParentHash` 必须一致。

节点没有 placement 后立即删除。根节点的 parent 编码为空串；不能用 `0`，因为 hash 0 是合法值。

## 7. Redis 数据目录与 Cursor 生命周期

由于 kedis 不支持全局 `SCAN`，恢复依赖显式目录：

| Key | 类型 | 生命周期与用途 |
| --- | --- | --- |
| `{prefix}kv:workers` | Set | 仍有 placement 的 worker，用于枚举反向索引和节点 |
| `{prefix}kv:worker:{instance}:{rank}` | Set | worker 拥有的 PrefixHash |
| `{prefix}kv:node:{hash}` | Hash | `__parent` 和 placement fields |
| `{prefix}kv:cursor-workers` | ZSet | 仍可恢复 cursor 的 worker；score 为过期时间 |
| `{prefix}kv:cursor:{instance}:{rank}` | String | `state|sequence`，带 TTL |

数据 worker 与 cursor worker 使用不同目录。Clear 后 placement 目录可以删除，但 cursor 仍需保留，确保下一条增量知道 Clear 建立的可信 sequence。

cursor 每次成功写入都会刷新 TTL，默认 72 小时；`kv:cursor-workers` 使用相同过期时刻，并在写入或恢复时清理过期成员。

## 8. 崩溃与重试行为

| 故障点 | Redis | 内存 | Kafka offset | 恢复结果 |
| --- | --- | --- | --- | --- |
| Stage 前崩溃 | 未变化 | 未变化 | 未提交 | Kafka 重放 |
| 业务 Pipeline 部分执行后失败 | 可能部分变化 | 未变化 | 未提交 | 同一净 delta 幂等重试 |
| 业务成功、cursor 前崩溃 | 已变化 | 未变化 | 未提交 | Kafka 重放并再次写入 |
| cursor 成功、内存提交前崩溃 | 已完成 | 未变化 | 未提交 | 新进程从 Redis 恢复；Kafka 重投判 Duplicate |
| 内存成功、Kafka Commit 前崩溃 | 已完成 | 已完成 | 未提交 | 新进程恢复后重复消费并判 Duplicate |
| Kafka Commit 成功后崩溃 | 已完成 | 可能丢失 | 已提交 | 新进程从 Redis 恢复到已提交状态 |
| Redis 长时间不可用 | 未完成 | 保持旧版本 | 不提交 | 当前 partition 持续 Retry，服务最终不会静默跳过 |
| sequence gap | 保持最后可信版本 | 保持最后可信版本 | Gap 消息可提交 | 该 worker/rank 进入 Stale，等待 Clear Barrier |

上述保证依赖业务命令幂等和单 Leader 写入。旧 Leader 跨 lease 写入尚未由 Redis 侧 fencing 阻止，见 TODO。

## 9. 恢复机制

新 Leader 在 Consumer 启动前执行恢复：

```text
SMEMBERS kv:workers
+ ZRANGEBYSCORE kv:cursor-workers
→ 得到 placement worker 与 cursor worker 的并集
→ SSCAN 每个 placement worker 的 PrefixHash
→ Pipeline HGETALL 所有 node
→ GET 每个 worker/rank cursor
→ reconcile
→ Cache.Restore + Tracker.Restore
```

恢复只允许写入空 Cache 和空 Tracker，防止与 Kafka Apply 竞争或覆盖运行中状态。

Loader 对读到的不一致做内存级安全修复并记录统计，不直接写回 Redis：

- placement 缺少反向索引：补入恢复结果；
- 反向索引指向不存在节点/placement：丢弃该反向项；
- 只剩元数据的孤儿节点：不加载；
- parent 指向不存在节点：保留原 ParentHash 并记录告警；这可能来自合法的父节点单独删除，查询会在断链处安全停止；
- 缺失或损坏 cursor：不猜测 Healthy，恢复为未初始化语义。

## 10. Catch-up 与 Ready

恢复阶段状态机为：

```text
Idle → Snapshot → CatchUp → Ready
```

API 在 CatchUp 完成前保持 inactive/not-ready。Consumer 按 partition 记录成功处理进度：

- 收到消息时设置 `InFlight=true`；
- 只有消息允许 Mark、同步 Commit 完成后，才设置 `InFlight=false` 并更新 `MessageTime/CompletedAt`；
- 任一 partition 仍有 in-flight 消息时不得 Ready；
- 每个已见 partition 必须满足“消息时间足够新”或“成功完成后持续 idle”；
- 未见过的空 partition 等待一个完整 idle 窗口后视为排空；
- partition 数量来自必填配置 `kafka_partition_count`。

追平失败、超时、Consumer/KESS/HTTP/elector 退出或 catch-up 期间失租，都会终止启动，而不是带着旧 snapshot 对外服务。

由于 fwkafka 不暴露 Kafka High Watermark，当前判定仍是基于消息时间和 idle window 的近似判定，不是精确 offset lag，见 TODO。

## 11. 配置层保护

与一致性直接相关的配置保护包括：

- `kafka_partition_count` 必须为正数；
- Leader lease/renew 必须为正，且 lease 大于 renew；
- Redis Sink 默认开启；Recovery 默认开启；
- 禁止开启 Sink 但关闭 Recovery，避免进程从空内存开始覆盖 snapshot；
- Sink shard、retry、cursor TTL、恢复并发与超时参数拒绝负值；
- Redis Sink 与 Recovery 共用同一个 prefix 字段，避免读写不同 keyspace。

## 12. 当前保证总结

在单个有效 Leader、不发生旧 Leader 跨 lease 写入、配置的 partition 数正确、cursor 未过期的前提下，当前实现提供：

- Kafka per-partition 顺序处理；
- worker/rank 级 sequence 去重、Gap 检测和 Clear Barrier 恢复；
- Redis 先于内存和 Kafka offset 的提交顺序；
- Redis 故障不推进 Kafka offset；
- 进程崩溃后的 at-least-once 重放和幂等收敛；
- Redis snapshot 到内存正反向索引的恢复；
- Catch-up 前不开放业务服务；
- 不可信数据失败安全地进入 Stale，而不是继续污染索引。

这里的“一致”指系统不会把未持久化的增量当作已提交，并能在明确边界内恢复到自洽状态；它不等价于跨 Kafka、Redis、内存的分布式事务。

## 13. TODO

以下事项按一致性风险优先级排序。

### P0：Leader fencing

- [ ] 为每次 Leader 任期生成严格单调的 fencing token，并写入 Redis。
- [ ] 让业务数据写入和 cursor 推进在 Redis 侧校验 token；旧 token 必须被拒绝，而不只是记录观测指标。
- [ ] cursor 更新同时校验 epoch 和 sequence 单调性，防止旧 Leader 将 cursor 回退。
- [ ] 增加“旧 Leader Flush 跨过 lease deadline、新 Leader 已开始写入”的故障注入测试。

验收标准：任意暂停、网络延迟、续租超时和主备切换组合下，旧 Leader 都不能在新任期覆盖业务数据或 cursor。

### P0：Cursor TTL 的业务安全边界

- [ ] 明确 worker/rank 在 Clear 后可能静默的最长时间，并证明默认 72 小时 TTL 大于该上界；如果没有可靠上界，cursor 不应自动过期。
- [ ] 为 cursor GC 引入可证明安全的永久删除信号或 tombstone，而不是仅以“长时间无写入”判定无用。
- [ ] 增加“Clear 已提交、静默超过 TTL、随后收到连续普通增量”的恢复测试。

验收标准：合法流不会仅因静默超过 TTL 丢失可信基线并永久进入 Stale。

### P1：精确 Catch-up 水位

- [ ] 推动 fwkafka 暴露每个 partition 的 High Watermark / lag，或提供等价的管理接口。
- [ ] 用 `current offset >= startup high watermark` 替换消息时间与 idle 的启发式判定。
- [ ] 启动时从 Kafka metadata 校验实际 partition 数与 `kafka_partition_count`，配置漂移时拒绝 Ready。
- [ ] 增加 partition 扩容、空 partition、单 partition 长 backlog 和时钟偏差测试。

验收标准：Ready 表示启动时所有 partition 的目标 offset 已处理完成，而不是“最近看起来没有新消息”。

### P1：Redis 部分写与恢复验证

- [ ] 对业务 Pipeline 的每个命令位置做部分成功/超时故障注入，验证重试和 Loader 能收敛。
- [ ] 为 snapshot 增加 generation/checksum 或恢复前后版本校验，检测加载过程中可能出现的跨版本视图。
- [ ] 明确损坏 node、WRONGTYPE、注册表丢失等情况是自动修复、隔离还是阻止启动，并为每种策略补测试和告警。
- [ ] 为 reconcile 后的结果提供可选后台回写修复，避免同一脏数据在每次启动重复出现。

验收标准：任意单命令部分成功不会造成 cursor 领先业务数据；无法安全修复的数据必须阻止 Ready 并给出明确证据。

### P2：并发与吞吐边界

- [ ] 评估全局 `mutationMu` 在多 partition、高 QPS 和 Redis 慢请求下的吞吐与尾延迟。
- [ ] 如需拆锁，设计能够覆盖“不同 worker 共享同一 PrefixHash 节点”的锁粒度，不能只按 worker 分片。
- [ ] 校准 Sink shard 数、PipelineDepth、ScanBatchSize 和恢复并发的生产默认值。

验收标准：优化后仍保持 Stage 基线稳定、共享节点 parent/placement 一致及 per-partition 顺序。

### P2：可观测性与运维闭环

- [ ] 将当前内存 Metrics 接入正式指标系统，暴露 flush 成功率/耗时、Retry、Gap、Stale、恢复耗时、不一致类型、worker set 大小和疑似旧 Leader 写入。
- [ ] 为 Redis cursor 与 Kafka committed offset 的异常关系建立巡检或告警。
- [ ] 建立 Big Hash/Big Set 软硬阈值告警及拆分预案。
- [ ] 更新 `architecture.md`、`kafka-events.md`、`storage.md` 中仍描述旧架构的段落，以本文件和当前代码为准。

验收标准：值班人员可以从指标和日志判断故障位于 Kafka、Leader、Redis Sink、恢复还是具体 worker/rank，并能定位最后可信水位。
