# 以候选 Worker 为主要查询入口

**决策时间**：#R1
**状态**：已确认
**关联大纲**：[返回大纲](../outline.md)

---

## 背景

### 问题/需求

当前 Layer D 使用 `PrefixHash → PrefixNode → Placements` 正向索引和 `WorkerKey → PrefixHash` 反向索引。约 2000 个活跃 Worker 并发写入时，不同 Worker 会竞争 worker shard 和 node shard；正反向索引还需要在同一临界区维护一致性。

未来查询接口已确定以调用方给定的候选 Worker 为主要入口，不要求仅凭 PrefixHash 立即反查模型中的全部 Worker。

### 约束条件

- 同一 InstanceName 的 Kafka KV 事件由 Instance Actor 串行执行。
- 不同 Worker 可以并发写入。
- 查询与周期快照可能和写入并发。
- 同一 PrefixHash 可以存在于多个 Worker。
- 数据结构需要支持 Worker/rank 级 Clear。

---

## 目标

让内存索引方向与候选 Worker 查询模式和 Actor 单写者模型一致，降低 2000 Worker 场景中的跨 Worker 锁竞争及正反向双索引维护复杂度。

---

## 方案对比

| 方案 | 描述 | 优势 | 劣势 | 决策 |
|------|------|------|------|------|
| 共享 PrefixHash 索引 | 保留 `PrefixHash → Placements` 与分片锁 | 全模型按 Hash 反查高效 | 多 Worker 竞争共享节点，需双索引 | 否 |
| 单模型大锁 | 合并分片，用一把 RWMutex 保护全部索引 | 实现简单 | 同模型 2000 Worker 写入串行 | 否 |
| Worker 私有索引 | 使用 `WorkerKey → PrefixHash` 作为主要索引 | 写入所有权清晰，候选查询自然，Clear 简单 | 元信息可能重复，不适合全模型 Hash 反查 | 是，作为后续设计方向 |

---

## 最终决策

### 选定方案

后续技术设计以候选 Worker 定向查询为主要访问模式，并优先评估以下索引方向：

```text
(ModelName, Role)
└── WorkerKey
    └── PrefixHash
        ├── ParentHash
        └── Medium placements
```

### 决策理由

- 查询请求本身已经提供候选 Worker，无需维护全模型 PrefixHash 到所有 Worker 的共享反查表。
- Worker 私有索引与 Instance Actor 的单写者执行模型更一致。
- 不同 Worker 不再共同修改同一个 `PrefixNode.Placements`，可显著减少跨 Worker 写锁竞争。
- Worker/rank Clear 可直接删除或清空对应 WorkerState。
- 可以取消正向、反向双索引的一致性维护。

### 预期效果

- 2000 Worker 并发写入时，锁竞争主要局限于 Worker 注册表和同一 Worker 的查询读写。
- 移除 worker shard、node shard 和多 Node 锁排序等复杂逻辑的可能性提高。
- 查询复杂度转为与候选 Worker 数和请求 Hash 数相关。

---

## 被否决的方案

### 单模型大锁

- **否决原因**：会把同模型下所有 Worker 的写入重新串行化，与 2000 Worker 并发目标冲突。
- **重新考虑条件**：实测写入频率极低且维护复杂度优先级远高于吞吐。

### 继续以共享 PrefixHash 反查为核心

- **否决原因**：与已确认的候选 Worker 查询模式不匹配，且保留跨 Worker 共享节点和双索引维护成本。
- **重新考虑条件**：未来出现高频的全模型 PrefixHash 反查需求。

---

## 相关链接

- [讨论大纲](../outline.md)
