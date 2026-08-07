# 讨论：KV Cache 候选 Worker 查询与索引设计

> 状态：已收敛 | 轮次：R7 | 日期：2026-08-06

## 🔵 当前焦点

- **转入实施规划：重构 Worker 私有写路径与快照恢复**

## ⚪ 待讨论

- [ ] 查询实现前统一 candidate identity 与 Role 规则
- [ ] 查询实现时评估逐 Worker 扫描 benchmark，决定是否需要 Bitmap
- [ ] 后续评估 Unspecified 到真实 Role 的状态迁移

## ✅ 已确认

- 未来查询以候选 Worker 为主要入口 → [D01-candidate-worker-query](./decisions/D01-candidate-worker-query.md) (#R1)
- 候选集可能接近全部 2000 Worker → [D02-query-semantics-and-scale](./decisions/D02-query-semantics-and-scale.md) (#R2)
- 每个累计 PrefixHash 独立命中，不依赖连续 ParentHash 链 → [D02-query-semantics-and-scale](./decisions/D02-query-semantics-and-scale.md) (#R2)
- ParentHash 只需在 Worker 内保持一致 → [D02-query-semantics-and-scale](./decisions/D02-query-semantics-and-scale.md) (#R2)
- 首版采用 Worker 私有 map 与逐候选查询，Bitmap 延后到压测不达标时 (#R3)
- 本次仅改写入路径和快照恢复，查询继续占位 (#R5)
- Discovery 缺失时继续使用 `ScheduleRoleUnspecified` 并输出 Warning (#R7)
- RPC Decode Worker Role 冲突本次暂不处理 (#R6)
- 增加 2000 Worker 并行写 benchmark 作为验收基线 (#R7)

## ❌ 已否决

- 为查询保留全模型 ParentHash 一致性约束（业务仅要求 Worker 内一致）(#R2)
- 在没有性能数据前预先引入 Bitmap 双索引 (#R3)
- Discovery 缺失时直接 Retry 并阻塞消息处理 (#R6)
- Discovery 缺失时默认填充 PD Role (#R7)
- 本次同步实现查询和修复 RPC Role 过滤 (#R5-R6)

## 📁 归档

| 问题 | 结论 | 详情 |
|------|------|------|
| 查询入口 | 调用方提供候选 Worker | [→ 决策](./decisions/D01-candidate-worker-query.md) |
| 命中语义与规模 | 近全量候选、独立 Hash 命中、ParentHash Worker 内一致 | [→ 决策](./decisions/D02-query-semantics-and-scale.md) |
| 本次实施范围 | Worker 私有写路径、快照恢复、2000 Worker benchmark | 查询保持占位 |
| Role 缺失策略 | Unspecified + Warning | 接受后续 Role 漂移风险 |
| 当前代码基线 | 工作区无 Go 文件修改；Role/RPC 已在 HEAD | 提交 `c3f0616` |
