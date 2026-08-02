# 讨论：Layer E（Redis Sink）与 Layer F（Recovery & Observation）实现

> 状态：讨论收敛，待出实施计划 | 轮次：R8 | 日期：2026-08-01

## 🔵 当前焦点

- 出正式实施计划（Layer E + Layer F + main.go 接线）

## ⚪ 待讨论

- [ ] 是否同步修订 `docs/layer-e-redis-sink.md` / `docs/layer-f-recovery-observation.md`
- [ ] 本次实现范围（E+F 全量含接线 / 仅 E / 不接线）
- [ ] 裂脑 fencing 首版是否只做观测（倾向：是，文档 Q4）

## ✅ 已确认（详见 decisions/layer-ef-six-corrections.md）

| # | 决策 | 一句话理由 |
| --- | --- | --- |
| D1 | 放弃 `SCAN`，新增 `kv:workers` 注册表枚举 | kedis `Scan` 运行时报 `ErrKedisNotSupport` |
| D2 | 放弃 RedisJSON，改用原生 Hash | kedis 无 JSON 封装，本地无法单测；文档自己把 Hash 列为逃生方案 |
| D3 | **改为同步确认 flush 后再 Ack**（推翻文档 Q1） | 无 seek 能力，异步必丢 `C−R` 条事件 |
| D4 | 首版「收到 delta 立即 flush」不等批 | 单 partition 串行，等批会降到约 5 条/秒 |
| D5 | cursor 持久化 `"state\|seq"` 而非只存 SeqHi | 缺 state 会全流 Stale 冻结，或误判 Healthy 污染索引 |
| D6 | 保留反向索引作「枚举目录」，删除 Clear Lua | Clear 用 `StagedDelta` 精确 `HDEL` 即可，无需 `SMEMBERS` |

### 核心不变量

```
C ≤ R        C = Kafka group 已提交 offset，R = Redis durable watermark
S = C        重放起点，fwkafka 唯一行为，不可配置
```

### Redis Key Schema（最终）

| Key | 类型 | 用途 |
| --- | --- | --- |
| `{p}kv:node:{hash}` | Hash | `__parent` + `{inst}\|{rank}\|{medium}` → Unix 秒 |
| `{p}kv:worker:{inst}:{rank}` | Set | 该 worker 的 hash 集合（枚举目录） |
| `{p}kv:workers` | Set | `"{inst}\|{rank}"` 全集（新增，替代 SCAN） |
| `{p}kv:cursor:{inst}:{rank}` | String | `"healthy\|42"`（新增 state） |
| ~~`kv:kafka_offset:*`~~ | — | **删除**，同步 flush 后无需 seek 起点 |
| `{p}kv:leader:epoch` | String | 仅观测，首版不做 CAS |

## ❌ 已否决

| 方案 | 否决理由 |
| --- | --- |
| `KccScan` 遍历分片 | 泄漏 Redis 分片拓扑，扩容行为变化，资源支持性未知 |
| 只存 `nodes` | 信息完备但 `SCAN` 被禁，无法枚举 |
| 只存 `workerHashes` | 丢 parent → `MatchPrefix` 报废；丢 medium → 无法路由 |
| 按 hash 分片全局目录 `kv:nodes:0..255` | 丢 worker 归属，无法检出 Clear 半途崩溃残留 |
| 自建 sarama consumer 以支持 seek | 需重写 Layer A，风险与工作量过大 |
| 异步 flush + 接受丢数据 | 每次崩溃丢 `C−R` 条，worker 长期 Stale |

## 📁 归档

| 问题 | 结论 |
| --- | --- |
| kedis `Scan` 可用性 | 不可用；`SScan`/`SMembers`/`HGetAll` 可用 |
| RedisJSON 本地可验证性 | 不可验证（无 docker/redis-server，miniredis 无 JSON 模块） |
| fwkafka 是否暴露 seek/highWatermark | 均不暴露；`KSConsumerSession` 仅 3 个方法 |
| sequence vs offset | 两套独立编号，不可互推，必须都恢复 |
| `Cache` 编码方案 | 一个 PrefixNode = 一个 Hash；根节点 `__parent` 存空串（不可用 `"0"`） |
| 反向索引为何必需 | 枚举目录（非「持久化第二份状态」） |
