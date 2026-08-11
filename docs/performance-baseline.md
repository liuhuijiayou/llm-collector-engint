# 性能微基准

## 1. 运行方式

```bash
./script/run-benchmarks.sh
```

默认每个样本至少运行 `300ms`，重复 5 次。可通过 `LUCARIO_BENCH_TIME` 和 `LUCARIO_BENCH_COUNT` 覆盖。比较版本时应固定机器、Go 版本与 `GOMAXPROCS`，并使用 `benchstat` 比较完整样本。

定位内存 Apply 热点示例：

```bash
go test ./pkg/kvcache \
  -run '^$' \
  -bench '^BenchmarkApplyBatchDirect/Hashes_64$' \
  -benchtime=5s \
  -cpuprofile=/tmp/lucario-kvcache-cpu.pprof \
  -memprofile=/tmp/lucario-kvcache-mem.pprof
```

## 2. 当前覆盖范围

| 基准 | 测量内容 |
| --- | --- |
| `BenchmarkDecodeBatch` | 原生 MsgPack KVEventBatch 解码 |
| `BenchmarkDecodeStoredHashes` | 单个 BlockStored 的 hash 数量扩展性 |
| `BenchmarkApplyBatchDirect` | 不构造 Redis delta 的正式内存 Apply |
| `BenchmarkApplyBatchDirectParallelWorkers` | 同模型不同 Worker 在 PrefixHash 分片上的并行 Apply |
| `BenchmarkKVWritePipeline` | Decode → Cursor → Validate → Memory Apply → Cursor Commit |
| `pkg/kvsnapshot` 基准/测试 | 完整快照导出、编码、分块与恢复（后续补充规模化 benchmark） |

Redis 已退出 Kafka 事件热路径，因此旧的 `StageBatch`、逐事件 `Sink.Flush` 和 `MiniRedis` 写链路基线不再代表当前架构，也不再由默认脚本执行。
`MatchPrefix` 查询算法当前置空，因此查询 benchmark 也已移除，待新语义实现后重新建立基线。

## 3. 回归判定

- `ns/op` 中位数退化超过 10%：需要解释或优化；
- `B/op`、`allocs/op` 增长超过 10%：默认视为回归；
- 写链路重点关注 hash 总数、batch 事件数和 cursor 锁竞争；
- 快照链路独立关注能否在 10 分钟周期内完成、峰值额外内存和 Redis 写入带宽；
- 优化必须继续通过普通单测与 race 测试。

架构切换后的正式数值基线尚待在目标机器重新采集，旧 Stage/Sink 数值不应与新路径直接比较。
