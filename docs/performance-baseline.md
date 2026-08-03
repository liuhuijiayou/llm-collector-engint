# 性能微基准与首版基线

本文记录 Lucario 第一阶段性能测试的运行方式、数据模型和首份本机基线。基准用于发现版本回归和定位热点，不等同于生产 Redis、Kafka 或 KESS 的容量结论。

## 1. 运行方式

```bash
./script/run-benchmarks.sh
```

默认每个样本至少运行 `300ms`，重复 5 次。可以覆盖采样参数：

```bash
LUCARIO_BENCH_TIME=1s LUCARIO_BENCH_COUNT=10 ./script/run-benchmarks.sh
```

Sink 与 Recovery 基准会在回环地址启动临时 `miniredis`。受限执行环境必须允许绑定 `127.0.0.1`。比较两个版本时应使用相同机器、Go 版本、`GOMAXPROCS` 和采样参数；推荐把完整输出交给 `benchstat`，不要只比较单次结果。

需要定位热点时可以只运行一个场景并生成 profile：

```bash
go test ./pkg/kvcache \
  -run '^$' \
  -bench '^BenchmarkStageBatch/Hashes_64$' \
  -benchtime=5s \
  -cpuprofile=/tmp/lucario-kvcache-cpu.pprof \
  -memprofile=/tmp/lucario-kvcache-mem.pprof

go tool pprof -top /tmp/lucario-kvcache-cpu.pprof
go tool pprof -top -alloc_space /tmp/lucario-kvcache-mem.pprof
```

部分内部 Go 发行版不包含 `pprof` 工具，此时 profile 文件仍会正常生成，可以复制到安装了 `github.com/google/pprof` 的分析环境打开。

## 2. 覆盖范围

| 基准 | 数据规模 | 测量内容 |
| --- | --- | --- |
| `BenchmarkDecodeBatch` | 1 / 10 / 100 / 1000 events | 原生 MsgPack KVEventBatch 解码 |
| `BenchmarkDecodeStoredHashes` | 1 / 8 / 64 / 256 hashes | 单个 BlockStored 的 hash 数量扩展性 |
| `BenchmarkApplyBatch` | 1 / 8 / 64 hashes | 已存在前缀上的幂等 Apply 成本 |
| `BenchmarkStageBatch` | 1 / 8 / 64 hashes | 正式状态不变时计算 Redis 净差分的成本 |
| `BenchmarkMatchPrefix` | 1千 / 10万 nodes，8 / 128 prefix | 命中、未命中与索引规模影响 |
| `BenchmarkMatchPrefixParallel` | 10万 nodes，128 prefix | 并行只读查询吞吐 |
| `BenchmarkFlush` | 1 / 10 / 100 puts | Sink 命令构造、Pipeline 和本机 TCP 往返 |
| `BenchmarkLoadSnapshot` | 1千 / 1万 nodes | Snapshot 枚举、Pipeline 加载、解码与重建 |
| `BenchmarkKVWritePipeline` | 1～1000 events，1～1000 hashes | Decode → Cursor → Stage → Sink → Publish → Commit 跨模块写链路 |

Fixture 构造、Snapshot 预填充和 Redis 预热均在计时区外。所有数据都是确定性的，不依赖随机种子。

## 3. 2026-08-04 基线

环境：

- OS / Arch：Darwin / arm64
- CPU：Apple M3 Pro
- Go package benchmark 并行度后缀：`-12`
- 参数：`-benchtime=300ms -count=5`
- Redis：`miniredis`，本机 TCP

下表取 5 次采样的中位数，时间做了适度取整；分配量在 5 次采样中稳定。

| 场景 | 中位时间 | 内存/操作 | 分配/操作 |
| --- | ---: | ---: | ---: |
| Decode 1 event | 3.22 µs | 2.8 KB | 69 |
| Decode 10 events | 25.2 µs | 23.4 KB | 460 |
| Decode 100 events | 253 µs | 242 KB | 4,337 |
| Decode 1000 events | 2.46 ms | 2.46 MB | 43,047 |
| Decode Stored 256 hashes | 22.4 µs | 31.4 KB | 87 |
| Apply 1 hash | 0.93 µs | 1.3 KB | 13 |
| Apply 8 hashes | 6.05 µs | 9.3 KB | 80 |
| Apply 64 hashes | 57.8 µs | 87.6 KB | 614 |
| Stage 1 hash | 2.21 µs | 3.6 KB | 27 |
| Stage 8 hashes | 14.8 µs | 26.0 KB | 175 |
| Stage 64 hashes | 135 µs | 236 KB | 1,357 |
| Match 10万 nodes / 8 prefix | 2.86 µs | 2.4 KB | 34 |
| Match 10万 nodes / 128 prefix | 49.1 µs | 37.0 KB | 514 |
| Match 10万 nodes / 128 prefix，并行 | 11.6 µs | 37.0 KB | 514 |
| Match miss | 26 ns | 0 | 0 |
| Sink Flush 1 put | 103 µs | 5.8 KB | 195 |
| Sink Flush 10 puts | 220 µs | 27.1 KB | 862 |
| Sink Flush 100 puts | 1.35 ms | 237 KB | 7,618 |
| Recovery 1千 nodes / 10 workers / C4 / D500 | 6.06 ms | 2.4 MB | 42,982 |
| Recovery 1万 nodes / 100 workers / C4 / D500 | 65.1 ms | 24.1 MB | 429,363 |
| Recovery 1万 nodes / 100 workers / C1 / D100 | 71.2 ms | 24.2 MB | 430,303 |
| Recovery 1万 nodes / 100 workers / C8 / D1000 | 61.7 ms | 24.1 MB | 429,228 |

其中 `C` 表示 `LoadConcurrency`，`D` 表示 `PipelineDepth`。

## 4. 首轮观察

1. Decode、Apply、Stage 的时间与事件/hash 数量基本线性增长。
2. `StageBatch` 的分配成本明显高于直接 Apply；64 hashes 时约为 236 KB、1,357 次分配，适合作为首个 pprof 优化对象。
3. `MatchPrefix` 的成本主要由请求 prefix 长度决定，1千和10万节点下的命中延迟接近；当前实现每层构造候选 map 和结果副本，128 prefix 产生 514 次分配。
4. Sink 结果包含 `miniredis` 实现和本机 TCP 成本，只能做代码回归。真实 Redis Proxy、跨机网络及 Pipeline 部分失败需要在第二阶段测试。
5. 本机模拟环境中，1万节点 Recovery 从 `C1/D100` 调到 `C8/D1000` 约快 13%，但该结论不能直接用于生产默认值，必须用真实 Redis 复测。

## 5. 回归判定

在相同环境下使用 `benchstat` 比较基准分支和目标分支：

- `ns/op` 中位数退化超过 10%：需要解释或优化；
- `B/op`、`allocs/op` 增长超过 10%：默认视为回归；
- Sink/Recovery 的本机网络基准波动较大，除相对变化外还应查看 5 次样本离散程度；
- 优化必须继续通过普通单测和 `go test -race ./...`，不能以一致性换取吞吐。

下一阶段应补充真实 Redis 基准、CPU/Heap pprof，以及 Kafka → Sink → Commit 的全链路容量测试。

## 6. 跨模块 KV 写链路基线

`BenchmarkKVWritePipeline` 从 `KafkaKVEventMessage` 开始，覆盖 KVEventBatch 解码、Sequence Cursor、Stage、Sink、正式 Cache 发布和 Cursor Commit。它不包含 Kafka 网络、外层 Typed Envelope 解码及 Kafka offset commit。

`NoopSink` 保留完整 Stage/Publish 路径，但 Flush 立即成功；`MiniRedis` 使用正式 `kvsink.Sink` 和本机 TCP。下表为相同环境、`-benchtime=300ms -count=5` 的中位数。

| Events × Hashes/Event | 总 Hashes | NoopSink | MiniRedis | MiniRedis 内存/操作 |
| --- | ---: | ---: | ---: | ---: |
| 1 × 1 | 1 | 5.89 µs | 114 µs | 12.4 KB |
| 1 × 8 | 8 | 21.5 µs | 222 µs | 54.2 KB |
| 1 × 64 | 64 | 181 µs | 1.16 ms | 431 KB |
| 1 × 256 | 256 | 654 µs | 4.08 ms | 1.71 MB |
| 10 × 8 | 80 | 231 µs | 1.35 ms | 555 KB |
| 100 × 1 | 100 | 462 µs | 1.90 ms | 799 KB |
| 1000 × 1 | 1000 | 4.74 ms | 17.6 ms | 8.16 MB |
| Duplicate，1 × 64 | 64 | 8.79 µs | 不 Flush | 8.9 KB |

首轮观察：

1. 小消息主要受 Redis 固定往返影响：1 hash 从 NoopSink 的 5.89 µs 增长到 MiniRedis 的 114 µs。
2. 批量可以摊薄固定成本，但 1000-event 消息即使在本机模拟 Redis 上也达到约 17.6 ms，并产生约 8.16 MB、13 万次分配，需要关注生产 P99 和 GC。
3. 总 hash 数接近时，多事件比单个长链更贵：`100 × 1` 比 `10 × 8` 有更高的解码和事件遍历成本。
4. Duplicate 会跳过 Stage 和 Redis，但当前在 Cursor 判重前必须先解码 Payload；64-hash Duplicate 的 8.79 µs 基本反映解码和游标成本。
5. 所有场景在计时后校验内存 Cursor、Redis Cursor、Flush 次数和 MatchPrefix 结果，基准同时承担跨模块一致性回归检查。
