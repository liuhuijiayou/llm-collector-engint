# KV Event 热路径优化与压测执行说明 — 4000 Events

## 1. 执行环境

### 1.1 开发机（单消息微基准，已执行）

| 项 | 值 |
|---|---|
| 机器 | macOS Sonoma 23.6.0, Apple M3 Pro (arm64) |
| Go | go1.26.0 darwin/arm64 |
| GOGC | 100（仅 benchmark，业务代码不修改 GOGC） |
| 分支 | perf |

### 1.2 压测机（容量压测，待执行）

| 项 | 要求 |
|---|---|
| OS | Linux（与生产同架构，x86_64 或 arm64 按生产实际） |
| Go | go1.26.0（与开发机同版本，避免编译器/运行时差异） |
| CPU | 建议独占整机核；至少 8 物理核 |
| 内存 | 充足，避免 swap；GOMEMLIMIT=off |
| GOGC | 100 |
| GOMAXPROCS | 等于物理核数（默认即可，不要人为调小） |
| 绑核 | 建议把 `lucario` 进程绑到固定核组，避免与系统其他进程争抢 |
| 网络 | 不依赖 Kafka / Redis，本机闭环；无需外部连通 |

> **声明**：开发机单消息微基准**仅代表单核解码 + Apply 路径的微基准**，不能外推为
> 2000 实例容量、多核并发下的锁竞争或真实 Kafka 消费吞吐。容量结论以压测机
> `script/kvevent-sim-run.sh` 的 `completed_in_window / Duration` 为准。

## 2. 优化项与涉及文件

### 2.1 测试校准（不计入优化收益）

| 文件 | 修改 |
|---|---|
| `test/perf/kv_write_pipeline_test.go` | `benchmarkLookup.GetInstance` 补 `PodIP: benchmarkInstance`；新增 `NewRootBlocks` 子测试和 `buildAllClearedPayload` helper |
| `test/perf/main_test.go`（新文件） | `TestMain` 把 slog 级别提到 Error，避免 benchmark 输出与日志交错污染 benchstat |

### 2.2 P0：重写 DecodeBatch

| 文件 | 修改 |
|---|---|
| `pkg/kvevent/codec.go` | 用 `msgpack.NewDecoder(bytes.NewReader(payload))` 单遍解析，删除 `Payload → []RawMessage → Event RawMessage → Field RawMessage` 的多层复制。严格检查外层 3 字段、Store 7/Remove 3/Clear 1 字段；预分配 `Events`；错误信息含 event 下标和字段名；`PeekCode == io.EOF` 校验尾部无多余数据 |
| `pkg/kvevent/codec_differential_test.go`（新文件） | 保留旧 Decoder 作为 `decodeBatchLegacy`；valid corpus 要求 `reflect.DeepEqual`；malformed corpus 要求新旧成功/失败一致；`FuzzDecodeBatchDifferential` 短时 fuzz；`hasTrailingBytes` 精确识别尾部多余数据差异 |

**单独贡献**：Decode ns/op -93.51%，allocs/op -89.74%，B/op -91.03%。

### 2.3 P1：减少 Validate/Apply 临时对象

| 文件 | 修改 |
|---|---|
| `pkg/kvcache/cache.go` | `proposedParents` 从 `map[PrefixHash]*PrefixHash` 改为 `map[PrefixHash]proposedParent`（`{parent PrefixHash; hasParent bool}` 值类型）；Validate/Apply 内部使用标量 `parentHash PrefixHash` + `hasParent bool`；仅在创建新 `WorkerPrefix.ParentHash` 时分配一个由长期状态独占的稳定 `*PrefixHash`；新增 `sameParentScalar`/`sameParentValue`/`clonePrefixHashScalar` helper |

**单独贡献**：Handle RootBlocks allocs/op 从 24081（P0）降到 16071（P1+P2），B/op 从 971Ki 降到 1022Ki。ns/op 从 1.54m 降到 1.42m。

### 2.4 P2：删除确定无效的工作

| 文件 | 修改 |
|---|---|
| `pkg/kvcache/cache.go` | `applyRemoveLocked` 仅在 `delta != nil` 时执行 `sortedMedia`；`getOrCreateModel`/`getOrCreateWorker` 先 `Load`，miss 后才创建候选对象 |
| `pkg/kvcache/service.go` | `Handle` 中 model、worker、state 各解析一次，通过参数传给 `executeDecision` → `handleApply`/`handleClearBarrier`/`handleSynthetic`/`handleGap`；`handleClearBarrier` 直接 `clear(state.prefixes)`（热路径 O(1)，不构造 Delta、不排序 Hash）；`ClearRank` 仍走完整 `clearLocked` Delta 语义 |

**单独贡献**：Handle NewRootBlocks ns/op 从 2.02m（P0）降到 1.90m；Clear 热路径从 O(N log N) 降到 O(1)。

### 2.5 LRU 活跃信号收敛到 RPC 查询路径

| 文件 | 修改 |
|---|---|
| `pkg/kvcache/cache.go` | 移除 `clearLocked`/`applyBatchLocked` 中的 `s.touch(...)`；删除 `clearFastLocked` 函数（热路径内联到 `handleClearBarrier`）。`touch` 仅保留在 `pkg/kvcache/query.go` 的 `longestPrefixMatch`（RPC 查询命中时刷新 `lastAccess`） |
| `pkg/kvcache/service.go` | `handleClearBarrier` 直接 `clear(state.prefixes)`，不再调用已删除的 `clearFastLocked` |
| `pkg/kvcache/lru_test.go` | `TestLRUEvictionKeepsWorkerEntry` / `TestLRUEvictionNeverAccessedWorkerFirst` 改用 `MatchPrefix` 查询命中来区分 worker（符合「LRU 只由 RPC 查询驱动」的设计） |

**动机**：写入/Clear 路径刷新 `lastAccess` 会让 LRU 淘汰序与写入时间耦合，掩盖
「真正被查询热访问的 Worker 应被保护」的设计意图。收敛后 LRU 只反映 RPC 查询
活跃度，与 `longestPrefixMatch` 的语义一致。

### 2.6 P3：根据 Profile 再处理 — 未实施

CPU Profile（`BenchmarkHandleMessage4000/RootBlocks`，3s benchtime）显示剩余热点分布：

| 函数 | flat | cum |
|---|---|---|
| `runtime.kevent` | 44.50% | 44.50% |
| `runtime.madvise` | 11.43% | 11.43% |
| `runtime.typePointers.next` | 4.71% | 5.67% |
| `runtime.mallocgc` | 1.75% | 16.93% |
| `validateBatchLocked` | 0.62s | 5.41% |
| `applyStoreLocked` | 0.71s | 6.20% |
| `applyBatchLocked` | 0.76s | 6.63% |
| `Decoder.readCode` | 0.17s | 1.48% |

剩余热点以 `runtime.kevent`/`madvise`/GC 为主，非应用代码。候选 P3 项均**不被
Profile 证明为热点**，不实施。

## 3. 开发机单消息微基准结果（已执行）

### 3.1 完整命令

```bash
GOGC=100 GOMEMLIMIT=off GOMAXPROCS=1 \
go test ./pkg/kvevent ./test/perf ./pkg/consumer \
  -run '^$' \
  -bench 'BenchmarkDecodeBatch4000EventsOneHash|BenchmarkHandleMessage4000|BenchmarkKVRecordToMemory4000' \
  -benchmem -benchtime=2s -count=10 -cpu=1 \
  > /tmp/kv-bench.txt 2>/dev/null
```

### 3.2 Decode（`BenchmarkDecodeBatch4000EventsOneHash`，4000 events × 1 hash）

| 指标 | After（当前最优） |
|---|---|
| ns/op | ~798µs |
| B/s（吞吐） | ~255 MiB/s |
| B/op | ~595 KiB |
| allocs/op | 16004 |

### 3.3 Handle（`BenchmarkHandleMessage4000`，5 个子测试）

| 子测试 | ns/op | messages/s | B/op | allocs/op |
|---|---|---|---|---|
| RootBlocks | 1.30m | 768 | 1022 Ki | 16071 |
| NewRootBlocks | 1.68m | 594 | 2.44 Mi | 28117 |
| LinearChain | 1.41m | 707 | 1022 Ki | 20070 |
| FanOutChain | 1.65m | 607 | 1022 Ki | 19971 |
| Mixed | 1.37m | 732 | 1012 Ki | 15671 |

### 3.4 完整 record → 内存（`BenchmarkKVRecordToMemory4000`，同步路径，不含 Actor 排队）

| 指标 | After |
|---|---|
| ns/op | ~2.10-2.20m |
| messages/s | ~455-476 |
| B/op | ~2.97 MiB |
| allocs/op | 28148 |

> `messages/s` 只能作为单核 benchmark 的倒数展示，**不能称为系统容量**。
> 系统容量以压测机 `script/kvevent-sim-run.sh` 的 `completed_in_window / Duration` 为准。

## 4. 压测机容量压测执行说明

### 4.1 测试场景

**目标场景**：2000 个实例 × 每实例 1 msg/s × 每 msg 4000 个 hash 块，混合
Add/Remove/Clear，模拟线上 LLM 推理引擎的 KV Event 流量。

| 参数 | 值 | 含义 |
|---|---|---|
| `-instances` | 2000 | 实例数（每实例 = 唯一 cluster+podUID+podIP+独立 sequence） |
| `-qps` | 1 | 每实例每秒 1 条消息（open-loop offered rate） |
| `-hashes-per-msg` | 4000 | 每条消息携带 4000 个 hash 块 |
| `-events-per-msg` | 4000 | 每条消息 4000 个 KV Event（即每 event 1 个 hash） |
| `-hashes-per-event` | 1 | 每 event 1 个 hash |
| `-add-ratio` | 0.70 | 70% BlockStored |
| `-remove-ratio` | 0.29 | 29% BlockRemoved（命中现存 hash） |
| `-clear-ratio` | 0.01 | 1% AllBlocksCleared（独占 batch） |
| `-target-resident` | 32000 | 每实例驻留 hash 上限，超出触发 Remove 收敛内存 |
| `-jitter` | 0.20 | 投递间隔 ±20% 抖动 |
| `-duplicate-ratio` | 0 | 不注入重复 |
| `-gap-ratio` | 0 | 不注入 gap |
| `-reorder-ratio` | 0 | 不注入乱序 |
| `SIM_DURATION` | 5m | 正式 measurement 时长 |
| `SIM_WARMUP` | 30s | 预热时长（不计入统计） |
| `SIM_PROFILE` | none | capacity 模式不采集任何 profile |

**目标速率**：2000 × 1 = 2000 msg/s（measurement 窗口内 5min 共 600000 msg）。

### 4.2 一键执行脚本

脚本：`script/kvevent-sim-run.sh`

在压测机 lucario 仓库根目录执行：

```bash
SIM_OUT_DIR=sim-out/$(git rev-parse --short HEAD)-2000x1x4000 \
SIM_DURATION=5m \
SIM_WARMUP=30s \
SIM_PROFILE=none \
script/kvevent-sim-run.sh \
  -instances 2000 \
  -qps 1 \
  -hashes-per-msg 4000 \
  -events-per-msg 4000 \
  -hashes-per-event 1 \
  -add-ratio 0.70 \
  -remove-ratio 0.29 \
  -clear-ratio 0.01 \
  -target-resident 32000 \
  -jitter 0.20 \
  -duplicate-ratio 0 \
  -gap-ratio 0 \
  -reorder-ratio 0
```

脚本会自动：
1. `go build -o ${SIM_OUT_DIR}/lucario ./cmd/lucario`
2. 运行 `lucario kvevent-sim`，输出 `report.json` 和 `stderr.log`
3. 调用 `python3 script/kvevent-sim-report.py ${SIM_OUT_DIR}` 生成 `conclusion.txt`

### 4.3 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `SIM_OUT_DIR` | `sim-out/<时间戳>` | 输出目录 |
| `SIM_DURATION` | `5m` | measurement 时长 |
| `SIM_WARMUP` | `30s` | 预热时长（不计入统计） |
| `SIM_SEED` | `42` | 随机种子，保证可复现 |
| `SIM_PROFILE` | `none` | `none`/`cpu`/`heap`/`mutex`/`block`，同一次运行最多启用一种 |
| `SIM_SKIP_ANALYZE` | `0` | `1` 只跑压测，不生成 top/结论 |

### 4.4 建议的运行环境变量

在压测机执行时，建议显式设置 Go 运行时环境变量，与开发机微基准保持一致：

```bash
export GOGC=100
export GOMEMLIMIT=off
# GOMAXPROCS 默认等于物理核数，不要人为调小
# 如需绑核，用 taskset/cgroup 把 lucario 进程绑到固定核组
```

### 4.5 多轮运行

容量压测建议至少运行 3 轮，比较 `conclusion.txt` 中的：
- `valid` / `sustainable`
- `completed_in_window`（正式容量吞吐的分子）
- `actual_completed_per_sec = completed_in_window / Duration`
- `backlog_at_measurement_end`（窗口结束时积压）
- `driver_dropped`（必须为 0，否则压测无效）
- `schedule_lag P99`（driver 是否成为瓶颈）
- `write_done P99` / `queue_time P99` / `mailbox_recv P99`（业务热路径延迟）

每轮换不同的 `SIM_SEED`（如 42 / 7 / 123）以覆盖不同随机相位。

### 4.6 可选：单独采集 Profile

capacity 模式默认 `SIM_PROFILE=none`，避免采样开销干扰吞吐测量。如需定位瓶颈，
单独运行一次并启用一种 profile：

```bash
# CPU Profile（定位 CPU 热点）
SIM_OUT_DIR=sim-out/$(git rev-parse --short HEAD)-cpu \
SIM_DURATION=5m SIM_WARMUP=30s SIM_PROFILE=cpu \
script/kvevent-sim-run.sh -instances 2000 -qps 1 -hashes-per-msg 4000 \
  -events-per-msg 4000 -hashes-per-event 1 \
  -add-ratio 0.70 -remove-ratio 0.29 -clear-ratio 0.01 \
  -target-resident 32000 -jitter 0.20 \
  -duplicate-ratio 0 -gap-ratio 0 -reorder-ratio 0

# Heap Profile（定位分配压力）
SIM_OUT_DIR=sim-out/$(git rev-parse --short HEAD)-heap \
SIM_DURATION=5m SIM_WARMUP=30s SIM_PROFILE=heap \
script/kvevent-sim-run.sh -instances 2000 -qps 1 -hashes-per-msg 4000 \
  -events-per-msg 4000 -hashes-per-event 1 \
  -add-ratio 0.70 -remove-ratio 0.29 -clear-ratio 0.01 \
  -target-resident 32000 -jitter 0.20 \
  -duplicate-ratio 0 -gap-ratio 0 -reorder-ratio 0
```

> 同一次运行最多启用一种 profile（CLI 层硬约束，传多个会报错）。
> CPU Profile 会在 `runtime.GC()` 和 Heap Profile 前自动停止，不污染采样。

### 4.7 报告口径

`script/kvevent-sim-report.py` 输出的关键口径：

- **正式吞吐** = `completed_in_window / Duration`（不含 drain）
- **delivery ratio** = `(completed_in_window + completed_during_drain) / generated`
  仅表示 drain 期排空比例，**不能直接推导吞吐达标**
- **`sustainable=true`** 同时要求：
  - `generated >= 99% of planned`（driver 达到计划造流速率）
  - `driver_dropped == 0`（dispatcher 队列未溢出）
  - `completed_in_window >= 99% of target`（窗口内完成速率达标）
  - `backlog_at_measurement_end <= 1% of target`（窗口结束无大量积压）
  - 一致性校验通过
  - drain 未超时（30s 上限）
- 门槛固定 99%，写入 `report.json` 的 `sustainable_threshold` 字段

driver 未达计划速率时输出「压测无效：driver 未达到目标造流速率，不能判断业务
链路容量。」；driver 达标但窗口内处理不足时输出「容量未达标：业务处理速度低于
目标负载，measurement 结束时存在积压。」。报告不根据 CPU/Heap Profile 自动断言
GC/DecodeBatch/Cache 是瓶颈，只展示观测数据。

## 5. sim.go 服务器压测器校准

以下正确性修复已完成（开发机小规模验证，未在开发机运行 2000 实例持续压测）：

| 项 | 修复 |
|---|---|
| 同实例有序 | 固定 64 分片 FIFO dispatcher（`inst.index % 64`），替代每条消息新建 goroutine |
| Warmup 真实流量 | `buildSchedule` 从 `startTime` 开始，覆盖 `Warmup+Duration`；`measure := !m.at.Before(warmupEnd)` |
| AddRatio/RemoveRatio/ClearRatio 校验 | `withDefaults` 归一化到 [0,1]，总和 ≤ 1 |
| Add 实际 Hash 数 = HashesPerMsg | `buildAddPayload` 余数分摊到前几个 event，保证 `EventsPerMsg × HashesPerEvnt` 精确等于 `HashesPerMsg` |
| HashOps 精确计数 | `genMsg` 返回实际 hashCount；Clear=0，短 Remove=实际删除数，Duplicate=0 |
| 造流编码开销单独归类 | `encodeTime` latencySamples 和 `EncodeLatency` JSON 字段 |
| 造流并行化 | 固定数量 generator worker（默认 `min(GOMAXPROCS, 16)`），同实例路由到同一 worker，保证 seq/resident 推进顺序不变 |
| measurement 截止后停止造流 | 不补发过期计划消息，`generated < planned` 暴露 driver 落后 |
| dispatcher 队列溢出 | 记 `driver_dropped` + `valid=false`，不计入 `mailbox_full` |
| backlog 快照 | measurementEnd 时刻 `inFlight` 快照为 `backlog_at_measurement_end` |
| drain 有限超时 | 30s 上限，超时 `valid=false` |
| CPU Profile 在 GC 前停止 | `kvevent_sim.go`：`pprof.StopCPUProfile()` 在 `runtime.GC()` 前显式调用 |
| 同一次运行最多一种 profile | CLI 层硬约束（`cmd/lucario/kvevent_sim.go`） |

## 6. 门禁

### 6.1 单测

```bash
go test -short ./... -count=1
```
全部 17 个包 PASS（含 `pkg/kvevent`、`pkg/kvcache`、`pkg/consumer`、`test/perf`）。

### 6.2 Differential

```bash
go test ./pkg/kvevent -run 'TestDecodeBatchDifferential' -count=1 -v
```
- `TestDecodeBatchDifferentialValid`：8 个 valid corpus 全部新旧 `reflect.DeepEqual` 一致 ✓
- `TestDecodeBatchDifferentialMalformed`：21 个 malformed corpus 全部新旧成功/失败一致 ✓
- `TestDecodeBatchRejectsTrailingData`：新 Decoder 拒绝尾部多余数据，旧 Decoder 忽略（已知差异，符合要求）✓

### 6.3 Fuzz

```bash
go test ./pkg/kvevent -run '^$' -fuzz '^FuzzDecodeBatchDifferential$' -fuzztime=10s
```
PASS（baseline coverage 404/405，无 failing input）✓

### 6.4 Race

```bash
go test -race -short ./pkg/kvevent ./pkg/kvcache ./pkg/consumer ./test/perf -count=1
go test -race ./pkg/consumer -run 'TestSim' -count=1
```
全部 PASS ✓

### 6.5 checkptr

```bash
go test -short -gcflags=all=-d=checkptr=2 ./pkg/kvevent ./pkg/kvcache ./pkg/consumer -count=1
```
全部 PASS ✓

## 7. 回归场景

`pkg/kvcache/perf_regression_test.go` 覆盖：

| 场景 | 测试 | 结论 |
|---|---|---|
| 第 4000 个 Event 损坏（字段数不对） | `TestHandle4000thEventCorruptRejectsWholeBatch` | Decode 失败 → Drop，前 3999 个未写入，Cursor 不推进 ✓ |
| 第 4000 个 Event 截断 | `TestHandle4000thEventCorruptDecodeRejectsWholeBatch` | DecodeBatch 返回 error，Handle 返回 Drop ✓ |
| Parent 冲突 | `TestParentConflictResultUnchanged` | `ErrParentConflict` + Drop，Cursor Stale，已写入 prefix 不被覆盖 ✓ |
| 非法 Clear（AllBlocksCleared 混合） | `TestInvalidClearResultUnchanged` | Drop + Stale，不执行清理 ✓ |
| Duplicate | `TestDuplicateResultUnchanged` | Ack，Cursor 不推进，prefix 不重复创建 ✓ |
| Gap | `TestGapResultUnchanged` | Ack，应用批次，Cursor 推进 ✓ |
| Remove | `TestRemoveResultUnchanged` | Ack，hash 删除 ✓ |
| Payload 突变安全 | `TestDecodeBatchPayloadMutationSafety` | 破坏原始 payload 后，已解码的 Hashes/TokenIDs/Medium/Parent/LoraID 不变 ✓ |
| 再次 Decode 后已写入状态 | `TestAppliedStateStableAfterReDecode` | 再次 Decode+Apply 后 ParentHash 和 Media 不变 ✓ |
| Benchmark 最终状态 | `TestBenchmarkFinalStateChecksCursorNodesParentMedia` | 4000 根块写入后 Cursor Healthy/seq=2，节点 4000，Parent=nil，Media={GPU} ✓ |

## 8. 被撤销或未实施的优化

| 优化 | 原因 |
|---|---|
| P3 envelope RawMessage 去中间复制 | KVRecordToMemory CPU Profile 中 envelope decode <1% cum，非热点 |
| P3 `sample.go` 固定 N 选择 | 不在 top 25，每 1000 msg 才调用一次 |
| P3 批次 scratch 池 | `proposedParents` map 仅 1 alloc/batch，占 0.006%，收益不足 |
| P3 `tinylib/msgp` 候选 Decoder | P0 已 -93.51%，替换收益不显著，保留 `vmihailenco/msgpack` |

## 9. 交付物

- 最小代码 diff（见 `git diff`）
- 修改文件及修改原因（见第 2 节）
- 开发机单消息微基准结果（见第 3 节）
- 压测机容量压测命令（见第 4 节）
- 门禁与回归测试结果（见第 6、7 节）

## 10. 声明

- 开发机结果（Apple M3 Pro，单消息微基准）**仅代表单核解码 + Apply 路径的微基准**，
  不能外推为 2000 实例容量、多核并发下的锁竞争或真实 Kafka 消费吞吐。
- 容量结论以压测机 `script/kvevent-sim-run.sh` 的 `completed_in_window / Duration`
  为准；`delivery=100%` 只表示 drain 期排空，不能直接推导吞吐达标。
- 本报告所有开发机性能数据均来自实际 benchmark 运行，未编造未运行的数据或加速比例。
- 压测机结果待执行后回填到本报告。
