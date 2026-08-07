# KV Write Pipeline 性能测试报告 — 4000 Events 基准

> **测试日期**: 2026-08-07  
> **测试者**: gengshiqi  
> **测试环境**: macOS darwin arm64 / Apple M3 Pro / 12 逻辑核心  
> **Go 版本**: 详见 `go.mod`  
> **测试文件**: `test/perf/kv_write_pipeline_test.go`

---

## 1. 背景与目标

本轮测试在已有微基准（`BenchmarkKVWritePipeline`，覆盖 1～1000 events/message）的基础上，
补充了**生产级高密度场景**的基准测试，验证写入链路（Layer B→C→D：Decode → Cursor → Apply）
在单条 Kafka 消息承载 **4000 events** 时的端到端处理能力，
并通过细分场景（RootBlocks / LinearChain / FanOutChain / Mixed）量化不同 parent 链深度的影响。

主要测量目标：

1. 单条含 4000 events 消息的 `Handle()` 调用耗时（**性能上限**）。
2. 5 条 × 4000 events 的混合流水线全链路吞吐（**持续吞吐**）。
3. 与存量微基准的线性度对比（验证 O(N) 预期）。

---

## 2. 测试用例说明

### 2.1 BenchmarkHandleMessage4000

**目的**: 测量单次 `service.Handle()` 调用对 4000 events 的处理延迟，
每次 `b.Loop()` 仅含一次 Handle 调用，夹具重建在计时器外完成。

| 子测试 | 事件构成 | Parent 链特征 |
|---|---|---|
| `RootBlocks` | 4000 × BlockStored，每块独立 | 无 parent（所有块为根节点） |
| `LinearChain` | 4000 × BlockStored，首尾相连 | 深度 4000 的线性链 |
| `FanOutChain` | 100 根 + 3900 子块（各自扇出）| 两层树：100 根，每根 39 子节点 |
| `Mixed` | 3600 × BlockStored + 400 × BlockRemoved | 混合写删，根节点为前序消息已写入的 hash |

### 2.2 BenchmarkKVWritePipeline4000Mixed

**目的**: 测量全链路持续处理能力，5 条消息共 20000 events，每次迭代完整重建夹具。

消息序列布局：

```
seq=1  AllBlocksCleared（独立消息，建立 Healthy Cursor）
seq=2  4000 × BlockStored 根节点（hash 1..4000，parent=nil）
seq=3  3600 × BlockStored（hash 4001..7600）+ 400 × BlockRemoved（hash 1..400）
seq=4  3600 × BlockStored（hash 7601..11200）+ 400 × BlockRemoved（hash 401..800）
seq=5  3600 × BlockStored（hash 11201..14800）+ 400 × BlockRemoved（hash 801..1200）
seq=6  4000 × BlockStored（hash 14801..18800，引用前序 parent）
```

最终存活节点：18800 写入 − 1200 删除 = **17600 个 hash**。

---

## 3. 测试结果

### 3.1 BenchmarkHandleMessage4000 — 单消息延迟

运行命令：

```bash
go test ./test/perf/... -run "^$" \
  -bench "BenchmarkHandleMessage4000" \
  -benchtime=3s -count=1 -timeout 120s
```

| 子测试 | 迭代次数 | ns/op | messages/s | B/op | allocs/op |
|---|---:|---:|---:|---:|---:|
| `RootBlocks` | 432 | **8,319,681** | 120.2 | 7,172,495 | 164,125 |
| `LinearChain` | 402 | **9,029,408** | 110.7 | 7,803,272 | 184,122 |
| `FanOutChain` | 397 | **8,906,401** | 112.3 | 7,794,600 | 183,627 |
| `Mixed` | 459 | **7,869,846** | 127.1 | 6,955,307 | 158,526 |

> **结论**：处理 4000 events 的单条消息耗时约 **7.9～9.0 ms**，
> 对应单核吞吐上限约 **110～127 messages/s**。

#### Parent 链开销分析

| 对比 | 相对 RootBlocks 的额外开销 | 原因 |
|---|---|---|
| FanOutChain vs RootBlocks | +7.1% | 两级 parent 引用校验，cache 随机访问增加 |
| LinearChain vs RootBlocks | +8.5% | 深度 4000 链的 parent 逐层查找 |
| Mixed vs RootBlocks | −5.4% | BlockRemoved 路径比 BlockStored Apply 更轻量 |

### 3.2 BenchmarkKVWritePipeline4000Mixed — 全链路吞吐

运行命令：

```bash
go test ./test/perf/... -run "^$" \
  -bench "BenchmarkKVWritePipeline4000Mixed$" \
  -benchtime=3s -count=1 -timeout 60s
```

| 指标 | 值 |
|---|---|
| 迭代次数 | 85 |
| ns/iter | **43,452,769** (~43.5 ms) |
| events/iter | 20,000 |
| iters/s | **23.01** |
| B/op | 44,588,593 (~42.5 MiB) |
| allocs/op | 950,422 |

> **结论**：处理 5 条 × 4000 events（含 AllBlocksCleared 初始化）全链路约需 **43.5 ms/iter**，
> 折合约 **8.7 ms/message**，与 BenchmarkHandleMessage4000 的单消息数据高度吻合。

---

## 4. Handle() 内部执行路径拆解

`service.Handle(msg, isLeader=true)` 是测量入口，在正常 `DecisionApply` 路径下
（即 Cursor 处于 Healthy 状态、序号连续）依次经过以下 5 个阶段。

### 4.1 阶段概览

```
Handle(msg)
  └─ Phase 1: Layer B — msgpack 解码        (decodeHandleContext)
  └─ Phase 2: 前置校验 + 锁获取             (Handle 主体)
  └─ Phase 3: Layer C — Cursor 状态机评估   (cursors.Evaluate)
  └─ Phase 4: Layer D — 内存 Apply          (applyBatchDirectLocked)
  └─ Phase 5: Cursor Commit                 (cursors.CommitApply)
```

### 4.2 各阶段详细说明

#### Phase 1 — Layer B：msgpack 解码（`kvevent.DecodeBatch`）

处理从 Kafka 拿到的原始字节，是**耗时与分配最大的阶段**。

```
kvevent.DecodeBatch(msg.Payload)
  1. msgpack.Unmarshal(payload) → []RawMessage（3 元素外层数组）
  2. unmarshal raw[0] → float64 Ts
  3. unmarshal raw[1] → []RawMessage（4000 个事件原始段）
  4. unmarshal raw[2] → int AttnDpRank
  5. for i := 0; i < 4000; i++:
       decodeEvent(rawEvents[i])
         ├─ unmarshal tagged array → fields []RawMessage
         ├─ unmarshal fields[0] → tag string
         └─ switch tag:
              BlockStored (7 fields):
                hashes    []int64  ← fields[1]
                parent    *int64   ← fields[2]（nullable，需特判 0xc0）
                token_ids []int    ← fields[3]
                block_size int     ← fields[4]
                lora_id   *int64   ← fields[5]（nullable）
                medium    string   ← fields[6]
              BlockRemoved (3 fields):
                hashes  []int64 ← fields[1]
                medium  string  ← fields[2]
```

4000 个事件每个都经过独立的多次 `msgpack.Unmarshal` 调用，
是 `allocs/op ≈ 164,000` 的**主要来源**。

#### Phase 2 — 前置校验 + 锁获取（`Handle` 主体）

```
cache.getOrCreateModel(modelKey)     // sync.Map.LoadOrStore，O(1)
model.lifecycleMu.RLock()            // 读锁，防止 Restore 并发
model.getOrCreateWorker(workerKey)   // sync.Map.LoadOrStore，O(1)
state.mu.Lock()                      // WorkerState 独占写锁

classifyClearBarrier(batch.Events)   // 线性扫描 4000 个事件，O(N) 但纯比较
```

固定开销不随 event 数量显著增长，约占总耗时 **5%**。

#### Phase 3 — Layer C：Cursor 状态机评估（`cursors.Evaluate`）

```
t.mu.Lock()
current = t.entries[key]              // map 查找，O(1)
// Healthy + sequence == lastSequence+1 → DecisionApply
t.mu.Unlock()
```

纯 O(1) map 操作，开销极小（< 1%），**不随 events 数量变化**。

#### Phase 4 — Layer D：内存 Apply（`applyBatchDirectLocked`）

**第二大耗时阶段**，逐事件写入内存 map：

```
for each event in batch.Events (4000 次循环):

  BlockStored:
    parent := event.Parent                     // 事件级 parent（首个 hash 使用）
    for each hash in event.Hashes:
      if existing := state.prefixes[hash]; existing != nil:
        // parent 冲突校验：同一 hash 在同一 Worker 内只允许一个 parent
        if existing.ParentHash != parent → ErrParentConflict
      else:
        state.prefixes[hash] = &WorkerPrefix{  // 新建节点，堆分配
          ParentHash: parent,
          UpdatedAt:  now(),
          Media:      map[string]struct{}{event.Medium: {}},
        }
      parent = &hash                           // 链式推进：下一个 hash 的 parent
                                               // 指向当前 hash（applyStoreLocked 语义）

  BlockRemoved:
    for each hash in event.Hashes:
      delete(state.prefixes, hash)             // O(1) map delete，无额外分配
```

**Parent 链对 Phase 4 的影响**：

- `RootBlocks`：每个 hash 都是新 key，直接写入，最快
- `LinearChain`：深度 4000，每步需要读取上一个 hash 的指针地址，
  触发更多 map read + 指针解引用
- `FanOutChain`：100 根已在缓存，3900 子节点查父节点时有 map read

#### Phase 5 — Cursor Commit（`cursors.CommitApply`）

```
t.mu.Lock()
// 二次状态校验（确保 Apply 期间未变 Stale）
current.state = StateHealthy
current.lastSequence = sequence
t.entries[key] = current
t.mu.Unlock()
```

O(1)，开销极小（< 1%）。

### 4.3 各阶段耗时占比（估算）

> 以 `RootBlocks`（8.3 ms/op）为基准估算，不同子测试下 Phase 4 占比会略有差异。

| 阶段 | 核心操作 | 估算占比 |
|---|---|---:|
| Phase 1 — Layer B 解码 | 4000 × 多次 msgpack.Unmarshal | **~55%** |
| Phase 4 — Layer D Apply | 4000 × map write + parent 处理 | **~35%** |
| Phase 2 — 前置校验/锁 | sync.Map + RWMutex + O(N) 扫描 | ~5% |
| Phase 3 — Cursor Evaluate | Tracker.Evaluate（O(1)） | < 1% |
| Phase 5 — Cursor Commit | Tracker.CommitApply（O(1)） | < 1% |

### 4.4 优化方向

基于以上分析，进一步降低延迟的最高价值方向：

| 方向 | 目标阶段 | 预期效果 |
|---|---|---|
| 零拷贝/池化的 msgpack 解码，减少 `[]int64` 切片堆分配 | Phase 1 | 降低 allocs/op 30~50% |
| 批量预分配 `state.prefixes` map 容量（`make(map, N)`） | Phase 4 | 减少 rehash 开销 |
| 合并 `now()` 调用（一次 batch 只取一次时间戳） | Phase 4 | 减少系统调用次数 |
| 复用 `[]RawMessage` slice（sync.Pool） | Phase 1 | 减少 GC 压力 |

---

## 5. 与存量基准线性度对比

存量基准采集（`BenchmarkKVWritePipeline`，`benchtime=1s`）：

| 场景 | events/op | ns/op | ns/event（估算） | messages/s |
|---|---:|---:|---:|---:|
| Events_1 / Hashes_1 | 1 | 5,039 | 5,039 | 198,467 |
| Events_1 / Hashes_8 | 1 | 6,597 | 6,597 | 151,590 |
| Events_1 / Hashes_64 | 1 | 20,778 | 20,778 | 48,128 |
| Events_1 / Hashes_256 | 1 | 64,733 | 64,733 | 15,448 |
| Events_10 / Hashes_8 | 10 | 48,364 | 4,836 | 20,676 |
| Events_100 / Hashes_1 | 100 | 237,704 | 2,377 | 4,207 |
| Events_1000 / Hashes_1 | 1000 | 2,381,260 | 2,381 | 420 |
| Duplicate（忽略重复）| — | 13,006 | — | 76,886 |

将 **Events_1000 / Hashes_1** 线性外推至 4000 events：

```
2,381,260 ns × 4 ≈ 9,525,040 ns（理论线性值）
```

实测 `RootBlocks`（最接近单-hash 场景）：8,319,681 ns，**低于线性外推 ~12.7%**，
说明大批量下**固定开销被摊薄**，整体扩展性良好。

---

## 6. 内存分配分析

### 6.1 单消息（4000 events）

| 子测试 | B/op | allocs/op | 每 event 约均 B | 每 event allocs |
|---|---:|---:|---:|---:|
| RootBlocks | 7,172,495 | 164,125 | ~1,793 | ~41 |
| LinearChain | 7,803,272 | 184,122 | ~1,951 | ~46 |
| FanOutChain | 7,794,600 | 183,627 | ~1,949 | ~46 |
| Mixed | 6,955,307 | 158,526 | ~1,860 | ~40 |

- Parent 链（LinearChain / FanOutChain）比 RootBlocks 多 ~12% 分配，
  原因是 parent 解析路径中的额外 map 查找和指针封装。
- Mixed 分配最低，因 BlockRemoved 路径无需构造新 hash node。

### 6.2 全链路（20000 events，5 消息）

- 总分配约 **42.5 MiB / iter**，每条 4000 events 消息均摊 ~8.5 MiB。
- allocs/op ≈ 950,422，均摊每条消息 ~190,084 次，
  与单消息测试（~164,000～184,000）量级一致，无明显累积泄漏迹象。

---

## 7. 性能上限推算

> 以下推算基于本机（Apple M3 Pro）单核结果，**不代表线上 Linux x86_64 服务器性能**。

### 7.1 单核上限

| 场景 | messages/s（单核） | events/s（单核） |
|---|---:|---:|
| 小消息（1 event/1 hash） | ~198,000 | ~198,000 |
| 小消息（1 event/8 hashes） | ~151,000 | ~1,208,000 hashes/s |
| 大消息（4000 events，RootBlocks） | **120** | **480,000 events/s** |
| 大消息（4000 events，LinearChain） | **111** | **444,000 events/s** |
| 大消息（4000 events，Mixed） | **127** | **508,000 events/s** |

### 7.2 吞吐瓶颈分析

4000 events 场景中，ns/event ≈ 2,000 ns（对比 Events_1000 的 ~2,381 ns），说明：

- **事件级处理本身接近线性**，无明显 O(N²) 行为；
- **固定开销**（Cursor 状态机、msgpack 解码框架、锁获取）约占总耗时 15～20%；
- 进一步优化空间集中在：减少 BlockStored Apply 的 per-hash allocs 和 parent map 查询。

---

## 8. 运行指引

### 复现全部 4000 events 基准

```bash
go test ./test/perf/... \
  -run "^$" \
  -bench "BenchmarkKVWritePipeline4000Mixed|BenchmarkHandleMessage4000" \
  -benchtime=3s \
  -count=3 \
  -timeout 300s \
  2>/dev/null | grep -v "WARN\|schedule"
```

### 使用 benchstat 比较多次采样

```bash
# 采集基线
go test ./test/perf/... -run "^$" \
  -bench "BenchmarkHandleMessage4000" \
  -benchtime=3s -count=5 2>/dev/null | grep -v "WARN\|schedule" > old.txt

# 修改代码后采集
go test ./test/perf/... -run "^$" \
  -bench "BenchmarkHandleMessage4000" \
  -benchtime=3s -count=5 2>/dev/null | grep -v "WARN\|schedule" > new.txt

benchstat old.txt new.txt
```

### 分析 CPU / 内存热点

```bash
go test ./test/perf/... \
  -run "^$" \
  -bench "BenchmarkHandleMessage4000/RootBlocks" \
  -benchtime=10s \
  -cpuprofile=/tmp/lucario-pipeline-cpu.pprof \
  -memprofile=/tmp/lucario-pipeline-mem.pprof

go tool pprof -http :6060 /tmp/lucario-pipeline-cpu.pprof
```

---

## 9. 回归判定标准

在生产分支合入前，若该类基准被执行，应满足：

| 指标 | 上限退化阈值 | 说明 |
|---|---|---|
| `ns/op`（中位数） | +10% | 超出需解释或优化 |
| `B/op` | +10% | 内存分配增加视为回归 |
| `allocs/op` | +10% | 分配次数增加视为回归 |
| `messages/s` | −10% | 吞吐下降视为回归 |

所有基准必须在 `go test -race` 下同样通过，无数据竞争。

---

## 10. 测试代码变更说明

本次新增内容位于 `test/perf/kv_write_pipeline_test.go`：

| 新增符号 | 类型 | 说明 |
|---|---|---|
| `BenchmarkKVWritePipeline4000Mixed` | 基准函数 | 全链路 5 消息 × 4000 events |
| `BenchmarkHandleMessage4000` | 基准函数入口 | 4 个子测试的路由函数 |
| `benchmarkHandle4000RootBlocks` | 辅助函数 | RootBlocks 子测试实现 |
| `benchmarkHandle4000LinearChain` | 辅助函数 | LinearChain 子测试实现 |
| `benchmarkHandle4000FanOutChain` | 辅助函数 | FanOutChain 子测试实现 |
| `benchmarkHandle4000Mixed` | 辅助函数 | Mixed 子测试实现 |
| `pipeline4000Payloads` | 结构体 | 预构建 5 条消息 payload |
| `buildPipeline4000Payloads` | 辅助函数 | 构建上述结构体 |
| `assertPipeline4000State` | 辅助函数 | 验证最终 cache 状态 |
| `build4000RootPayload` | 辅助函数 | 构建 4000 根块 msgpack payload |
| `build4000LinearChainPayload` | 辅助函数 | 构建线性链 msgpack payload |
| `build4000FanOutPayload` | 辅助函数 | 构建扇出链 msgpack payload |
| `build4000MixedPayload` | 辅助函数 | 构建混合写删 msgpack payload |
| `assertHandle4000Cursor` | 辅助函数 | 验证 cursor 状态健康 |

原有 `BenchmarkKVWritePipeline` 保持不变，向后兼容。
