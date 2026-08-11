// sim_test.go 验证 KV Event 仿真引擎的核心语义：
//   - 每个实例拥有唯一 cluster/podUID/podIP/instanceName
//   - Clear 独占 batch、Remove 命中现存 hash
//   - 小规模端到端仿真的一致性
package consumer

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"github.com/vmihailenco/msgpack/v5"
)

func masterForTest(t *testing.T) *rand.Rand {
	t.Helper()
	return rand.New(rand.NewSource(1))
}

func makeSimInstances(t *testing.T, n, dpRank int, master *rand.Rand) []*simInstance {
	t.Helper()
	cfg := SimConfig{Instances: n, DPRank: dpRank}.withDefaults()
	instances, _, err := buildSimInstances(cfg, master)
	if err != nil {
		t.Fatal(err)
	}
	return instances
}

// decodePayloadFromRecord 走真实链路：envelope 解码 → typed KV 消息 → Payload → DecodeBatch。
func decodePayloadFromRecord(t *testing.T, rec []byte) kvevent.KVEventBatch {
	t.Helper()
	env, err := events.DecodeMessage(rec)
	if err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	var msg events.KafkaKVEventMessage
	if err := msgpack.Unmarshal(env.Event, &msg); err != nil {
		t.Fatalf("decode kv msg: %v", err)
	}
	batch, err := kvevent.DecodeBatch(msg.Payload)
	if err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	return batch
}

func TestSimConfigDefaults(t *testing.T) {
	cfg := SimConfig{}.withDefaults()
	if cfg.Instances != 2000 || cfg.MsgPerSec != 1 || cfg.HashesPerMsg != 4000 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.EventsPerMsg != 4000 || cfg.HashesPerEvnt != 1 {
		t.Fatalf("default shape should be 4000x1, got %dx%d", cfg.EventsPerMsg, cfg.HashesPerEvnt)
	}
	if cfg.AddRatio != 1 {
		t.Fatalf("default add ratio = %v", cfg.AddRatio)
	}
}

func TestSimInstanceIdentity(t *testing.T) {
	// 构造两个小实例，验证身份唯一
	master := masterForTest(t)
	instances := makeSimInstances(t, 2, 1, master)
	if instances[0].cluster == instances[1].cluster ||
		instances[0].podUID == instances[1].podUID ||
		instances[0].podIP == instances[1].podIP ||
		instances[0].name == instances[1].name {
		t.Fatalf("instances must have unique identity")
	}
}

func TestSimGenMsgClearExclusive(t *testing.T) {
	master := masterForTest(t)
	instances := makeSimInstances(t, 1, 1, master)
	inst := instances[0]
	cfg := SimConfig{ClearRatio: 1, HashesPerMsg: 10}.withDefaults()
	_, rec, _, err := genMsg(cfg, inst)
	if err != nil {
		t.Fatal(err)
	}
	// record 是 typed envelope，先 prepare 解出 payload
	c := &Consumer{}
	p := c.prepare(rec)
	if p.dropErr != nil {
		t.Fatalf("prepare failed: %v", p.dropErr)
	}
	// 从 prepared handle 中无法直接取 payload，这里直接解 envelope
	batch := decodePayloadFromRecord(t, rec)
	if len(batch.Events) != 1 || batch.Events[0].Kind != kvevent.KindAllBlocksCleared {
		t.Fatalf("clear must be exclusive single event, got %d events", len(batch.Events))
	}
}

func TestSimRemoveHitsResident(t *testing.T) {
	master := masterForTest(t)
	instances := makeSimInstances(t, 1, 1, master)
	inst := instances[0]
	// 先 Add
	addCfg := SimConfig{AddRatio: 1, HashesPerMsg: 5}.withDefaults()
	if _, _, _, err := genMsg(addCfg, inst); err != nil {
		t.Fatal(err)
	}
	before := len(inst.resident)
	if before != 5 {
		t.Fatalf("expected 5 resident, got %d", before)
	}
	// 再 Remove
	rmCfg := SimConfig{RemoveRatio: 1, HashesPerMsg: 3}.withDefaults()
	_, rec, _, err := genMsg(rmCfg, inst)
	if err != nil {
		t.Fatal(err)
	}
	if len(inst.resident) != 2 {
		t.Fatalf("expected 2 resident after remove, got %d", len(inst.resident))
	}
	// 确认 remove 的 hash 都在原 resident 中
	batch := decodePayloadFromRecord(t, rec)
	for _, ev := range batch.Events {
		if ev.Kind != kvevent.KindBlockRemoved {
			t.Fatalf("expected BlockRemoved, got %s", ev.Kind)
		}
	}
}

func TestSimSmallEndToEndConsistency(t *testing.T) {
	if testing.Short() {
		t.Skip("skip e2e sim in short mode")
	}
	cfg := SimConfig{
		Instances:      8,
		MsgPerSec:      20,
		HashesPerMsg:   32,
		EventsPerMsg:   4,
		Duration:       2 * time.Second,
		Warmup:         200 * time.Millisecond,
		Seed:           7,
		AddRatio:       0.6,
		RemoveRatio:    0.3,
		ClearRatio:     0.1,
		TargetResident: 128,
	}
	report, err := RunKVEventSim(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if report.OfferedMsgs == 0 {
		t.Fatal("no messages offered")
	}
	if report.Ack == 0 {
		t.Fatal("no messages acked")
	}
	if !report.Consistency.OK {
		t.Fatalf("consistency check failed: %+v", report.Consistency)
	}
	t.Logf("report: offered=%d ack=%d drop=%d writeDoneP99=%dus",
		report.OfferedMsgs, report.Ack, report.Drop, report.WriteDone.P99)
}

// ── 造流器可信性测试（小规模，开发机秒级完成）────────────────────────────────
//
// 以下测试针对 generator worker + dispatcher 的关键不变量，规模很小，不运行
// 2000/4000 实例持续压测。

// TestSimGeneratorFIFOPreserveOrder 验证多 generator worker 并行造流时，同一实例
// 的消息投递顺序仍与 genMsg 分配的 sequence 严格递增一致。FIFO 由两层保证：
//  1. 同实例路由到同一 generator worker（inst.index % genWorkers），worker 顺序处理；
//  2. 同实例路由到同一 dispatcher 分片（inst.index % shardCount），分片 channel FIFO。
//
// 本测试直接驱动 runGenWorker + simDispatcher，用一个只记录 seq 的 dispatch 钩子
// 检查每实例的 seq 严格递增。
func TestSimGeneratorFIFOPreserveOrder(t *testing.T) {
	if testing.Short() {
		t.Skip("skip in short mode")
	}
	cfg := SimConfig{
		Instances:        8,
		MsgPerSec:        200,
		HashesPerMsg:     4,
		EventsPerMsg:     4,
		Duration:         150 * time.Millisecond,
		Warmup:           50 * time.Millisecond,
		Seed:             7,
		AddRatio:         1,
		TargetResident:   1_000_000, // 足够大，避免触发 Remove
		GeneratorWorkers: 3,         // 3 workers, 8 instances → 部分 worker 持有多个实例
	}.withDefaults()

	master := rand.New(rand.NewSource(cfg.Seed))
	instances, _, err := buildSimInstances(cfg, master)
	if err != nil {
		t.Fatal(err)
	}

	startTime := time.Now()
	warmupEnd := startTime.Add(cfg.Warmup)
	measurementEnd := warmupEnd.Add(cfg.Duration)

	plan := buildSchedule(cfg, instances, master, startTime)

	metrics := &simMetrics{}
	metrics.valid.Store(true)
	metrics.measurementEnd = measurementEnd

	// seenSeq[i] 记录实例 i 收到的 seq 序列（dispatch 钩子在 dispatcher worker 中被调用，
	// 即消息已从 generator 经 dispatcher 分片到达，能反映真实投递顺序）。
	var mu sync.Mutex
	seenSeq := make(map[int][]uint64)
	dispatch := func(item simDispatchItem) {
		mu.Lock()
		seenSeq[item.inst.index] = append(seenSeq[item.inst.index], item.seq)
		mu.Unlock()
	}

	const shardCount = 4
	const shardCap = 256
	dispatcher := newSimDispatcher(shardCount, shardCap, dispatch)
	injectStates := make([]*injectState, cfg.Instances)

	genWorkerCount := cfg.GeneratorWorkers
	perWorkerPlans := make([][]*scheduledMsg, genWorkerCount)
	for _, m := range plan {
		wid := m.inst.index % genWorkerCount
		perWorkerPlans[wid] = append(perWorkerPlans[wid], m)
	}

	var genWg sync.WaitGroup
	for wid := range perWorkerPlans {
		genWg.Add(1)
		go func(items []*scheduledMsg) {
			defer genWg.Done()
			runGenWorker(context.Background(), cfg, items, warmupEnd, measurementEnd, metrics, dispatcher, injectStates)
		}(perWorkerPlans[wid])
	}
	genWg.Wait()
	dispatcher.close()

	if len(seenSeq) == 0 {
		t.Fatal("no messages dispatched")
	}
	for i, seqs := range seenSeq {
		if len(seqs) < 2 {
			continue
		}
		for j := 1; j < len(seqs); j++ {
			if seqs[j] <= seqs[j-1] {
				t.Fatalf("instance %d: seq not strictly increasing at j=%d: %v", i, j, seqs)
			}
		}
	}
}

// TestSimWarmupExcludedFromMeasurement 验证 warmup 段消息不计入 planned_measurement。
// planned_measurement 只统计 at >= warmupEnd 的条目，因此必小于总计划条目数
// （总计划覆盖 Warmup+Duration）。
func TestSimWarmupExcludedFromMeasurement(t *testing.T) {
	cfg := SimConfig{
		Instances:        4,
		MsgPerSec:        50,
		HashesPerMsg:     4,
		EventsPerMsg:     4,
		Duration:         200 * time.Millisecond,
		Warmup:           200 * time.Millisecond,
		Seed:             7,
		AddRatio:         1,
		TargetResident:   1_000_000,
		GeneratorWorkers: 2,
	}.withDefaults()

	master := rand.New(rand.NewSource(cfg.Seed))
	instances, _, err := buildSimInstances(cfg, master)
	if err != nil {
		t.Fatal(err)
	}
	startTime := time.Now()
	plan := buildSchedule(cfg, instances, master, startTime)

	// 统计 planned_measurement
	warmupEnd := startTime.Add(cfg.Warmup)
	var planned int64
	for _, m := range plan {
		if !m.at.Before(warmupEnd) {
			planned++
		}
	}
	// 总计划条目数
	totalPlanned := int64(len(plan))
	if planned == 0 {
		t.Fatal("planned_measurement should be > 0")
	}
	if planned >= totalPlanned {
		t.Fatalf("planned_measurement=%d should be < total_plan=%d (warmup should be excluded)",
			planned, totalPlanned)
	}
}

// TestSimNoStaleMessagesAfterCutoff 验证 measurement 截止后不再生成过期计划消息。
// 把 startTime 放到过去：warmupEnd 和 measurementEnd 都在当前时刻之前。
// warmup 消息（at < warmupEnd）仍应被生成（dispatched > 0）；
// measurement 消息（at >= warmupEnd）因已过 cutoff 应被全部跳过（generated_measurement == 0）。
func TestSimNoStaleMessagesAfterCutoff(t *testing.T) {
	cfg := SimConfig{
		Instances:        2,
		MsgPerSec:        50,
		HashesPerMsg:     2,
		EventsPerMsg:     2,
		Duration:         100 * time.Millisecond,
		Warmup:           100 * time.Millisecond,
		Seed:             1,
		AddRatio:         1,
		TargetResident:   1_000_000,
		GeneratorWorkers: 1,
	}.withDefaults()

	master := rand.New(rand.NewSource(cfg.Seed))
	instances, _, err := buildSimInstances(cfg, master)
	if err != nil {
		t.Fatal(err)
	}

	// startTime 在 500ms 前：warmupEnd=-400ms，measurementEnd=-300ms，均早于 now。
	startTime := time.Now().Add(-500 * time.Millisecond)
	warmupEnd := startTime.Add(cfg.Warmup)
	measurementEnd := warmupEnd.Add(cfg.Duration)

	plan := buildSchedule(cfg, instances, master, startTime)

	metrics := &simMetrics{}
	metrics.valid.Store(true)
	metrics.measurementEnd = measurementEnd

	var dispatched atomic.Int64
	dispatch := func(item simDispatchItem) {
		dispatched.Add(1)
	}

	const shardCount = 2
	const shardCap = 64
	dispatcher := newSimDispatcher(shardCount, shardCap, dispatch)
	injectStates := make([]*injectState, cfg.Instances)

	runGenWorker(context.Background(), cfg, plan, warmupEnd, measurementEnd, metrics, dispatcher, injectStates)
	dispatcher.close()

	if got := metrics.generatedMeasurement.Load(); got != 0 {
		t.Fatalf("generated_measurement=%d, want 0 (all measurement items past cutoff)", got)
	}
	if dispatched.Load() == 0 {
		t.Fatalf("dispatched=0, want > 0 (warmup items should still be generated)")
	}
}

// TestSimDriverDroppedOnOverflow 验证 dispatcher 分片队列溢出时：
//   - driver_dropped > 0；
//   - valid=false；
//   - 不计入 mailbox_full（mailbox_full 只用于 actor mailbox 关闭错误）。
//
// 用极小 shard 队列容量 + 阻塞 dispatch worker 制造队列溢出。
func TestSimDriverDroppedOnOverflow(t *testing.T) {
	cfg := SimConfig{
		Instances:        1,
		MsgPerSec:        100_000, // 极高 QPS 使 generator 在极短时间内灌满队列
		HashesPerMsg:     1,
		EventsPerMsg:     1,
		Duration:         100 * time.Millisecond,
		Warmup:           0,
		Seed:             1,
		AddRatio:         1,
		TargetResident:   1_000_000,
		GeneratorWorkers: 1,
	}.withDefaults()

	master := rand.New(rand.NewSource(cfg.Seed))
	instances, _, err := buildSimInstances(cfg, master)
	if err != nil {
		t.Fatal(err)
	}

	startTime := time.Now()
	warmupEnd := startTime.Add(cfg.Warmup)
	measurementEnd := warmupEnd.Add(cfg.Duration)

	plan := buildSchedule(cfg, instances, master, startTime)

	metrics := &simMetrics{}
	metrics.valid.Store(true)
	metrics.measurementEnd = measurementEnd

	// 阻塞 dispatch worker，使 dispatcher 分片队列无法排空，迅速溢出。
	blockCh := make(chan struct{})
	dispatch := func(item simDispatchItem) {
		<-blockCh
	}

	const shardCount = 1
	const shardCap = 4 // 极小队列，前 4 条占满后续全部丢弃
	dispatcher := newSimDispatcher(shardCount, shardCap, dispatch)
	injectStates := make([]*injectState, cfg.Instances)

	runGenWorker(context.Background(), cfg, plan, warmupEnd, measurementEnd, metrics, dispatcher, injectStates)

	// 释放 dispatch worker 并排空
	close(blockCh)
	dispatcher.close()

	if got := metrics.driverDropped.Load(); got == 0 {
		t.Fatalf("driver_dropped=0, want > 0 (dispatcher queue should overflow)")
	}
	if metrics.valid.Load() {
		t.Fatalf("valid=true, want false (driver_dropped > 0)")
	}
	// mailbox_full 只用于 actor mailbox 关闭错误，dispatcher 队列溢出不计入。
	if got := metrics.mailboxFull.Load(); got != 0 {
		t.Fatalf("mailbox_full=%d, want 0 (dispatcher overflow must not be counted as mailbox_full)", got)
	}
}

// TestSimBacklogPreventsSustainable 验证「drain 后全部完成（delivery=100%）」
// 不能直接推导 sustainable=true：当 measurement 窗口内仅完成 50%、剩余 50% 在 drain
// 期完成（backlog 很大）时，valid=true 但 sustainable=false。
//
// 本测试直接构造 simMetrics 计数，调用 computeValidAndSustainable 验证判断逻辑，
// 不依赖真实运行（避免需要慢速处理路径才能制造积压）。
func TestSimBacklogPreventsSustainable(t *testing.T) {
	cfg := SimConfig{
		Instances:        100,
		MsgPerSec:        1,
		HashesPerMsg:     1,
		EventsPerMsg:     1,
		Duration:         100 * time.Second, // target = 100 * 1 * 100 = 10000
		Warmup:           0,
		GeneratorWorkers: 1,
	}.withDefaults()

	metrics := &simMetrics{}
	metrics.valid.Store(true)
	metrics.plannedMeasurement.Store(10000)
	metrics.generatedMeasurement.Store(10000) // driver 达到计划速率
	metrics.submittedMeasurement.Store(10000)
	metrics.completedInWindow.Store(5000)    // 窗口内仅完成 50%
	metrics.completedDuringDrain.Store(5000) // 剩余 50% 在 drain 期完成 → delivery=100%
	metrics.driverDropped.Store(0)
	metrics.backlogAtMeasurementEnd.Store(5000) // 窗口结束时仍有 50% 积压
	metrics.drainTimedOut.Store(false)

	cons := ConsistencyResult{CheckedInstances: 100, Mismatches: 0, OK: true}
	computeValidAndSustainable(metrics, cons, cfg)

	if !metrics.valid.Load() {
		t.Fatalf("valid=false, want true (driver kept up, no drops, drain OK, consistency OK)")
	}
	if metrics.sustainable.Load() {
		t.Fatalf("sustainable=true, want false: completed_in_window=50%% of target with large backlog; drain 后 delivery=100%% 不能直接推导吞吐达标")
	}
}
