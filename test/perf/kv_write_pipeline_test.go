package perf_test

import (
	"fmt"
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	benchmarkModel    = "benchmark-model"
	benchmarkInstance = "benchmark-engine"
	benchmarkCluster  = "benchmark-cluster"
	benchmarkPodUID   = "benchmark-pod-uid"
)

type pipelineScenario struct {
	events         int
	hashesPerEvent int
}

type pipelineFixture struct {
	service *kvcache.Service
}

// ── 原有 BenchmarkKVWritePipeline ──────────────────────────────────────────────

func BenchmarkKVWritePipeline(b *testing.B) {
	scenarios := []pipelineScenario{
		{events: 1, hashesPerEvent: 1},
		{events: 1, hashesPerEvent: 8},
		{events: 1, hashesPerEvent: 64},
		{events: 1, hashesPerEvent: 256},
		{events: 10, hashesPerEvent: 8},
		{events: 100, hashesPerEvent: 1},
		{events: 1_000, hashesPerEvent: 1},
	}

	for _, scenario := range scenarios {
		name := fmt.Sprintf("Events_%d/HashesPerEvent_%d", scenario.events, scenario.hashesPerEvent)
		b.Run(name, func(b *testing.B) {
			benchmarkKVWriteScenario(b, scenario)
		})
	}

	b.Run("Duplicate", benchmarkKVWriteDuplicate)
}

func benchmarkKVWriteScenario(b *testing.B, scenario pipelineScenario) {
	b.StopTimer()
	payload := benchmarkStorePayload(b, scenario.events, scenario.hashesPerEvent)
	fixture := newPipelineFixture()
	sequence := initializePipeline(b, fixture.service, payload)
	message := events.KafkaKVEventMessage{
		ClusterName: benchmarkCluster, PodUID: benchmarkPodUID, InstanceName: benchmarkInstance, Payload: payload,
	}
	totalHashes := scenario.events * scenario.hashesPerEvent
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		sequence++
		message.Sequence = sequence
		result := fixture.service.Handle(message, true)
		if result.Disposition != events.Ack || result.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", result.Disposition, result.Err)
		}
	}

	b.StopTimer()
	elapsed := b.Elapsed()
	b.ReportMetric(float64(scenario.events), "events/op")
	b.ReportMetric(float64(totalHashes), "hashes/op")
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertPipelineState(b, fixture, scenario.hashesPerEvent, sequence)
}

func benchmarkKVWriteDuplicate(b *testing.B) {
	b.StopTimer()
	const hashesPerEvent = 64
	payload := benchmarkStorePayload(b, 1, hashesPerEvent)
	fixture := newPipelineFixture()
	sequence := initializePipeline(b, fixture.service, payload)
	message := events.KafkaKVEventMessage{
		ClusterName: benchmarkCluster, PodUID: benchmarkPodUID, InstanceName: benchmarkInstance,
		Sequence: sequence, Payload: payload,
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		result := fixture.service.Handle(message, true)
		if result.Disposition != events.Ack || result.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", result.Disposition, result.Err)
		}
	}

	b.StopTimer()
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertPipelineState(b, fixture, hashesPerEvent, sequence)
}

// ── BenchmarkKVWritePipeline4000Mixed（多消息全链路，每条消息 4000 events）────────

// pipeline4000Payloads 持有全链路场景的预编码 payload。
// 每条 Kafka 消息包含恰好 4000 个业务事件，分 5 条消息 + 1 条 AllBlocksCleared。
//
// 事件规划（共 20000 个业务事件）：
//
//	seq=1: AllBlocksCleared
//	seq=2: 4000 BlockStored 根块（hash 1..4000，parent=nil）
//	seq=3: 3600 BlockStored（hash 4001..7600）+ 400 BlockRemoved（hash 1..400）  = 4000 events
//	seq=4: 3600 BlockStored（hash 7601..11200）+ 400 BlockRemoved（hash 401..800） = 4000 events
//	seq=5: 3600 BlockStored（hash 11201..14800）+ 400 BlockRemoved（hash 801..1200）= 4000 events
//	seq=6: 4000 BlockStored（hash 14801..18800）                                   = 4000 events
//
// 最终留存 = 18800 写入 - 1200 删除 = 17600 hash
type pipeline4000Payloads struct {
	clearPayload []byte
	batch2       []byte // 4000 roots
	batch3       []byte // 3600 stored + 400 removed
	batch4       []byte // 3600 stored + 400 removed
	batch5       []byte // 3600 stored + 400 removed
	batch6       []byte // 4000 stored
	wantNodes    int    // 最终预期留存的 hash 数
}

// BenchmarkKVWritePipeline4000Mixed 测量「完整多消息写入链路」的吞吐。
// 每轮迭代处理 1 条 AllBlocksCleared + 5 条各含 4000 events 的消息（共 20000 events）。
// b.Loop() 内重建 fixture 保证每轮都经历完整的 Clear→Write→Remove 路径。
func BenchmarkKVWritePipeline4000Mixed(b *testing.B) {
	b.StopTimer()
	payloads := buildPipeline4000Payloads(b)
	// 预热
	fixture := newPipelineFixture()
	runPipeline4000(b, fixture.service, payloads, 0)
	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		b.StopTimer()
		fixture = newPipelineFixture()
		b.StartTimer()
		runPipeline4000(b, fixture.service, payloads, uint64(i)*6)
	}

	b.StopTimer()
	elapsed := b.Elapsed()
	b.ReportMetric(20000, "events/iter")
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "iters/s")
	}
	assertPipeline4000State(b, fixture, payloads)
}

func runPipeline4000(b *testing.B, svc *kvcache.Service, p *pipeline4000Payloads, seqBase uint64) {
	b.Helper()
	send := func(payload []byte, seq uint64) {
		msg := events.KafkaKVEventMessage{
			ClusterName:  benchmarkCluster,
			PodUID:       benchmarkPodUID,
			InstanceName: benchmarkInstance,
			Sequence:     seqBase + seq,
			Payload:      payload,
		}
		if r := svc.Handle(msg, true); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("Handle seq=%d disposition=%v err=%v", seqBase+seq, r.Disposition, r.Err)
		}
	}
	send(p.clearPayload, 1)
	send(p.batch2, 2)
	send(p.batch3, 3)
	send(p.batch4, 4)
	send(p.batch5, 5)
	send(p.batch6, 6)
}

func buildPipeline4000Payloads(b *testing.B) *pipeline4000Payloads {
	b.Helper()
	enc := func(wireEvents []interface{}) []byte {
		p, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
		if err != nil {
			b.Fatalf("encode payload: %v", err)
		}
		return p
	}
	stored := func(hash int64, parent interface{}) []interface{} {
		return []interface{}{"BlockStored", []int64{hash}, parent, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	removed := func(hash int64) []interface{} {
		return []interface{}{"BlockRemoved", []int64{hash}, "GPU"}
	}

	// seq=1: AllBlocksCleared
	clearPayload := enc([]interface{}{[]interface{}{"AllBlocksCleared"}})

	// seq=2: 4000 根块，hash 1..4000
	b2 := make([]interface{}, 4000)
	for i := range 4000 {
		b2[i] = stored(int64(i+1), nil)
	}

	// seq=3: 3600 stored（hash 4001..7600）+ 400 removed（hash 1..400）
	b3 := make([]interface{}, 4000)
	for i := range 3600 {
		b3[i] = stored(int64(4001+i), int64(i%4000+1)) // parent 指向 batch2 根块
	}
	for i := range 400 {
		b3[3600+i] = removed(int64(i + 1))
	}

	// seq=4: 3600 stored（hash 7601..11200）+ 400 removed（hash 401..800）
	b4 := make([]interface{}, 4000)
	for i := range 3600 {
		b4[i] = stored(int64(7601+i), int64((i+3600)%4000+1))
	}
	for i := range 400 {
		b4[3600+i] = removed(int64(401 + i))
	}

	// seq=5: 3600 stored（hash 11201..14800）+ 400 removed（hash 801..1200）
	b5 := make([]interface{}, 4000)
	for i := range 3600 {
		b5[i] = stored(int64(11201+i), int64((i+7200)%4000+1))
	}
	for i := range 400 {
		b5[3600+i] = removed(int64(801 + i))
	}

	// seq=6: 4000 stored（hash 14801..18800）
	b6 := make([]interface{}, 4000)
	for i := range 4000 {
		b6[i] = stored(int64(14801+i), int64(i%4000+1))
	}

	// 写入: 4000 + 3600 + 3600 + 3600 + 4000 = 18800
	// 删除: 400 + 400 + 400 = 1200（hash 1..1200 从 batch2 中删除）
	// 留存: 18800 - 1200 = 17600
	return &pipeline4000Payloads{
		clearPayload: clearPayload,
		batch2:       enc(b2),
		batch3:       enc(b3),
		batch4:       enc(b4),
		batch5:       enc(b5),
		batch6:       enc(b6),
		wantNodes:    17600,
	}
}

func assertPipeline4000State(b *testing.B, fixture pipelineFixture, p *pipeline4000Payloads) {
	b.Helper()
	key := cursor.Key{ModelName: benchmarkModel, PodIP: benchmarkInstance, RankID: 0}
	snap := fixture.service.Cursors().Snapshot(key)
	if snap.State != cursor.StateHealthy {
		b.Fatalf("cursor state=%v, want Healthy", snap.State)
	}
	nodes, workerHashes := fixture.service.Cache().Snapshot(benchmarkModel)
	if got := len(nodes); got != p.wantNodes {
		b.Fatalf("cache nodes=%d, want %d", got, p.wantNodes)
	}
	worker := kvcache.WorkerKey{PodIP: benchmarkInstance, RankID: 0}
	if got := len(workerHashes[worker]); got != p.wantNodes {
		b.Fatalf("worker reverse index=%d, want %d", got, p.wantNodes)
	}
}

// ── BenchmarkHandleMessage4000（单消息独立计时）────────────────────────────────
//
// ns/op = 处理一条含 4000 events 的 Kafka 消息的端到端耗时（性能上限参考值）。
// b.Loop() 内每次迭代只调用一次 Service.Handle()，不重建 fixture，
// 测量的是「缓存已有数据、消息幂等刷新」的稳态路径。

// BenchmarkHandleMessage4000 运行 5 个子测试，每个子测试对应一种 4000-event 消息类型。
func BenchmarkHandleMessage4000(b *testing.B) {
	b.Run("RootBlocks", benchmarkHandle4000RootBlocks)
	b.Run("NewRootBlocks", benchmarkHandle4000NewRootBlocks)
	b.Run("LinearChain", benchmarkHandle4000LinearChain)
	b.Run("FanOutChain", benchmarkHandle4000FanOutChain)
	b.Run("Mixed", benchmarkHandle4000Mixed)
}

// benchmarkHandle4000NewRootBlocks 测量「全新 Service 处理一条 4000 新增根块消息」
// 的真实成本：每次计时外创建空 Service，计时内只处理一条 4000 Event 新增消息，
// 覆盖真实新建 WorkerPrefix 和 Media map 的成本，避免热缓存掩盖首写开销。
//
// 每轮迭代使用独立的 Service 和独立 hash 空间，避免 cursor 重复和 parent 冲突。
func benchmarkHandle4000NewRootBlocks(b *testing.B) {
	// 计时外预编码 4000 新增根块 payload；每轮迭代只新建 Service 并 Handle 一次。
	// 为了避免跨轮 cursor 重复（Duplicate），每轮使用独立 hashBase，
	// 因此需要预编码 N 个不同 payload。
	b.StopTimer()
	const hashBaseStep = int64(4000)
	// 预编码若干 payload 轮换使用：足够覆盖 b.N，但避免无限内存。
	// 实际每轮只取一个，按 (i % poolSize) 复用。
	const poolSize = 64
	payloads := make([][]byte, poolSize)
	for i := range poolSize {
		payloads[i] = build4000RootPayload(b, int64(i+1)*hashBaseStep)
	}
	// 每轮独立的 Clear payload（AllBlocksCleared），用于建立 cursor 基线。
	clearPayload := buildAllClearedPayload(b)

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		b.StopTimer()
		fixture := newPipelineFixture()
		// 用 AllBlocksCleared 建立该 Service 的 cursor 基线，避免 Baseline 决策路径差异。
		clearMsg := events.KafkaKVEventMessage{
			ClusterName:  benchmarkCluster,
			PodUID:       benchmarkPodUID,
			InstanceName: benchmarkInstance,
			Sequence:     1,
			Payload:      clearPayload,
		}
		if r := fixture.service.Handle(clearMsg, true); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("clear disposition=%v err=%v", r.Disposition, r.Err)
		}
		payload := payloads[i%poolSize]
		msg := events.KafkaKVEventMessage{
			ClusterName:  benchmarkCluster,
			PodUID:       benchmarkPodUID,
			InstanceName: benchmarkInstance,
			Sequence:     2,
			Payload:      payload,
		}
		b.StartTimer()

		if r := fixture.service.Handle(msg, true); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", r.Disposition, r.Err)
		}

		b.StopTimer()
		// 校验本轮状态：cursor 推进到 2，节点数 4000。
		key := cursor.Key{ModelName: benchmarkModel, PodIP: benchmarkInstance, RankID: 0}
		snap := fixture.service.Cursors().Snapshot(key)
		if snap.State != cursor.StateHealthy || snap.LastSequence != 2 {
			b.Fatalf("cursor=%+v, want Healthy|seq=2", snap)
		}
		nodes, _ := fixture.service.Cache().Snapshot(benchmarkModel)
		if got := len(nodes); got != 4000 {
			b.Fatalf("cache nodes=%d, want 4000", got)
		}
	}

	b.StopTimer()
	b.ReportMetric(4000, "events/op")
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
}

// benchmarkHandle4000RootBlocks 测量 4000 个独立根块（parent=nil）的写入耗时。
// 每块互不依赖，代表最简单的写入路径。
func benchmarkHandle4000RootBlocks(b *testing.B) {
	b.StopTimer()
	// 构造 4000 个根块 payload（hash 1..4000，parent=nil）
	payload := build4000RootPayload(b, 1)
	fixture := newPipelineFixture()
	// 初始化：AllBlocksCleared + 首次写入（建立 cursor 基线和热 cache）
	sequence := initializePipeline(b, fixture.service, payload)
	msg := events.KafkaKVEventMessage{
		ClusterName:  benchmarkCluster,
		PodUID:       benchmarkPodUID,
		InstanceName: benchmarkInstance,
		Payload:      payload,
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		sequence++
		msg.Sequence = sequence
		if r := fixture.service.Handle(msg, true); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", r.Disposition, r.Err)
		}
	}

	b.StopTimer()
	b.ReportMetric(4000, "events/op")
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertHandle4000Cursor(b, fixture, sequence)
}

// benchmarkHandle4000LinearChain 测量 4000 个块构成线性 parent 链的写入耗时。
// hash_1(root) → hash_2 → hash_3 → ... → hash_4000，代表深度依赖场景。
func benchmarkHandle4000LinearChain(b *testing.B) {
	b.StopTimer()
	payload := build4000LinearChainPayload(b)
	fixture := newPipelineFixture()
	sequence := initializePipeline(b, fixture.service, payload)
	msg := events.KafkaKVEventMessage{
		ClusterName:  benchmarkCluster,
		PodUID:       benchmarkPodUID,
		InstanceName: benchmarkInstance,
		Payload:      payload,
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		sequence++
		msg.Sequence = sequence
		if r := fixture.service.Handle(msg, true); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", r.Disposition, r.Err)
		}
	}

	b.StopTimer()
	b.ReportMetric(4000, "events/op")
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertHandle4000Cursor(b, fixture, sequence)
}

// benchmarkHandle4000FanOutChain 测量 100 个根块 + 3900 个子块的扇出写入耗时。
// 多个子块共享同一个根块作为 parent，模拟 LLM 多请求复用相同 KV 前缀的场景。
func benchmarkHandle4000FanOutChain(b *testing.B) {
	b.StopTimer()
	payload := build4000FanOutPayload(b)
	fixture := newPipelineFixture()
	sequence := initializePipeline(b, fixture.service, payload)
	msg := events.KafkaKVEventMessage{
		ClusterName:  benchmarkCluster,
		PodUID:       benchmarkPodUID,
		InstanceName: benchmarkInstance,
		Payload:      payload,
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		sequence++
		msg.Sequence = sequence
		if r := fixture.service.Handle(msg, true); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", r.Disposition, r.Err)
		}
	}

	b.StopTimer()
	b.ReportMetric(4000, "events/op")
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertHandle4000Cursor(b, fixture, sequence)
}

// benchmarkHandle4000Mixed 测量 3600 BlockStored + 400 BlockRemoved 混合消息的耗时。
// 种子阶段先写入 4000 根块；Loop 消息中删除 hash 3601..4000（首轮真实删除，后续为 noop），
// 并刷新 hash 1..3600（幂等写入），代表驱逐 + 复用的混合场景。
func benchmarkHandle4000Mixed(b *testing.B) {
	b.StopTimer()

	// 种子：4000 根块（hash 1..4000）
	seedPayload := build4000RootPayload(b, 1)
	fixture := newPipelineFixture()
	sequence := initializePipeline(b, fixture.service, seedPayload)

	// 循环消息：3600 BlockStored（hash 1..3600，刷新已有块）+ 400 BlockRemoved（hash 3601..4000）
	loopPayload := build4000MixedPayload(b)
	msg := events.KafkaKVEventMessage{
		ClusterName:  benchmarkCluster,
		PodUID:       benchmarkPodUID,
		InstanceName: benchmarkInstance,
		Payload:      loopPayload,
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		sequence++
		msg.Sequence = sequence
		if r := fixture.service.Handle(msg, true); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("Handle disposition=%v err=%v", r.Disposition, r.Err)
		}
	}

	b.StopTimer()
	b.ReportMetric(4000, "events/op")
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
	assertHandle4000Cursor(b, fixture, sequence)
}

// ── Payload 构造 helpers ─────────────────────────────────────────────────────

// buildAllClearedPayload 构造只含一个 AllBlocksCleared 事件的 msgpack payload。
func buildAllClearedPayload(b *testing.B) []byte {
	b.Helper()
	p, err := msgpack.Marshal([]interface{}{
		float64(1), []interface{}{[]interface{}{"AllBlocksCleared"}}, 0,
	})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// build4000RootPayload 构造 4000 个独立根块的 msgpack payload。
// hashBase 决定 hash 起始值（hash = hashBase..hashBase+3999），避免跨子测试冲突。
func build4000RootPayload(b *testing.B, hashBase int64) []byte {
	b.Helper()
	wireEvents := make([]interface{}, 4000)
	for i := range 4000 {
		hash := hashBase + int64(i)
		wireEvents[i] = []interface{}{"BlockStored", []int64{hash}, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	p, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// build4000LinearChainPayload 构造 4000 个块的线性 parent 链 payload。
// hash_1(parent=nil) → hash_2(parent=1) → ... → hash_4000(parent=3999)
func build4000LinearChainPayload(b *testing.B) []byte {
	b.Helper()
	wireEvents := make([]interface{}, 4000)
	for i := range 4000 {
		hash := int64(i + 1)
		var parent interface{}
		if i > 0 {
			p := int64(i) // parent = 前一个 hash
			parent = p
		}
		wireEvents[i] = []interface{}{"BlockStored", []int64{hash}, parent, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	p, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// build4000FanOutPayload 构造扇出 parent 链 payload。
// 100 个根块（hash 1..100）+ 3900 个子块（每 39 个子块共享一个根作为 parent）。
func build4000FanOutPayload(b *testing.B) []byte {
	b.Helper()
	const rootCount = 100
	wireEvents := make([]interface{}, 4000)
	// 100 个根块
	for i := range rootCount {
		wireEvents[i] = []interface{}{"BlockStored", []int64{int64(i + 1)}, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	// 3900 个子块，parent 循环使用 100 个根块
	for i := range 3900 {
		hash := int64(rootCount + i + 1)
		parent := int64(i%rootCount + 1)
		wireEvents[rootCount+i] = []interface{}{"BlockStored", []int64{hash}, parent, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	p, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// build4000MixedPayload 构造 3600 BlockStored + 400 BlockRemoved 的混合 payload。
// Store: hash 1..3600（刷新，parent=nil）
// Remove: hash 3601..4000（删除种子阶段写入的尾部块）
func build4000MixedPayload(b *testing.B) []byte {
	b.Helper()
	wireEvents := make([]interface{}, 4000)
	for i := range 3600 {
		hash := int64(i + 1)
		wireEvents[i] = []interface{}{"BlockStored", []int64{hash}, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	for i := range 400 {
		hash := int64(3601 + i)
		wireEvents[3600+i] = []interface{}{"BlockRemoved", []int64{hash}, "GPU"}
	}
	p, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatal(err)
	}
	return p
}

// assertHandle4000Cursor 验证 cursor 处于 Healthy 状态。
func assertHandle4000Cursor(b *testing.B, fixture pipelineFixture, lastSeq uint64) {
	b.Helper()
	key := cursor.Key{ModelName: benchmarkModel, PodIP: benchmarkInstance, RankID: 0}
	snap := fixture.service.Cursors().Snapshot(key)
	if snap.State != cursor.StateHealthy || snap.LastSequence != lastSeq {
		b.Fatalf("cursor=%+v, want Healthy|seq=%d", snap, lastSeq)
	}
}

// ── 公共 helpers ─────────────────────────────────────────────────────────────

func newPipelineFixture() pipelineFixture {
	return pipelineFixture{service: kvcache.NewWithLookup(benchmarkLookup{})}
}

// benchmarkLookup 是 InstanceLookup 的固定桩，把基准测试的 (cluster, pod) 映射到 benchmarkModel。
type benchmarkLookup struct{}

func (benchmarkLookup) GetInstance(string, string) (discovery.Instance, bool) {
	return discovery.Instance{
		ModelName:   benchmarkModel,
		ClusterName: benchmarkCluster,
		PodUID:      benchmarkPodUID,
		PodIP:       benchmarkInstance,
	}, true
}

func initializePipeline(b *testing.B, service *kvcache.Service, storePayload []byte) uint64 {
	b.Helper()
	clearPayload, err := msgpack.Marshal([]interface{}{
		float64(1), []interface{}{[]interface{}{"AllBlocksCleared"}}, 0,
	})
	if err != nil {
		b.Fatal(err)
	}
	clear := events.KafkaKVEventMessage{
		ClusterName: benchmarkCluster, PodUID: benchmarkPodUID, InstanceName: benchmarkInstance,
		Sequence: 1, Payload: clearPayload,
	}
	if result := service.Handle(clear, true); result.Disposition != events.Ack || result.Err != nil {
		b.Fatalf("initialize clear disposition=%v err=%v", result.Disposition, result.Err)
	}
	warmup := events.KafkaKVEventMessage{
		ClusterName: benchmarkCluster, PodUID: benchmarkPodUID, InstanceName: benchmarkInstance,
		Sequence: 2, Payload: storePayload,
	}
	if result := service.Handle(warmup, true); result.Disposition != events.Ack || result.Err != nil {
		b.Fatalf("initialize store disposition=%v err=%v", result.Disposition, result.Err)
	}
	return 2
}

func benchmarkStorePayload(b *testing.B, eventCount, hashesPerEvent int) []byte {
	b.Helper()
	wireEvents := make([]interface{}, eventCount)
	for eventIndex := range eventCount {
		hashes := make([]int64, hashesPerEvent)
		for hashIndex := range hashesPerEvent {
			hashes[hashIndex] = int64(eventIndex*hashesPerEvent + hashIndex + 1)
		}
		wireEvents[eventIndex] = []interface{}{
			"BlockStored", hashes, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU",
		}
	}
	payload, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatal(err)
	}
	return payload
}

func assertPipelineState(b *testing.B, fixture pipelineFixture, hashesPerEvent int, sequence uint64) {
	b.Helper()
	key := cursor.Key{
		ModelName: benchmarkModel, PodIP: benchmarkInstance, RankID: 0,
	}
	snapshot := fixture.service.Cursors().Snapshot(key)
	if snapshot.State != cursor.StateHealthy || snapshot.LastSequence != sequence {
		b.Fatalf("cursor=%+v, want healthy|%d", snapshot, sequence)
	}
	worker := kvcache.WorkerKey{PodIP: benchmarkInstance, RankID: 0}
	nodes, workerHashes := fixture.service.Cache().Snapshot(benchmarkModel)
	for index := range hashesPerEvent {
		hash := kvcache.PrefixHash(index + 1)
		if nodes[hash] == nil {
			b.Fatalf("snapshot misses node %d", hash)
		}
		if _, exists := workerHashes[worker][hash]; !exists {
			b.Fatalf("reverse index misses worker %+v hash %d", worker, hash)
		}
	}
}
