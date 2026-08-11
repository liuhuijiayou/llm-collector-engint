// perf_regression_test.go 覆盖 KV Event 热路径优化的回归不变量。
//
// 这些测试确保 P0/P1/P2 优化不破坏以下语义：
//   - batch 全有或全无：第 4000 个 Event 损坏时，前 3999 个不能写入，Cursor 不推进。
//   - Parent 冲突、非法 Clear、Duplicate、Gap、Remove 的结果保持不变。
//   - 修改原始 Payload、再次 Decode 后，已写入的 ParentHash 和 Media 不得变化。
//   - Benchmark 结束后检查 Cursor、节点数量、Parent 和 Media，不能只检查返回 Ack。
package kvcache

import (
	"errors"
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"github.com/vmihailenco/msgpack/v5"
)

// TestHandle4000thEventCorruptRejectsWholeBatch 验证 batch 全有或全无：
// 第 4000 个 Event 字段数不对时，前 3999 个不能写入内存，Cursor 不能推进。
func TestHandle4000thEventCorruptRejectsWholeBatch(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	// 先建立 cursor 基线：AllBlocksCleared + 首条合法写入。
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 2, 0,
		[]interface{}{storedEvent(1, nil)})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 2)

	// 构造 4000 events：前 3999 个合法 BlockStored，第 4000 个缺 2 字段。
	batchEvents := make([]interface{}, 4000)
	for i := range 3999 {
		batchEvents[i] = storedEvent(int64(100+i), nil)
	}
	// 第 4000 个（index 3999）：BlockStored 但只有 5 字段（缺 lora_id, medium）。
	batchEvents[3999] = []interface{}{"BlockStored", []int64{9999}, nil, []uint32{1}, 16}

	result := handle(svc, testMessage(t, "engine-a", 3, 0, batchEvents))
	if result.Disposition != events.Drop || result.Err == nil {
		t.Fatalf("corrupt-4000th result=%+v, want Drop with error", result)
	}

	// Decode 失败不标记 Stale（stream 仍 Healthy），但 Cursor 不能推进：仍停留在 seq=2。
	assertCursor(t, svc, key, cursor.StateHealthy, 2)

	// 前 3999 个不能写入：cache 中只有 seq=2 写入的 hash=1。
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	nodes, workerHashes := svc.Cache().Snapshot(testModelName)
	for h := range workerHashes[worker] {
		if h != PrefixHash(1) {
			t.Fatalf("unexpected hash %d written after corrupt batch (want only hash=1)", h)
		}
	}
	for i := 100; i < 4099; i++ {
		if nodes[PrefixHash(i)] != nil {
			t.Fatalf("hash %d was partially written before batch failure", i)
		}
	}
}

// TestHandle4000thEventCorruptDecodeRejectsWholeBatch 验证 Decode 层的 4000th 损坏
// 也整批失败（codec 层全有或全无），并且 Service.Handle 返回 Drop。
func TestHandle4000thEventCorruptDecodeRejectsWholeBatch(t *testing.T) {
	svc := newTestService()

	// 构造合法的 4000-event payload。
	batchEvents := make([]interface{}, 4000)
	for i := range 4000 {
		batchEvents[i] = storedEvent(int64(i+1), nil)
	}
	payload, err := msgpack.Marshal([]interface{}{1.0, batchEvents, 0})
	if err != nil {
		t.Fatal(err)
	}

	// 直接在 codec 层验证：DecodeBatch 成功。
	if _, err := kvevent.DecodeBatch(payload); err != nil {
		t.Fatalf("decode clean 4000-event payload: %v", err)
	}

	// 截断 payload 末尾，模拟第 4000 个 event 被截断。
	truncated := payload[:len(payload)-10]
	if _, err := kvevent.DecodeBatch(truncated); err == nil {
		t.Fatal("truncated payload must fail DecodeBatch")
	}

	// Service.Handle 对截断 payload 返回 Drop。
	msg := events.KafkaKVEventMessage{
		ClusterName: "cluster-a", PodUID: "pod-a", InstanceName: "engine-a",
		Sequence: 1, Payload: truncated,
	}
	result := svc.Handle(msg, true)
	if result.Disposition != events.Drop || result.Err == nil {
		t.Fatalf("truncated result=%+v, want Drop with error", result)
	}
}

// TestParentConflictResultUnchanged 验证 Parent 冲突仍返回 ErrParentConflict + Drop，
// 且 Cursor 进入 Stale，已写入的 prefix 不被覆盖。
func TestParentConflictResultUnchanged(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	parent100 := int64(100)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 2, 0,
		[]interface{}{storedEvent(101, &parent100)})), events.Ack)

	// 冲突：同一 hash=101 的 parent 从 100 变成 999。
	result := handle(svc, testMessage(t, "engine-a", 3, 0,
		[]interface{}{storedEvent(101, int64Ptr(999))}))
	if result.Disposition != events.Drop || !errors.Is(result.Err, ErrParentConflict) {
		t.Fatalf("conflict result=%+v, want parent-conflict Drop", result)
	}
	assertCursor(t, svc, key, cursor.StateStale, 2)

	// 已写入的 prefix parent 仍是 100，未被覆盖为 999。
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	model := svc.cache.getOrCreateModel(ModelKey{ModelName: testModelName, Role: ScheduleRoleUnspecified})
	state, _ := model.findWorker(worker)
	state.mu.RLock()
	prefix := state.prefixes[PrefixHash(101)]
	state.mu.RUnlock()
	if prefix == nil {
		t.Fatal("prefix 101 missing after conflict")
	}
	if prefix.ParentHash == nil || *prefix.ParentHash != PrefixHash(100) {
		t.Fatalf("parent=%v, want 100 after conflict rejection", prefix.ParentHash)
	}
}

// TestInvalidClearResultUnchanged 验证 AllBlocksCleared 与其他事件混在同一 batch
// 仍返回 Drop 并标记 Stale，不执行任何清理。
func TestInvalidClearResultUnchanged(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 2, 0,
		[]interface{}{storedEvent(101, nil)})), events.Ack)

	// 非法 Clear：AllBlocksCleared 与 BlockStored 混合。
	result := handle(svc, testMessage(t, "engine-a", 3, 0, []interface{}{
		[]interface{}{"AllBlocksCleared"},
		storedEvent(102, nil),
	}))
	if result.Disposition != events.Drop || result.Err == nil {
		t.Fatalf("mixed clear result=%+v, want Drop with error", result)
	}
	assertCursor(t, svc, key, cursor.StateStale, 2)

	// 已写入的 prefix 101 不被清理。
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	assertServicePlacements(t, svc, worker, 101)
}

// TestDuplicateResultUnchanged 验证 Duplicate（同 sequence 再投）仍返回 Ack 且不改变状态。
func TestDuplicateResultUnchanged(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	msg := testMessage(t, "engine-a", 2, 0, []interface{}{storedEvent(101, nil)})
	assertDisposition(t, handle(svc, msg), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 2)

	// 重复投递 seq=2：返回 Ack，cursor 不推进，prefix 不重复创建。
	assertDisposition(t, handle(svc, msg), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 2)

	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	model := svc.cache.getOrCreateModel(ModelKey{ModelName: testModelName, Role: ScheduleRoleUnspecified})
	state, _ := model.findWorker(worker)
	state.mu.RLock()
	prefixCount := len(state.prefixes)
	state.mu.RUnlock()
	if prefixCount != 1 {
		t.Fatalf("prefix count=%d after duplicate, want 1", prefixCount)
	}
}

// TestGapResultUnchanged 验证 Gap（序号跳号）仍返回 Ack 并应用批次、推进 cursor。
func TestGapResultUnchanged(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 2, 0,
		[]interface{}{storedEvent(101, nil)})), events.Ack)

	// Gap：跳过 seq=3，直接投 seq=4。应返回 Ack 并推进到 4。
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 4, 0,
		[]interface{}{storedEvent(102, int64Ptr(101))})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 4)

	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	assertServicePlacements(t, svc, worker, 101, 102)
}

// TestRemoveResultUnchanged 验证 Remove 仍删除 hash 并返回 Ack。
func TestRemoveResultUnchanged(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 2, 0,
		[]interface{}{storedEvent(101, nil), storedEvent(102, nil)})), events.Ack)

	// Remove hash=101。
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 3, 0,
		[]interface{}{removedEvent(101)})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 3)

	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	assertServicePlacements(t, svc, worker, 102)
	assertServiceNoPlacementForHash(t, svc, worker, 101)
}

// assertServiceNoPlacementForHash 验证指定 hash 不存在于任何 worker 的反向索引中。
func assertServiceNoPlacementForHash(t *testing.T, svc *Service, worker WorkerKey, hash PrefixHash) {
	t.Helper()
	_, workerHashes := svc.Cache().Snapshot(testModelName)
	if _, exists := workerHashes[worker][hash]; exists {
		t.Fatalf("hash %d still has placement for worker %+v after remove", hash, worker)
	}
}

// TestDecodeBatchPayloadMutationSafety 验证修改原始 Payload 后，已解码的
// KVEventBatch 字段（Hashes、TokenIDs、Medium、Parent、LoraID）不得变化。
// 这确保 DecodeBatch 不返回引用输入 buffer 的零拷贝切片或字符串。
func TestDecodeBatchPayloadMutationSafety(t *testing.T) {
	// 构造一个合法 payload，含 BlockStored（hashes, parent, token_ids, medium）和 BlockRemoved。
	batchEvents := []interface{}{
		[]interface{}{"BlockStored", []int64{101, 102}, int64(100), []uint32{1, 2, 3}, 16, int64(7), "GPU"},
		[]interface{}{"BlockRemoved", []int64{201}, "CPU"},
	}
	payload, err := msgpack.Marshal([]interface{}{1721835000.5, batchEvents, 3})
	if err != nil {
		t.Fatal(err)
	}

	// 解码。
	batch, err := kvevent.DecodeBatch(payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	// 记录解码后的字段快照。
	wantTs := batch.Ts
	wantRank := batch.AttnDpRank
	wantEvent0Hashes := append([]int64(nil), batch.Events[0].Hashes...)
	wantEvent0TokenIDs := append([]uint32(nil), batch.Events[0].TokenIDs...)
	wantEvent0Medium := batch.Events[0].Medium
	wantEvent0Parent := *batch.Events[0].Parent
	wantEvent0LoraID := *batch.Events[0].LoraID
	wantEvent1Medium := batch.Events[1].Medium
	wantEvent1Hashes := append([]int64(nil), batch.Events[1].Hashes...)

	// 破坏原始 payload 的所有字节。
	for i := range payload {
		payload[i] = 0xFF
	}

	// 验证解码后的字段未变。
	if batch.Ts != wantTs {
		t.Fatalf("Ts changed after payload mutation: got=%v want=%v", batch.Ts, wantTs)
	}
	if batch.AttnDpRank != wantRank {
		t.Fatalf("AttnDpRank changed: got=%d want=%d", batch.AttnDpRank, wantRank)
	}
	if len(batch.Events) != 2 {
		t.Fatalf("Events len changed: got=%d want=2", len(batch.Events))
	}
	if !equalInt64Slices(batch.Events[0].Hashes, wantEvent0Hashes) {
		t.Fatalf("event0 Hashes changed: got=%v want=%v", batch.Events[0].Hashes, wantEvent0Hashes)
	}
	if !equalUint32Slices(batch.Events[0].TokenIDs, wantEvent0TokenIDs) {
		t.Fatalf("event0 TokenIDs changed: got=%v want=%v", batch.Events[0].TokenIDs, wantEvent0TokenIDs)
	}
	if batch.Events[0].Medium != wantEvent0Medium {
		t.Fatalf("event0 Medium changed: got=%q want=%q", batch.Events[0].Medium, wantEvent0Medium)
	}
	if batch.Events[0].Parent == nil || *batch.Events[0].Parent != wantEvent0Parent {
		t.Fatalf("event0 Parent changed: got=%v want=%d", batch.Events[0].Parent, wantEvent0Parent)
	}
	if batch.Events[0].LoraID == nil || *batch.Events[0].LoraID != wantEvent0LoraID {
		t.Fatalf("event0 LoraID changed: got=%v want=%d", batch.Events[0].LoraID, wantEvent0LoraID)
	}
	if batch.Events[1].Medium != wantEvent1Medium {
		t.Fatalf("event1 Medium changed: got=%q want=%q", batch.Events[1].Medium, wantEvent1Medium)
	}
	if !equalInt64Slices(batch.Events[1].Hashes, wantEvent1Hashes) {
		t.Fatalf("event1 Hashes changed: got=%v want=%v", batch.Events[1].Hashes, wantEvent1Hashes)
	}
}

// TestAppliedStateStableAfterReDecode 验证 Apply 后写入的 ParentHash 和 Media
// 不因再次 Decode 同一 payload 或复用内部 scratch 而变化。
func TestAppliedStateStableAfterReDecode(t *testing.T) {
	svc := newTestService()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}

	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)

	// 写入一个有 parent 的 prefix。
	parent100 := int64(100)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 2, 0,
		[]interface{}{storedEvent(101, &parent100)})), events.Ack)

	// 读取写入后的 ParentHash 和 Media 快照。
	model := svc.cache.getOrCreateModel(ModelKey{ModelName: testModelName, Role: ScheduleRoleUnspecified})
	state, _ := model.findWorker(worker)
	state.mu.RLock()
	prefix := state.prefixes[PrefixHash(101)]
	wantParent := *prefix.ParentHash
	wantMedia := map[string]struct{}{}
	for m := range prefix.Media {
		wantMedia[m] = struct{}{}
	}
	state.mu.RUnlock()

	// 再次 Decode 同一 payload 并 Apply（模拟重复投递）。
	msg := testMessage(t, "engine-a", 2, 0, []interface{}{storedEvent(101, &parent100)})
	if r := handle(svc, msg); r.Disposition != events.Ack {
		t.Fatalf("re-apply result=%+v, want Ack", r)
	}

	// 验证 ParentHash 和 Media 不变。
	state.mu.RLock()
	prefix = state.prefixes[PrefixHash(101)]
	gotParent := *prefix.ParentHash
	gotMedia := map[string]struct{}{}
	for m := range prefix.Media {
		gotMedia[m] = struct{}{}
	}
	state.mu.RUnlock()
	if gotParent != wantParent {
		t.Fatalf("ParentHash changed after re-decode: got=%d want=%d", gotParent, wantParent)
	}
	if len(gotMedia) != len(wantMedia) {
		t.Fatalf("Media size changed: got=%d want=%d", len(gotMedia), len(wantMedia))
	}
	for m := range wantMedia {
		if _, ok := gotMedia[m]; !ok {
			t.Fatalf("Media %q missing after re-decode", m)
		}
	}
}

// TestBenchmarkFinalStateChecksCursorNodesParentMedia 验证 Benchmark 结束后
// 不仅要检查 Cursor 和节点数量，还要检查 Parent 和 Media 的正确性。
// 这是 benchmark 自身的状态校验，避免优化只关注返回 Ack 而忽略实际写入。
func TestBenchmarkFinalStateChecksCursorNodesParentMedia(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	// 模拟 BenchmarkHandleMessage4000/RootBlocks 的完整流程。
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)

	// 构造 4000 个独立根块。
	batchEvents := make([]interface{}, 4000)
	for i := range 4000 {
		batchEvents[i] = storedEvent(int64(i+1), nil)
	}
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 2, 0, batchEvents)), events.Ack)

	// ── 1. 检查 Cursor ──
	assertCursor(t, svc, key, cursor.StateHealthy, 2)

	// ── 2. 检查节点数量 ──
	nodes, workerHashes := svc.Cache().Snapshot(testModelName)
	if got := len(nodes); got != 4000 {
		t.Fatalf("cache nodes=%d, want 4000", got)
	}
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	if got := len(workerHashes[worker]); got != 4000 {
		t.Fatalf("worker reverse index=%d, want 4000", got)
	}

	// ── 3. 检查 Parent ──
	// 根块的 parent 必须为 nil。
	state, _ := svc.cache.getOrCreateModel(ModelKey{ModelName: testModelName, Role: ScheduleRoleUnspecified}).findWorker(worker)
	state.mu.RLock()
	for i := 1; i <= 4000; i++ {
		prefix := state.prefixes[PrefixHash(i)]
		if prefix == nil {
			t.Fatalf("prefix %d missing", i)
		}
		if prefix.ParentHash != nil {
			t.Fatalf("root prefix %d has non-nil ParentHash=%d", i, *prefix.ParentHash)
		}
	}
	state.mu.RUnlock()

	// ── 4. 检查 Media ──
	state.mu.RLock()
	for i := 1; i <= 4000; i++ {
		prefix := state.prefixes[PrefixHash(i)]
		if _, ok := prefix.Media["GPU"]; !ok {
			t.Fatalf("prefix %d missing GPU media", i)
		}
	}
	state.mu.RUnlock()
}

// ── helpers ───────────────────────────────────────────────────────────────────

func equalInt64Slices(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalUint32Slices(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
