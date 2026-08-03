package kvrecover

import (
	"context"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvsink"
	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v7"
)

const testPrefix = "test-"

type harness struct {
	server *miniredis.Miniredis
	client *redis.Client
	sink   *kvsink.Sink
	loader *Loader
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	sink, err := kvsink.New(client, kvsink.Config{Prefix: testPrefix, Shards: 4, RetryBackoff: time.Millisecond}, nil)
	if err != nil {
		t.Fatal(err)
	}
	loader, err := NewLoader(client, Config{Prefix: testPrefix, PipelineDepth: 2, LoadConcurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	return &harness{server: server, client: client, sink: sink, loader: loader}
}

// apply 把一个 batch 应用到 cache 并同步落到 Redis，模拟 leader 的完整写路径。
func (h *harness) apply(t *testing.T, cache *kvcache.Cache, worker kvcache.WorkerKey, seq uint64, events ...kvevent.KVEvent) {
	h.applyModel(t, cache, testModelName, worker, seq, events...)
}

func (h *harness) applyModel(t *testing.T, cache *kvcache.Cache, modelName string, worker kvcache.WorkerKey, seq uint64, events ...kvevent.KVEvent) {
	t.Helper()
	delta, err := cache.ApplyBatch(modelName, worker, kvevent.KVEventBatch{Events: events})
	if err != nil {
		t.Fatal(err)
	}
	delta.SeqHi = seq
	delta.CursorState = cursor.StateHealthy.String()
	if err := h.sink.Flush(delta); err != nil {
		t.Fatal(err)
	}
}

func TestRoundTripRestoresMultipleModelsIndependently(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	workerA := kvcache.WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	workerB := kvcache.WorkerKey{InstanceName: "engine-b", AttnDPRank: 0}
	parent := int64(999)
	h.applyModel(t, source, "model-a", workerA, 1, stored([]int64{101}, nil, "GPU"))
	h.applyModel(t, source, "model-b", workerB, 1, stored([]int64{101}, &parent, "CPU"))

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Models) != 2 {
		t.Fatalf("models=%v, want model-a and model-b", result.Models)
	}
	restored := kvcache.NewCache()
	for modelName, model := range result.Models {
		if err := restored.Restore(modelName, model.Nodes, model.WorkerHashes); err != nil {
			t.Fatal(err)
		}
	}
	if matches := restored.MatchPrefix("model-a", []kvcache.PrefixHash{101}).Matches; len(matches) != 1 || matches[0].Worker != workerA {
		t.Fatalf("model-a matches=%+v", matches)
	}
	if matches := restored.MatchPrefix("model-b", []kvcache.PrefixHash{101}).Matches; len(matches) != 1 || matches[0].Worker != workerB {
		t.Fatalf("model-b matches=%+v", matches)
	}
}

func (h *harness) clear(t *testing.T, cache *kvcache.Cache, worker kvcache.WorkerKey, seq uint64) {
	t.Helper()
	delta, err := cache.ClearRank(testModelName, worker)
	if err != nil {
		t.Fatal(err)
	}
	delta.SeqHi = seq
	delta.CursorState = cursor.StateHealthy.String()
	if err := h.sink.Flush(delta); err != nil {
		t.Fatal(err)
	}
}

func stored(hashes []int64, parent *int64, medium string) kvevent.KVEvent {
	return kvevent.KVEvent{
		Kind:      kvevent.KindBlockStored,
		Hashes:    hashes,
		Parent:    parent,
		TokenIDs:  []uint32{1},
		BlockSize: 16,
		Medium:    medium,
	}
}

func removed(hashes ...int64) kvevent.KVEvent {
	return kvevent.KVEvent{Kind: kvevent.KindBlockRemoved, Hashes: hashes, Medium: "ignored"}
}

// TestRoundTripRestoresIdenticalState 是本次实施的核心验收标准：
// 内存 → Redis → 内存 必须无损往返。它同时验证 codec 与 loader 的对称性。
func TestRoundTripRestoresIdenticalState(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	workerA := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	workerB := kvcache.WorkerKey{InstanceName: "engine-2", AttnDPRank: 1}

	// 一条三级前缀链，外加共享前缀与多 medium。
	h.apply(t, source, workerA, 11, stored([]int64{101, 102, 103}, nil, "GPU"))
	h.apply(t, source, workerA, 12, stored([]int64{101}, nil, "CPU"))
	h.apply(t, source, workerB, 21, stored([]int64{101, 102}, nil, "GPU"))

	restored := kvcache.NewCache()
	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Restore(testModelName, testModelResult(result).Nodes, testModelResult(result).WorkerHashes); err != nil {
		t.Fatal(err)
	}

	assertSameCache(t, source, restored)

	// 链式匹配能力必须完整保留——这依赖 __parent 的正确往返。
	matches := restored.MatchPrefix(testModelName, []kvcache.PrefixHash{101, 102, 103}).Matches
	if len(matches) != 2 {
		t.Fatalf("matches=%d, want 2", len(matches))
	}
	byWorker := make(map[kvcache.WorkerKey]int, len(matches))
	for _, match := range matches {
		byWorker[match.Worker] = match.MatchedBlocks
	}
	if byWorker[workerA] != 3 {
		t.Fatalf("workerA matched=%d, want 3", byWorker[workerA])
	}
	if byWorker[workerB] != 2 {
		t.Fatalf("workerB matched=%d, want 2", byWorker[workerB])
	}
}

// 根节点必须以 nil parent 恢复，且不能与「父 hash 恰为 0」混淆。
func TestRoundTripDistinguishesRootFromZeroParent(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	zero := int64(0)

	// hash 0 是根节点；hash 101 的父恰好是 0。
	h.apply(t, source, worker, 11, stored([]int64{0}, nil, "GPU"))
	h.apply(t, source, worker, 12, stored([]int64{101}, &zero, "GPU"))

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	root := testModelResult(result).Nodes[0]
	if root == nil || root.ParentHash != nil {
		t.Fatalf("node 0 parent=%v, want nil (root)", root.ParentHash)
	}
	child := testModelResult(result).Nodes[101]
	if child == nil || child.ParentHash == nil || *child.ParentHash != 0 {
		t.Fatalf("node 101 parent=%v, want 0", child.ParentHash)
	}
}

func TestRoundTripRestoresCursorState(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 2}
	h.apply(t, source, worker, 42, stored([]int64{101}, nil, "GPU"))

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-1", AttnDPRank: 2}
	snapshot, exists := result.Cursors[key]
	if !exists {
		t.Fatal("cursor was not restored")
	}
	// state 与 sequence 都必须恢复：只有 sequence 无法区分 healthy 与 stale。
	if snapshot.State != cursor.StateHealthy || snapshot.LastSequence != 42 {
		t.Fatalf("cursor=%+v, want healthy|42", snapshot)
	}

	// 回填 Tracker 后，下一条连续消息必须被判为 Apply 而非 Gap。
	tracker := cursor.NewTracker()
	if err := tracker.Restore(result.Cursors); err != nil {
		t.Fatal(err)
	}
	if decision := tracker.Evaluate(key, 43, false).Decision; decision != cursor.DecisionApply {
		t.Fatalf("decision=%v, want DecisionApply", decision)
	}
}

// Clear 之后恢复不得让已删除的数据复活。
func TestRoundTripDoesNotResurrectClearedData(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}

	h.apply(t, source, worker, 11, stored([]int64{101, 102}, nil, "GPU"))
	h.clear(t, source, worker, 12)

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(testModelResult(result).Nodes) != 0 {
		t.Fatalf("nodes=%d, want 0 after clear", len(testModelResult(result).Nodes))
	}
	if len(testModelResult(result).WorkerHashes) != 0 {
		t.Fatalf("workerHashes=%d, want 0 after clear", len(testModelResult(result).WorkerHashes))
	}
	key := cursor.Key{ModelName: testModelName, InstanceName: worker.InstanceName, AttnDPRank: worker.AttnDPRank}
	snapshot, exists := result.Cursors[key]
	if !exists || snapshot.State != cursor.StateHealthy || snapshot.LastSequence != 12 {
		t.Fatalf("clear cursor=%+v exists=%v, want healthy|12", snapshot, exists)
	}
	tracker := cursor.NewTracker()
	if err := tracker.Restore(result.Cursors); err != nil {
		t.Fatal(err)
	}
	if decision := tracker.Evaluate(key, 13, false).Decision; decision != cursor.DecisionApply {
		t.Fatalf("post-clear decision=%v, want DecisionApply", decision)
	}
}

func TestLoadPrunesExpiredCursorWorkers(t *testing.T) {
	h := newHarness(t)
	worker := kvcache.WorkerKey{InstanceName: "expired-engine", AttnDPRank: 0}
	member := "expired-engine|0"
	keys := kvsink.NewKeys(testPrefix)
	if err := h.client.SAdd(keys.Models(), testModelName).Err(); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Set(keys.Cursor(testModelName, worker), "healthy|7", time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	if err := h.client.ZAdd(keys.CursorWorkers(testModelName), &redis.Z{
		Score: float64(time.Now().Add(-time.Hour).Unix()), Member: member,
	}).Err(); err != nil {
		t.Fatal(err)
	}
	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Cursors) != 0 {
		t.Fatalf("expired cursor restored: %+v", result.Cursors)
	}
	if count, err := h.client.ZCard(keys.CursorWorkers(testModelName)).Result(); err != nil || count != 0 {
		t.Fatalf("expired cursor registry count=%d err=%v, want 0", count, err)
	}
}

// Remove 后共享该 hash 的其他 worker 必须完整保留。
func TestRoundTripKeepsOtherWorkersAfterRemove(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	workerA := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	workerB := kvcache.WorkerKey{InstanceName: "engine-2", AttnDPRank: 0}

	h.apply(t, source, workerA, 11, stored([]int64{101}, nil, "GPU"))
	h.apply(t, source, workerB, 21, stored([]int64{101}, nil, "GPU"))
	h.apply(t, source, workerA, 12, removed(101))

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	restored := kvcache.NewCache()
	if err := restored.Restore(testModelName, testModelResult(result).Nodes, testModelResult(result).WorkerHashes); err != nil {
		t.Fatal(err)
	}
	assertSameCache(t, source, restored)

	if _, exists := testModelResult(result).WorkerHashes[workerA]; exists {
		t.Fatal("workerA reverse index should be gone")
	}
	if len(testModelResult(result).WorkerHashes[workerB]) != 1 {
		t.Fatalf("workerB hashes=%v, want one", testModelResult(result).WorkerHashes[workerB])
	}
}

// 只删除父节点时，子节点的 ParentHash 仍是合法的链路声明。恢复不得把它改成
// root，否则后续重新 Store 同一条链会触发 ParentConflict 并把流标记为 Stale。
func TestRoundTripPreservesDanglingParentForFutureStore(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}

	h.apply(t, source, worker, 11, stored([]int64{101, 102}, nil, "GPU"))
	h.apply(t, source, worker, 12, removed(101))

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	child := testModelResult(result).Nodes[102]
	if child == nil || child.ParentHash == nil || *child.ParentHash != 101 {
		t.Fatalf("child parent=%v, want preserved parent 101", child)
	}

	restored := kvcache.NewCache()
	if err := restored.Restore(testModelName, testModelResult(result).Nodes, testModelResult(result).WorkerHashes); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.ApplyBatch(testModelName, worker, kvevent.KVEventBatch{
		Events: []kvevent.KVEvent{stored([]int64{101, 102}, nil, "GPU")},
	}); err != nil {
		t.Fatalf("store after recovery rejected preserved parent chain: %v", err)
	}
}

// 空 Redis（首次部署）必须正常返回空结果，而不是报错。
func TestLoadOnEmptyRedisYieldsEmptyResult(t *testing.T) {
	h := newHarness(t)
	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(testModelResult(result).Nodes) != 0 || len(testModelResult(result).WorkerHashes) != 0 || len(result.Cursors) != 0 {
		t.Fatalf("result=%+v, want empty", result.Stats)
	}
	// 空结果也必须能通过 Restore 的不变量校验。
	if err := kvcache.NewCache().Restore(testModelName, testModelResult(result).Nodes, testModelResult(result).WorkerHashes); err != nil {
		t.Fatal(err)
	}
}

func TestLoadReportsWorkerSetSize(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	h.apply(t, source, worker, 11, stored([]int64{101, 102, 103}, nil, "GPU"))

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.WorkerSetMax != 3 {
		t.Fatalf("WorkerSetMax=%d, want 3", result.Stats.WorkerSetMax)
	}
	if result.Stats.NodesLoaded != 3 || result.Stats.PlacementsTotal != 3 {
		t.Fatalf("stats=%+v", result.Stats)
	}
}

// 大于 PipelineDepth 的节点数必须跨多批正确加载。
func TestLoadHandlesMultiplePipelineBatches(t *testing.T) {
	h := newHarness(t)
	source := kvcache.NewCache()
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}

	hashes := make([]int64, 0, 7)
	for index := range 7 {
		hashes = append(hashes, int64(1000+index))
	}
	h.apply(t, source, worker, 11, stored(hashes, nil, "GPU"))

	result, err := h.loader.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// PipelineDepth=2，7 个节点需要 4 批。
	if result.Stats.NodesLoaded != 7 {
		t.Fatalf("NodesLoaded=%d, want 7", result.Stats.NodesLoaded)
	}

	restored := kvcache.NewCache()
	if err := restored.Restore(testModelName, testModelResult(result).Nodes, testModelResult(result).WorkerHashes); err != nil {
		t.Fatal(err)
	}
	assertSameCache(t, source, restored)
}

func TestLoadRespectsCanceledContext(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := h.loader.Load(ctx); err == nil {
		t.Fatal("expected context cancellation error")
	}
}

// assertSameCache 比较两个 Cache 的正反向索引是否完全一致。
func assertSameCache(t *testing.T, want, got *kvcache.Cache) {
	t.Helper()
	wantNodes, wantWorkers := want.Snapshot(testModelName)
	gotNodes, gotWorkers := got.Snapshot(testModelName)

	if len(wantNodes) != len(gotNodes) {
		t.Fatalf("node count=%d, want %d", len(gotNodes), len(wantNodes))
	}
	for hash, wantNode := range wantNodes {
		gotNode := gotNodes[hash]
		if gotNode == nil {
			t.Fatalf("node %d missing after restore", hash)
		}
		if !sameParentHash(wantNode.ParentHash, gotNode.ParentHash) {
			t.Fatalf("node %d parent mismatch: got %v want %v", hash, gotNode.ParentHash, wantNode.ParentHash)
		}
		if len(wantNode.Placements) != len(gotNode.Placements) {
			t.Fatalf("node %d placements=%d, want %d", hash, len(gotNode.Placements), len(wantNode.Placements))
		}
		for key, wantPlacement := range wantNode.Placements {
			gotPlacement, exists := gotNode.Placements[key]
			if !exists {
				t.Fatalf("node %d missing placement %+v", hash, key)
			}
			// 时间戳按 Unix 秒持久化，因此比较秒级精度。
			if wantPlacement.UpdatedAt.Unix() != gotPlacement.UpdatedAt.Unix() {
				t.Fatalf("node %d placement %+v updatedAt=%v, want %v",
					hash, key, gotPlacement.UpdatedAt, wantPlacement.UpdatedAt)
			}
		}
	}

	if len(wantWorkers) != len(gotWorkers) {
		t.Fatalf("worker count=%d, want %d", len(gotWorkers), len(wantWorkers))
	}
	for worker, wantHashes := range wantWorkers {
		gotHashes := gotWorkers[worker]
		if len(wantHashes) != len(gotHashes) {
			t.Fatalf("worker %+v hashes=%d, want %d", worker, len(gotHashes), len(wantHashes))
		}
		for hash := range wantHashes {
			if _, exists := gotHashes[hash]; !exists {
				t.Fatalf("worker %+v missing hash %d", worker, hash)
			}
		}
	}
}

func sameParentHash(left, right *kvcache.PrefixHash) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}
