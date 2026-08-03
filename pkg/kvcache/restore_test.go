package kvcache

import (
	"testing"
	"time"
)

func TestRestoreRebuildsBothIndexes(t *testing.T) {
	source := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := source.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	nodes, workerHashes := source.Snapshot(testModelName)

	target := NewCache()
	if err := target.Restore(testModelName, nodes, workerHashes); err != nil {
		t.Fatal(err)
	}

	// 恢复后查询能力必须完整，尤其是依赖 ParentHash 的链式匹配。
	result := target.MatchPrefix(testModelName, []PrefixHash{101, 102})
	if len(result.Matches) != 1 {
		t.Fatalf("matches=%d, want 1", len(result.Matches))
	}
	if result.Matches[0].MatchedBlocks != 2 {
		t.Fatalf("matchedBlocks=%d, want 2", result.Matches[0].MatchedBlocks)
	}
}

func TestRestoreRejectsNonEmptyCache(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if err := cache.Restore(testModelName, nil, nil); err == nil {
		t.Fatal("Restore into a non-empty cache must fail")
	}
}

func TestRestoreDeepCopiesInput(t *testing.T) {
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	key := PlacementKey{Worker: worker, Medium: "GPU"}
	nodes := map[PrefixHash]*PrefixNode{
		101: {Hash: 101, Placements: map[PlacementKey]Placement{key: {Key: key, UpdatedAt: time.Unix(1, 0)}}},
	}
	workerHashes := map[WorkerKey]map[PrefixHash]struct{}{worker: {101: {}}}

	cache := NewCache()
	if err := cache.Restore(testModelName, nodes, workerHashes); err != nil {
		t.Fatal(err)
	}

	// 变动调用方持有的 map 不得影响 Cache 内部状态。
	delete(nodes, 101)
	delete(workerHashes, worker)
	if testModelState(cache).nodes[101] == nil {
		t.Fatal("Restore must deep copy nodes")
	}
	if len(testModelState(cache).workerHashes[worker]) != 1 {
		t.Fatal("Restore must deep copy workerHashes")
	}
}

func TestRestoreRejectsMissingReverseIndex(t *testing.T) {
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	key := PlacementKey{Worker: worker, Medium: "GPU"}
	nodes := map[PrefixHash]*PrefixNode{
		101: {Hash: 101, Placements: map[PlacementKey]Placement{key: {Key: key}}},
	}

	if err := NewCache().Restore(testModelName, nodes, map[WorkerKey]map[PrefixHash]struct{}{}); err == nil {
		t.Fatal("Restore must reject a placement without reverse index")
	}
}

func TestRestoreRejectsDanglingReverseIndex(t *testing.T) {
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	workerHashes := map[WorkerKey]map[PrefixHash]struct{}{worker: {999: {}}}

	if err := NewCache().Restore(testModelName, map[PrefixHash]*PrefixNode{}, workerHashes); err == nil {
		t.Fatal("Restore must reject a reverse index entry without a node")
	}
}

func TestRestoreRejectsOrphanNode(t *testing.T) {
	nodes := map[PrefixHash]*PrefixNode{
		101: {Hash: 101, Placements: map[PlacementKey]Placement{}},
	}

	if err := NewCache().Restore(testModelName, nodes, map[WorkerKey]map[PrefixHash]struct{}{}); err == nil {
		t.Fatal("Restore must reject a node without placements")
	}
}

func TestSnapshotIsIsolatedFromCache(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	nodes, workerHashes := cache.Snapshot(testModelName)
	delete(nodes, 101)
	delete(workerHashes, worker)

	if testModelState(cache).nodes[101] == nil {
		t.Fatal("Snapshot must not share node map with the cache")
	}
	if len(testModelState(cache).workerHashes[worker]) != 1 {
		t.Fatal("Snapshot must not share reverse index with the cache")
	}
}
