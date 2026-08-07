package kvcache

import (
	"testing"
	"time"
)

func TestRestoreRebuildsBothIndexes(t *testing.T) {
	source := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	if _, err := source.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	nodes, workerHashes := source.Snapshot(testModelName)

	target := NewCache()
	if err := target.Restore(testModelName, nodes, workerHashes); err != nil {
		t.Fatal(err)
	}

	restoredNodes, restoredWorkerHashes := target.Snapshot(testModelName)
	if err := validateSnapshot(restoredNodes, restoredWorkerHashes); err != nil {
		t.Fatal(err)
	}
	if len(restoredNodes) != 2 || len(restoredWorkerHashes[worker]) != 2 {
		t.Fatalf("restored nodes=%d worker hashes=%d, want 2 and 2", len(restoredNodes), len(restoredWorkerHashes[worker]))
	}
}

func TestRestoreRejectsNonEmptyCache(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if err := cache.Restore(testModelName, nil, nil); err == nil {
		t.Fatal("Restore into a non-empty cache must fail")
	}
}

func TestRestoreDeepCopiesInput(t *testing.T) {
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	key := PlacementKey{Worker: worker, Medium: "GPU"}
	nodes := map[PrefixHash]*PrefixNode{
		101: {Hash: 101, Placements: map[PlacementKey]Placement{key: {Key: key, UpdatedAt: time.Unix(1, 0)}}},
	}
	workerHashes := map[WorkerKey]map[PrefixHash]struct{}{worker: {101: {}}}

	cache := NewCache()
	if err := cache.Restore(testModelName, nodes, workerHashes); err != nil {
		t.Fatal(err)
	}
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
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	key := PlacementKey{Worker: worker, Medium: "GPU"}
	nodes := map[PrefixHash]*PrefixNode{
		101: {Hash: 101, Placements: map[PlacementKey]Placement{key: {Key: key}}},
	}
	if err := NewCache().Restore(testModelName, nodes, map[WorkerKey]map[PrefixHash]struct{}{}); err == nil {
		t.Fatal("Restore must reject a placement without reverse index")
	}
}

func TestRestoreRejectsDanglingReverseIndex(t *testing.T) {
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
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
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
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

func TestFullSnapshotV3PreservesWorkerLocalParents(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{PodIP: "engine-a", RankID: 0}
	workerB := WorkerKey{PodIP: "engine-b", RankID: 0}
	parentA := int64(100)
	parentB := int64(999)
	if _, err := cache.ApplyBatch(testModelName, workerA, batchOf(storedKVEvent([]int64{101}, &parentA, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, workerB, batchOf(storedKVEvent([]int64{101}, &parentB, "GPU"))); err != nil {
		t.Fatal(err)
	}
	snapshot := cache.ExportFullSnapshot(123)
	if snapshot.Version != FullSnapshotVersion || len(snapshot.Models) != 1 || len(snapshot.Models[0].Workers) != 2 {
		t.Fatalf("unexpected v3 snapshot: %+v", snapshot)
	}
	restored := NewCache()
	if err := restored.RestoreFullSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	model, _ := restored.findModel(testModelKey)
	stateA, _ := model.findWorker(workerA)
	stateB, _ := model.findWorker(workerB)
	stateA.mu.RLock()
	gotA := clonePrefixHash(stateA.prefixes[101].ParentHash)
	stateA.mu.RUnlock()
	stateB.mu.RLock()
	gotB := clonePrefixHash(stateB.prefixes[101].ParentHash)
	stateB.mu.RUnlock()
	if !sameParent(gotA, prefixPtr(100)) || !sameParent(gotB, prefixPtr(999)) {
		t.Fatalf("restored parents=%s,%s", formatParent(gotA), formatParent(gotB))
	}
}

func TestRestoreFullSnapshotAcceptsV2AndFoldsPlacementTimes(t *testing.T) {
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	snapshot := FullSnapshot{
		Version: fullSnapshotVersionV2,
		Models: []SnapshotModel{{
			Name: testModelName,
			Workers: []SnapshotWorker{{
				Worker: worker,
				Prefixes: []SnapshotPrefix{{
					Hash: 101,
					Placements: []SnapshotMedium{
						{Medium: "GPU", UpdatedAtUnixMs: 1000},
						{Medium: "CPU", UpdatedAtUnixMs: 2000},
					},
				}},
			}},
		}},
	}
	cache := NewCache()
	if err := cache.RestoreFullSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	model, _ := cache.findModel(testModelKey)
	state, _ := model.findWorker(worker)
	state.mu.RLock()
	prefix := cloneWorkerPrefix(state.prefixes[101])
	state.mu.RUnlock()
	if !prefix.UpdatedAt.Equal(time.UnixMilli(2000)) || len(prefix.Media) != 2 {
		t.Fatalf("v2 folded prefix updated_at=%v media=%v", prefix.UpdatedAt, prefix.Media)
	}
}

func TestRestoreFullSnapshotAcceptsV1(t *testing.T) {
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	snapshot := FullSnapshot{
		Version: fullSnapshotVersionV1,
		Models: []SnapshotModel{{
			Name: testModelName,
			Nodes: []SnapshotNode{{
				Hash:       101,
				Placements: []SnapshotPlacement{{Worker: worker, Medium: "GPU", UpdatedAtUnixMs: 1000}},
			}},
		}},
	}
	cache := NewCache()
	if err := cache.RestoreFullSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	nodes, workers := cache.Snapshot(testModelName)
	if nodes[101] == nil || len(workers[worker]) != 1 {
		t.Fatalf("v1 snapshot not restored: nodes=%v workers=%v", nodes, workers)
	}
}
