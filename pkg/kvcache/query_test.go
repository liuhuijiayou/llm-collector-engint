package kvcache

import "testing"

func TestMatchPrefixReturnsContinuousMatchesPerWorker(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	workerB := WorkerKey{InstanceName: "engine-b", AttnDPRank: 1}

	if _, err := cache.ApplyBatch(testModelName, workerA, batchOf(storedKVEvent([]int64{101, 102, 103}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, workerA, batchOf(storedKVEvent([]int64{103}, int64Pointer(102), "CPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, workerB, batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	result := cache.MatchPrefix(testModelName, []PrefixHash{101, 102, 103, 104})
	if len(result.Matches) != 2 {
		t.Fatalf("matches=%+v, want 2 workers", result.Matches)
	}
	assertMatch(t, result.Matches[0], workerA, 3, []string{"CPU", "GPU"})
	assertMatch(t, result.Matches[1], workerB, 2, []string{"GPU"})
}

func TestMatchPrefixStopsAtMissingMiddleBlock(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{104}, int64Pointer(103), "GPU"))); err != nil {
		t.Fatal(err)
	}

	result := cache.MatchPrefix(testModelName, []PrefixHash{101, 102, 103, 104})
	if len(result.Matches) != 1 {
		t.Fatalf("matches=%+v, want one worker", result.Matches)
	}
	assertMatch(t, result.Matches[0], worker, 2, []string{"GPU"})
}

func TestMatchPrefixStopsAtParentMismatch(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{102}, int64Pointer(999), "GPU"))); err != nil {
		t.Fatal(err)
	}

	result := cache.MatchPrefix(testModelName, []PrefixHash{101, 102})
	if len(result.Matches) != 1 {
		t.Fatalf("matches=%+v, want one worker", result.Matches)
	}
	assertMatch(t, result.Matches[0], worker, 1, []string{"GPU"})
}

func TestMatchPrefixReturnsIndependentCopies(t *testing.T) {
	cache := NewCache()
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, batchOf(storedKVEvent([]int64{101}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}

	first := cache.MatchPrefix(testModelName, []PrefixHash{101})
	first.Matches[0].Media[0] = "corrupted"
	second := cache.MatchPrefix(testModelName, []PrefixHash{101})
	assertMatch(t, second.Matches[0], worker, 1, []string{"GPU"})
}

func TestMatchPrefixEmptyAndMiss(t *testing.T) {
	cache := NewCache()
	if got := cache.MatchPrefix(testModelName, nil); len(got.Matches) != 0 {
		t.Fatalf("empty input matches=%+v", got.Matches)
	}
	if got := cache.MatchPrefix(testModelName, []PrefixHash{999}); len(got.Matches) != 0 {
		t.Fatalf("miss matches=%+v", got.Matches)
	}
}

func TestMatchPrefixIsolatedByModel(t *testing.T) {
	cache := NewCache()
	workerA := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	workerB := WorkerKey{InstanceName: "engine-b", AttnDPRank: 0}
	if _, err := cache.ApplyBatch("model-a", workerA, batchOf(storedKVEvent([]int64{101, 102}, nil, "GPU"))); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.ApplyBatch("model-b", workerB, batchOf(storedKVEvent([]int64{101}, int64Pointer(999), "CPU"))); err != nil {
		t.Fatal(err)
	}

	modelA := cache.MatchPrefix("model-a", []PrefixHash{101, 102})
	if len(modelA.Matches) != 1 {
		t.Fatalf("model-a matches=%+v", modelA.Matches)
	}
	assertMatch(t, modelA.Matches[0], workerA, 2, []string{"GPU"})

	modelB := cache.MatchPrefix("model-b", []PrefixHash{101, 102})
	if len(modelB.Matches) != 1 {
		t.Fatalf("model-b matches=%+v", modelB.Matches)
	}
	assertMatch(t, modelB.Matches[0], workerB, 1, []string{"CPU"})
}

func assertMatch(t *testing.T, got WorkerPrefixMatch, worker WorkerKey, blocks int, media []string) {
	t.Helper()
	if got.Worker != worker || got.MatchedBlocks != blocks || !sameStrings(got.Media, media) {
		t.Fatalf("match=%+v, want worker=%+v blocks=%d media=%v", got, worker, blocks, media)
	}
}

func sameStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func int64Pointer(value int64) *int64 { return &value }
