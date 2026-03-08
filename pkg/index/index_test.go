package index

import (
	"sync"
	"testing"
)

func TestHandleBlockStored(t *testing.T) {
	idx := New()

	idx.HandleBlockStored("engine-1", []int64{100, 200, 300})

	stats := idx.GetInstanceStats("engine-1")
	if stats == nil {
		t.Fatal("expected stats for engine-1")
	}
	if stats.TotalBlocks != 3 {
		t.Errorf("TotalBlocks = %d, want 3", stats.TotalBlocks)
	}

	// Store same blocks on another instance.
	idx.HandleBlockStored("engine-2", []int64{100, 200})

	stats2 := idx.GetInstanceStats("engine-2")
	if stats2 == nil || stats2.TotalBlocks != 2 {
		t.Errorf("engine-2 TotalBlocks = %v, want 2", stats2)
	}
}

func TestHandleBlockRemoved(t *testing.T) {
	idx := New()

	idx.HandleBlockStored("engine-1", []int64{100, 200, 300})
	idx.HandleBlockRemoved("engine-1", []int64{300})

	stats := idx.GetInstanceStats("engine-1")
	if stats.TotalBlocks != 2 {
		t.Errorf("TotalBlocks = %d, want 2", stats.TotalBlocks)
	}

	// Remove from non-existent instance is a no-op.
	idx.HandleBlockRemoved("engine-99", []int64{100})
}

func TestHandleAllBlocksCleared(t *testing.T) {
	idx := New()

	idx.HandleBlockStored("engine-1", []int64{100, 200, 300})
	idx.HandleBlockStored("engine-2", []int64{100, 400})

	idx.HandleAllBlocksCleared("engine-1")

	if stats := idx.GetInstanceStats("engine-1"); stats != nil {
		t.Errorf("expected nil stats for cleared engine-1, got %v", stats)
	}

	// engine-2 should still have its blocks.
	stats2 := idx.GetInstanceStats("engine-2")
	if stats2 == nil || stats2.TotalBlocks != 2 {
		t.Errorf("engine-2 TotalBlocks = %v, want 2", stats2)
	}

	// Block 100 should still exist (held by engine-2).
	idx.mu.RLock()
	bi, ok := idx.blocks[100]
	idx.mu.RUnlock()
	if !ok || len(bi.Instances) != 1 {
		t.Error("block 100 should still be tracked for engine-2")
	}

	// Block 200 should be removed entirely.
	idx.mu.RLock()
	_, ok = idx.blocks[200]
	idx.mu.RUnlock()
	if ok {
		t.Error("block 200 should be removed entirely")
	}
}

func TestMatchPrefix(t *testing.T) {
	idx := New()

	// engine-1 has blocks [A, B, C]
	// engine-2 has blocks [A, B]
	// engine-3 has blocks [A, C] (not consecutive — C without B breaks the chain)
	idx.HandleBlockStored("engine-1", []int64{1, 2, 3})
	idx.HandleBlockStored("engine-2", []int64{1, 2})
	idx.HandleBlockStored("engine-3", []int64{1, 3})

	// Query: [A, B, C, D] — 4 blocks total
	results := idx.MatchPrefix([]int64{1, 2, 3, 4}, nil)

	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}

	// engine-1: matches [A, B, C] = 3 blocks
	if results[0].InstanceID != "engine-1" || results[0].MatchedBlocks != 3 {
		t.Errorf("results[0] = %+v, want engine-1 with 3 blocks", results[0])
	}
	if results[0].MatchRatio != 75.0 {
		t.Errorf("results[0].MatchRatio = %f, want 75.0", results[0].MatchRatio)
	}

	// engine-2: matches [A, B] = 2 blocks
	if results[1].InstanceID != "engine-2" || results[1].MatchedBlocks != 2 {
		t.Errorf("results[1] = %+v, want engine-2 with 2 blocks", results[1])
	}

	// engine-3: matches [A] = 1 block (B missing breaks chain)
	if results[2].InstanceID != "engine-3" || results[2].MatchedBlocks != 1 {
		t.Errorf("results[2] = %+v, want engine-3 with 1 block", results[2])
	}
}

func TestMatchPrefix_WithCandidates(t *testing.T) {
	idx := New()

	idx.HandleBlockStored("engine-1", []int64{1, 2, 3})
	idx.HandleBlockStored("engine-2", []int64{1, 2})
	idx.HandleBlockStored("engine-3", []int64{1})

	// Only check engine-2 and engine-3.
	results := idx.MatchPrefix([]int64{1, 2, 3}, []string{"engine-2", "engine-3"})

	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}

	if results[0].InstanceID != "engine-2" || results[0].MatchedBlocks != 2 {
		t.Errorf("results[0] = %+v, want engine-2 with 2 blocks", results[0])
	}
}

func TestMatchPrefix_EmptyHashes(t *testing.T) {
	idx := New()
	results := idx.MatchPrefix(nil, nil)
	if results != nil {
		t.Errorf("expected nil for empty hashes, got %v", results)
	}
}

func TestMatchPrefix_NoMatch(t *testing.T) {
	idx := New()
	idx.HandleBlockStored("engine-1", []int64{100, 200})

	// Query starts with hash not in engine-1.
	results := idx.MatchPrefix([]int64{999, 100, 200}, nil)
	if len(results) != 0 {
		t.Errorf("expected 0 results, got %d", len(results))
	}
}

func TestListInstances(t *testing.T) {
	idx := New()
	idx.HandleBlockStored("engine-1", []int64{1, 2, 3})
	idx.HandleBlockStored("engine-2", []int64{4, 5})

	stats := idx.ListInstances()
	if len(stats) != 2 {
		t.Fatalf("expected 2 instances, got %d", len(stats))
	}

	found := make(map[string]int)
	for _, s := range stats {
		found[s.InstanceID] = s.TotalBlocks
	}
	if found["engine-1"] != 3 || found["engine-2"] != 2 {
		t.Errorf("unexpected stats: %v", found)
	}
}

func TestConcurrentAccess(t *testing.T) {
	idx := New()
	var wg sync.WaitGroup

	// Concurrent writes.
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := "engine-" + string(rune('A'+i%5))
			idx.HandleBlockStored(id, []int64{int64(i), int64(i + 1000)})
		}(i)
	}
	wg.Wait()

	// Concurrent reads.
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			idx.MatchPrefix([]int64{int64(i), int64(i + 1000)}, nil)
			idx.ListInstances()
		}(i)
	}
	wg.Wait()
}
