package integration

import (
	"testing"

	"go.zoe.im/lucario/pkg/hasher"
	"go.zoe.im/lucario/pkg/index"
)

func TestFullPipeline(t *testing.T) {
	idx := index.New()

	// Compute block hashes for different token sequences (block_size=4)
	// Prefix A,B shared: tokens [1,2,3,4, 5,6,7,8]
	// Sequence 1: [1,2,3,4, 5,6,7,8, 9,10,11,12, 13,14,15,16]  → blocks A,B,C,D
	// Sequence 2: [1,2,3,4, 5,6,7,8, 20,21,22,23, 24,25,26,27] → blocks A,B,E,F
	// Sequence 3: [1,2,3,4, 5,6,7,8, 9,10,11,12]                → blocks A,B,C

	seq1 := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	seq2 := []int{1, 2, 3, 4, 5, 6, 7, 8, 20, 21, 22, 23, 24, 25, 26, 27}
	seq3 := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}

	hashes1, err := hasher.ComputeBlockHashes(seq1, 4)
	if err != nil {
		t.Fatal(err)
	}
	hashes2, err := hasher.ComputeBlockHashes(seq2, 4)
	if err != nil {
		t.Fatal(err)
	}
	hashes3, err := hasher.ComputeBlockHashes(seq3, 4)
	if err != nil {
		t.Fatal(err)
	}

	// Verify shared prefix: first 2 block hashes should be the same
	if hashes1[0] != hashes2[0] || hashes1[1] != hashes2[1] {
		t.Fatal("sequences with same prefix should have same prefix hashes")
	}
	if hashes1[0] != hashes3[0] || hashes1[1] != hashes3[1] {
		t.Fatal("sequences with same prefix should have same prefix hashes")
	}
	// Block C should match between seq1 and seq3
	if hashes1[2] != hashes3[2] {
		t.Fatal("block C should match between seq1 and seq3")
	}
	// Block C should differ between seq1 and seq2
	if hashes1[2] == hashes2[2] {
		t.Fatal("block C should differ between seq1 and seq2 (different tokens)")
	}

	// Step 1: Store blocks
	idx.HandleBlockStored("instance-1", hashes1) // A,B,C,D
	idx.HandleBlockStored("instance-2", hashes2) // A,B,E,F
	idx.HandleBlockStored("instance-3", hashes3) // A,B,C

	// Step 2: Query with hash chain [A,B,C,D,G] — use seq1 hashes + a fake block
	queryHashes := append(hashes1, 999999)

	results := idx.MatchPrefix(queryHashes, nil)
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}
	// instance-1 matches 4 (A,B,C,D), instance-3 matches 3 (A,B,C), instance-2 matches 2 (A,B)
	assertMatch(t, results[0], "instance-1", 4)
	assertMatch(t, results[1], "instance-3", 3)
	assertMatch(t, results[2], "instance-2", 2)

	// Step 3: Remove block D from instance-1
	idx.HandleBlockRemoved("instance-1", []int64{hashes1[3]})

	results = idx.MatchPrefix(queryHashes, nil)
	// instance-1 now matches 3 (A,B,C), instance-3 matches 3 (A,B,C), instance-2 matches 2 (A,B)
	if len(results) != 3 {
		t.Fatalf("expected 3 results after remove, got %d", len(results))
	}
	if results[0].MatchedBlocks != 3 {
		t.Errorf("after removing D, top match should be 3, got %d", results[0].MatchedBlocks)
	}
	assertMatch(t, results[2], "instance-2", 2)

	// Step 4: Clear all blocks for instance-2
	idx.HandleAllBlocksCleared("instance-2")

	results = idx.MatchPrefix(queryHashes, nil)
	if len(results) != 2 {
		t.Fatalf("expected 2 results after clear, got %d", len(results))
	}
	for _, r := range results {
		if r.InstanceID == "instance-2" {
			t.Error("instance-2 should not appear after AllBlocksCleared")
		}
	}
}

func TestMatchPrefixWithCandidates(t *testing.T) {
	idx := index.New()

	hashes, err := hasher.ComputeBlockHashes([]int{1, 2, 3, 4, 5, 6, 7, 8}, 4)
	if err != nil {
		t.Fatal(err)
	}

	idx.HandleBlockStored("inst-a", hashes)
	idx.HandleBlockStored("inst-b", hashes)
	idx.HandleBlockStored("inst-c", hashes[:1]) // only first block

	// Query with candidate filter
	results := idx.MatchPrefix(hashes, []string{"inst-a", "inst-c"})
	if len(results) != 2 {
		t.Fatalf("expected 2 results with candidates filter, got %d", len(results))
	}
	// inst-b should not appear
	for _, r := range results {
		if r.InstanceID == "inst-b" {
			t.Error("inst-b should not appear when not in candidates")
		}
	}
}

func assertMatch(t *testing.T, result index.MatchResult, expectedID string, expectedBlocks int) {
	t.Helper()
	if result.InstanceID != expectedID {
		t.Errorf("expected instance %s, got %s", expectedID, result.InstanceID)
	}
	if result.MatchedBlocks != expectedBlocks {
		t.Errorf("expected %d matched blocks for %s, got %d", expectedBlocks, expectedID, result.MatchedBlocks)
	}
}
