package integration

import (
	"testing"

	"go.zoe.im/lucario/pkg/hasher"
)

func TestHasherChainProperties(t *testing.T) {
	blockSize := 16

	// Generate a long sequence
	seq := make([]int, 128)
	for i := range seq {
		seq[i] = i + 1
	}

	hashes, err := hasher.ComputeBlockHashes(seq, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	if len(hashes) != 8 { // 128 / 16 = 8 blocks
		t.Fatalf("expected 8 blocks, got %d", len(hashes))
	}

	// Property 1: Determinism — same input, same output
	hashes2, err := hasher.ComputeBlockHashes(seq, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	for i := range hashes {
		if hashes[i] != hashes2[i] {
			t.Errorf("hash[%d] not deterministic: %d vs %d", i, hashes[i], hashes2[i])
		}
	}

	// Property 2: Same prefix → same prefix hashes
	seqExtended := make([]int, 144) // 128 + 16 extra tokens
	copy(seqExtended, seq)
	for i := 128; i < 144; i++ {
		seqExtended[i] = i + 1000
	}
	hashesExtended, err := hasher.ComputeBlockHashes(seqExtended, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	if len(hashesExtended) != 9 {
		t.Fatalf("expected 9 blocks, got %d", len(hashesExtended))
	}
	for i := 0; i < 8; i++ {
		if hashes[i] != hashesExtended[i] {
			t.Errorf("prefix hash[%d] mismatch: %d vs %d", i, hashes[i], hashesExtended[i])
		}
	}

	// Property 3: Different suffix → different suffix hashes
	seqAlt := make([]int, 128)
	copy(seqAlt, seq)
	seqAlt[127] = 9999 // change last token
	hashesAlt, err := hasher.ComputeBlockHashes(seqAlt, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	// First 7 blocks should match (tokens 0-111 unchanged)
	for i := 0; i < 7; i++ {
		if hashes[i] != hashesAlt[i] {
			t.Errorf("prefix hash[%d] should match: %d vs %d", i, hashes[i], hashesAlt[i])
		}
	}
	// Last block should differ
	if hashes[7] == hashesAlt[7] {
		t.Error("last block hash should differ when last token changes")
	}

	// Property 4: Chain dependency — changing an early block affects all subsequent hashes
	seqEarly := make([]int, 128)
	copy(seqEarly, seq)
	seqEarly[0] = 9999 // change first token
	hashesEarly, err := hasher.ComputeBlockHashes(seqEarly, blockSize)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if hashes[i] == hashesEarly[i] {
			t.Errorf("hash[%d] should differ when first token changes (chain dependency)", i)
		}
	}
}

func TestHasherBlockSizes(t *testing.T) {
	tokens := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}

	// Different block sizes should produce different hash chains
	h4, _ := hasher.ComputeBlockHashes(tokens, 4)
	h6, _ := hasher.ComputeBlockHashes(tokens, 6)
	h12, _ := hasher.ComputeBlockHashes(tokens, 12)

	if len(h4) != 3 { // 12/4 = 3
		t.Errorf("block_size=4: expected 3 blocks, got %d", len(h4))
	}
	if len(h6) != 2 { // 12/6 = 2
		t.Errorf("block_size=6: expected 2 blocks, got %d", len(h6))
	}
	if len(h12) != 1 { // 12/12 = 1
		t.Errorf("block_size=12: expected 1 block, got %d", len(h12))
	}

	// First block with different sizes should have different hashes
	// (different token groupings)
	if h4[0] == h6[0] {
		t.Error("different block sizes should produce different first-block hashes")
	}
}
