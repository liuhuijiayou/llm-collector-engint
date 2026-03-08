// Package hasher implements SHA256 chain hashing compatible with SGLang's
// KV cache block hash computation.
package hasher

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
)

// HashBlock computes the SHA256 hash of a block of token IDs, optionally
// chained with a prior block's hash. Returns the hex-encoded hash string.
// This is compatible with SGLang's get_hash_str function.
func HashBlock(tokenIDs []int, priorHash string) (string, error) {
	h := sha256.New()

	if priorHash != "" {
		prior, err := hex.DecodeString(priorHash)
		if err != nil {
			return "", fmt.Errorf("decode prior hash: %w", err)
		}
		h.Write(prior)
	}

	var buf [4]byte
	for _, t := range tokenIDs {
		binary.LittleEndian.PutUint32(buf[:], uint32(t))
		h.Write(buf[:])
	}

	return hex.EncodeToString(h.Sum(nil)), nil
}

// HashToInt64 converts a hex hash string to a signed int64, matching
// SGLang's hash_str_to_int64 function. It takes the first 16 hex characters
// (8 bytes), interprets them as a uint64, and converts to signed int64.
func HashToInt64(hexStr string) (int64, error) {
	if len(hexStr) < 16 {
		return 0, fmt.Errorf("hex string too short: need at least 16 chars, got %d", len(hexStr))
	}

	b, err := hex.DecodeString(hexStr[:16])
	if err != nil {
		return 0, fmt.Errorf("decode hex: %w", err)
	}

	uint64Val := binary.BigEndian.Uint64(b)

	if uint64Val >= math.MaxInt64+1 {
		return int64(uint64Val), nil // Go handles the overflow correctly
	}
	return int64(uint64Val), nil
}

// ComputeBlockHashes computes the chain of block hashes for a token sequence,
// splitting into blocks of blockSize tokens. Returns a slice of int64 hashes.
func ComputeBlockHashes(tokenIDs []int, blockSize int) ([]int64, error) {
	if blockSize <= 0 {
		return nil, fmt.Errorf("block size must be positive, got %d", blockSize)
	}

	nBlocks := len(tokenIDs) / blockSize
	if nBlocks == 0 {
		return nil, nil
	}

	hashes := make([]int64, 0, nBlocks)
	var priorHash string

	for i := 0; i < nBlocks; i++ {
		start := i * blockSize
		end := start + blockSize
		blockTokens := tokenIDs[start:end]

		hexHash, err := HashBlock(blockTokens, priorHash)
		if err != nil {
			return nil, fmt.Errorf("hash block %d: %w", i, err)
		}

		int64Hash, err := HashToInt64(hexHash)
		if err != nil {
			return nil, fmt.Errorf("convert hash block %d: %w", i, err)
		}

		hashes = append(hashes, int64Hash)
		priorHash = hexHash
	}

	return hashes, nil
}
