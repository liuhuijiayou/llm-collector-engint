package integration

import (
	"math/rand"
	"sync"
	"testing"

	"go.zoe.im/lucario/pkg/index"
)

func TestConcurrentAccess(t *testing.T) {
	idx := index.New()
	const (
		numInstances  = 10
		numBlocks     = 100
		numGoroutines = 20
		numOps        = 1000
	)

	instanceIDs := make([]string, numInstances)
	for i := range instanceIDs {
		instanceIDs[i] = "instance-" + string(rune('a'+i))
	}

	// Pre-generate some block hashes
	allHashes := make([]int64, numBlocks)
	for i := range allHashes {
		allHashes[i] = int64(i * 7919) // prime-based spread
	}

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for g := 0; g < numGoroutines; g++ {
		go func(goroutineID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(goroutineID)))

			for op := 0; op < numOps; op++ {
				instIdx := rng.Intn(numInstances)
				instID := instanceIDs[instIdx]

				switch rng.Intn(5) {
				case 0: // BlockStored
					start := rng.Intn(numBlocks - 5)
					hashes := allHashes[start : start+5]
					idx.HandleBlockStored(instID, hashes)

				case 1: // BlockRemoved
					start := rng.Intn(numBlocks - 3)
					hashes := allHashes[start : start+3]
					idx.HandleBlockRemoved(instID, hashes)

				case 2: // MatchPrefix
					start := rng.Intn(numBlocks - 10)
					hashes := allHashes[start : start+10]
					idx.MatchPrefix(hashes, nil)

				case 3: // MatchPrefix with candidates
					start := rng.Intn(numBlocks - 5)
					hashes := allHashes[start : start+5]
					candidates := []string{instanceIDs[rng.Intn(numInstances)], instanceIDs[rng.Intn(numInstances)]}
					idx.MatchPrefix(hashes, candidates)

				case 4: // AllBlocksCleared (less frequent)
					if rng.Intn(10) == 0 {
						idx.HandleAllBlocksCleared(instID)
					}
				}
			}
		}(g)
	}

	wg.Wait()

	// If we get here without panicking or deadlocking, the test passes.
	// With -race flag, any data races will be detected.
	stats := idx.ListInstances()
	t.Logf("After concurrent stress test: %d instances tracked", len(stats))
}

func TestConcurrentStoreAndQuery(t *testing.T) {
	idx := index.New()

	// One writer, many readers — common pattern
	hashes := []int64{100, 200, 300, 400, 500}

	var wg sync.WaitGroup

	// Writer goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			idx.HandleBlockStored("writer-inst", hashes[:i%5+1])
			idx.HandleBlockRemoved("writer-inst", hashes[i%3:i%3+1])
		}
	}()

	// Reader goroutines
	for r := 0; r < 10; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				idx.MatchPrefix(hashes, nil)
				idx.GetInstanceStats("writer-inst")
				idx.ListInstances()
			}
		}()
	}

	wg.Wait()
}
