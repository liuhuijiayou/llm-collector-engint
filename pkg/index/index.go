// Package index provides a real-time KV cache index that tracks which
// engine instances hold which cache blocks.
package index

import (
	"sync"
)

// Observer receives notifications about index mutations.
type Observer interface {
	OnBlockStored(instanceID string, instanceBlockCount int, totalInstances int)
	OnBlockRemoved(instanceID string, instanceBlockCount int, totalInstances int)
	OnAllBlocksCleared(instanceID string, totalInstances int)
}

// BlockInfo tracks which instances hold a particular block.
type BlockInfo struct {
	Instances map[string]struct{} // set of instance IDs
}

// InstanceBlocks tracks the set of block hashes held by an instance.
type InstanceBlocks struct {
	Blocks map[int64]struct{}
}

// MatchResult represents how well an instance matches a prefix query.
type MatchResult struct {
	InstanceID    string
	MatchedBlocks int
	MatchRatio    float64 // 0-100%
}

// InstanceStats holds statistics for a single instance.
type InstanceStats struct {
	InstanceID  string
	TotalBlocks int
}

// Index is the core data structure maintaining the mapping between
// block hashes and engine instances.
type Index struct {
	mu        sync.RWMutex
	blocks    map[int64]*BlockInfo
	instances map[string]*InstanceBlocks
	observer  Observer
}

// New creates a new empty Index.
func New() *Index {
	return &Index{
		blocks:    make(map[int64]*BlockInfo),
		instances: make(map[string]*InstanceBlocks),
	}
}

// SetObserver sets an optional observer that is notified on index mutations.
func (idx *Index) SetObserver(obs Observer) {
	idx.mu.Lock()
	idx.observer = obs
	idx.mu.Unlock()
}

func (idx *Index) getOrCreateInstance(instanceID string) *InstanceBlocks {
	ib, ok := idx.instances[instanceID]
	if !ok {
		ib = &InstanceBlocks{Blocks: make(map[int64]struct{})}
		idx.instances[instanceID] = ib
	}
	return ib
}

func (idx *Index) getOrCreateBlock(hash int64) *BlockInfo {
	bi, ok := idx.blocks[hash]
	if !ok {
		bi = &BlockInfo{Instances: make(map[string]struct{})}
		idx.blocks[hash] = bi
	}
	return bi
}

// HandleBlockStored adds blocks to the index for the given instance.
func (idx *Index) HandleBlockStored(instanceID string, blockHashes []int64) {
	idx.mu.Lock()

	ib := idx.getOrCreateInstance(instanceID)
	for _, hash := range blockHashes {
		bi := idx.getOrCreateBlock(hash)
		bi.Instances[instanceID] = struct{}{}
		ib.Blocks[hash] = struct{}{}
	}
	blockCount := len(ib.Blocks)
	instanceCount := len(idx.instances)
	obs := idx.observer
	idx.mu.Unlock()

	if obs != nil {
		obs.OnBlockStored(instanceID, blockCount, instanceCount)
	}
}

// HandleBlockRemoved removes blocks from the index for the given instance.
func (idx *Index) HandleBlockRemoved(instanceID string, blockHashes []int64) {
	idx.mu.Lock()

	ib, ok := idx.instances[instanceID]
	if !ok {
		idx.mu.Unlock()
		return
	}

	for _, hash := range blockHashes {
		delete(ib.Blocks, hash)
		if bi, ok := idx.blocks[hash]; ok {
			delete(bi.Instances, instanceID)
			if len(bi.Instances) == 0 {
				delete(idx.blocks, hash)
			}
		}
	}
	blockCount := len(ib.Blocks)
	instanceCount := len(idx.instances)
	obs := idx.observer
	idx.mu.Unlock()

	if obs != nil {
		obs.OnBlockRemoved(instanceID, blockCount, instanceCount)
	}
}

// HandleAllBlocksCleared removes all blocks for the given instance.
func (idx *Index) HandleAllBlocksCleared(instanceID string) {
	idx.mu.Lock()

	ib, ok := idx.instances[instanceID]
	if !ok {
		idx.mu.Unlock()
		return
	}

	for hash := range ib.Blocks {
		if bi, ok := idx.blocks[hash]; ok {
			delete(bi.Instances, instanceID)
			if len(bi.Instances) == 0 {
				delete(idx.blocks, hash)
			}
		}
	}

	delete(idx.instances, instanceID)
	instanceCount := len(idx.instances)
	obs := idx.observer
	idx.mu.Unlock()

	if obs != nil {
		obs.OnAllBlocksCleared(instanceID, instanceCount)
	}
}

// MatchPrefix finds instances that match the longest consecutive prefix
// of the given block hash chain. If candidates is non-empty, only those
// instances are considered. Returns results sorted by matched blocks descending.
func (idx *Index) MatchPrefix(blockHashes []int64, candidates []string) []MatchResult {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(blockHashes) == 0 {
		return nil
	}

	// Determine which instances to check.
	var checkInstances []string
	if len(candidates) > 0 {
		checkInstances = candidates
	} else {
		checkInstances = make([]string, 0, len(idx.instances))
		for id := range idx.instances {
			checkInstances = append(checkInstances, id)
		}
	}

	totalBlocks := len(blockHashes)
	var results []MatchResult

	for _, instID := range checkInstances {
		ib, ok := idx.instances[instID]
		if !ok {
			continue
		}

		// Count consecutive prefix matches from the start.
		matched := 0
		for _, hash := range blockHashes {
			if _, ok := ib.Blocks[hash]; !ok {
				break
			}
			matched++
		}

		if matched > 0 {
			results = append(results, MatchResult{
				InstanceID:    instID,
				MatchedBlocks: matched,
				MatchRatio:    float64(matched) / float64(totalBlocks) * 100.0,
			})
		}
	}

	// Sort by matched blocks descending.
	sortResults(results)
	return results
}

// sortResults sorts match results by MatchedBlocks descending.
func sortResults(results []MatchResult) {
	// Simple insertion sort — typically small number of instances.
	for i := 1; i < len(results); i++ {
		for j := i; j > 0 && results[j].MatchedBlocks > results[j-1].MatchedBlocks; j-- {
			results[j], results[j-1] = results[j-1], results[j]
		}
	}
}

// GetInstanceStats returns stats for the given instance.
func (idx *Index) GetInstanceStats(instanceID string) *InstanceStats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	ib, ok := idx.instances[instanceID]
	if !ok {
		return nil
	}

	return &InstanceStats{
		InstanceID:  instanceID,
		TotalBlocks: len(ib.Blocks),
	}
}

// ListInstances returns stats for all tracked instances.
func (idx *Index) ListInstances() []InstanceStats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	stats := make([]InstanceStats, 0, len(idx.instances))
	for id, ib := range idx.instances {
		stats = append(stats, InstanceStats{
			InstanceID:  id,
			TotalBlocks: len(ib.Blocks),
		})
	}
	return stats
}
