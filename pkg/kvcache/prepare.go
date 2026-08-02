package kvcache

import (
	"sort"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

// StageBatch 在不修改正式 Cache 的前提下计算 batch 的完整 Redis delta。
//
// 它只复制本 batch 触及的节点到临时 Cache，再复用 ApplyBatch 按原始
// EventIndex 执行。返回的 delta 由执行前后状态做差分得到，而不是累积中间
// Put/Drop；因此 Remove→Store 与 Store→Remove 都会保留正确的最终语义。
// Service 会串行执行 Stage → Flush → Apply，因此正式 Cache
// 在 Stage 和最终 Apply 之间不会被其他 Kafka 消息改变。
func (c *Cache) StageBatch(worker WorkerKey, batch kvevent.KVEventBatch) (StagedDelta, error) {
	c.mu.RLock()
	if err := c.validateBatchLocked(batch); err != nil {
		c.mu.RUnlock()
		return StagedDelta{}, err
	}

	touched := make(map[PrefixHash]struct{})
	for _, event := range batch.Events {
		for _, rawHash := range event.Hashes {
			touched[PrefixHash(rawHash)] = struct{}{}
		}
	}

	stagedAt := c.now()
	before := make(map[PrefixHash]*PrefixNode, len(touched))
	temporary := &Cache{
		nodes:        make(map[PrefixHash]*PrefixNode, len(touched)),
		workerHashes: make(map[WorkerKey]map[PrefixHash]struct{}),
		now:          func() time.Time { return stagedAt },
	}
	workerSet := make(map[PrefixHash]struct{})
	for hash := range touched {
		if node := c.nodes[hash]; node != nil {
			before[hash] = cloneNode(node)
			temporary.nodes[hash] = cloneNode(node)
		}
		if _, exists := c.workerHashes[worker][hash]; exists {
			workerSet[hash] = struct{}{}
		}
	}
	if len(workerSet) > 0 {
		temporary.workerHashes[worker] = workerSet
	}
	c.mu.RUnlock()

	if _, err := temporary.ApplyBatch(worker, batch); err != nil {
		return StagedDelta{}, err
	}
	return buildNetDelta(worker, before, temporary.nodes, touched), nil
}

// buildNetDelta 只描述 batch 执行后相对于执行前的最终差异。
// 同一 (hash, medium) 不会同时出现在 Puts 和 Drops 中。
func buildNetDelta(
	worker WorkerKey,
	before, after map[PrefixHash]*PrefixNode,
	touched map[PrefixHash]struct{},
) StagedDelta {
	delta := newStagedDelta(worker)
	hashes := make([]PrefixHash, 0, len(touched))
	for hash := range touched {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })

	for _, hash := range hashes {
		beforePlacements := placementsForWorker(before[hash], worker)
		afterPlacements := placementsForWorker(after[hash], worker)

		dropped := make([]string, 0, len(beforePlacements))
		for medium := range beforePlacements {
			if _, exists := afterPlacements[medium]; !exists {
				dropped = append(dropped, medium)
			}
		}
		sort.Strings(dropped)
		delta.addDrop(hash, dropped, len(dropped) > 0 && after[hash] == nil)

		media := make([]string, 0, len(afterPlacements))
		for medium := range afterPlacements {
			media = append(media, medium)
		}
		sort.Strings(media)
		for _, medium := range media {
			placement := afterPlacements[medium]
			previous, existed := beforePlacements[medium]
			if existed && previous.UpdatedAt.Equal(placement.UpdatedAt) {
				continue
			}
			delta.addPut(hash, after[hash].ParentHash, medium, placement.UpdatedAt)
		}
	}
	return delta
}

func placementsForWorker(node *PrefixNode, worker WorkerKey) map[string]Placement {
	placements := make(map[string]Placement)
	if node == nil {
		return placements
	}
	for key, placement := range node.Placements {
		if key.Worker == worker {
			placements[key.Medium] = placement
		}
	}
	return placements
}

// StageClearRank 计算 ClearRank 的完整删除 delta，但不修改正式 Cache。
func (c *Cache) StageClearRank(worker WorkerKey) (StagedDelta, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	delta := newStagedDelta(worker)
	delta.Cleared = true
	hashes := make([]PrefixHash, 0, len(c.workerHashes[worker]))
	for hash := range c.workerHashes[worker] {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })

	for _, hash := range hashes {
		node := c.nodes[hash]
		if node == nil {
			continue
		}
		var media []string
		for key := range node.Placements {
			if key.Worker == worker {
				media = append(media, key.Medium)
			}
		}
		sort.Strings(media)
		delta.addDrop(hash, media, len(media) == len(node.Placements))
	}
	return delta, nil
}

func cloneNode(node *PrefixNode) *PrefixNode {
	placements := make(map[PlacementKey]Placement, len(node.Placements))
	for key, placement := range node.Placements {
		placements[key] = placement
	}
	return &PrefixNode{
		Hash:       node.Hash,
		ParentHash: clonePrefixHash(node.ParentHash),
		Placements: placements,
	}
}
