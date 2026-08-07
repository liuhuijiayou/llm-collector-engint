package kvcache

import "sort"

// buildNetDelta 只描述 batch 执行后相对于执行前的最终差异。
// 同一 (hash, medium) 不会同时出现在 Puts 和 Drops 中。
func buildNetDelta(
	modelName string,
	worker WorkerKey,
	before map[PrefixHash]*PrefixNode,
	after func(PrefixHash) *PrefixNode,
	touched map[PrefixHash]struct{},
) StagedDelta {
	delta := newStagedDelta(modelName, worker)
	hashes := make([]PrefixHash, 0, len(touched))
	for hash := range touched {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })

	for _, hash := range hashes {
		beforePlacements := placementsForWorker(before[hash], worker)
		afterNode := after(hash)
		afterPlacements := placementsForWorker(afterNode, worker)

		dropped := make([]string, 0, len(beforePlacements))
		for medium := range beforePlacements {
			if _, exists := afterPlacements[medium]; !exists {
				dropped = append(dropped, medium)
			}
		}
		sort.Strings(dropped)
		delta.addDrop(hash, dropped, len(dropped) > 0 && afterNode == nil)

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
			delta.addPut(hash, afterNode.ParentHash, medium, placement.UpdatedAt)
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
