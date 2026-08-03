package kvcache

import "sort"

// MatchPrefix 返回每个 worker 从 hashes[0] 开始的最长连续匹配长度。
// 查询持有读锁，因此只能看到完整 batch 应用前或应用后的状态。
func (c *Cache) MatchPrefix(modelName string, hashes []PrefixHash) PrefixMatchResult {
	if len(hashes) == 0 {
		return PrefixMatchResult{}
	}

	model, ok := c.findModel(modelName)
	if !ok {
		return PrefixMatchResult{}
	}
	model.mu.RLock()
	result := model.matchPrefixLocked(hashes)
	model.mu.RUnlock()

	for index := range result.Matches {
		sort.Strings(result.Matches[index].Media)
	}
	sort.Slice(result.Matches, func(i, j int) bool {
		left, right := result.Matches[i].Worker, result.Matches[j].Worker
		if left.InstanceName != right.InstanceName {
			return left.InstanceName < right.InstanceName
		}
		return left.AttnDPRank < right.AttnDPRank
	})
	return result
}

// matchPrefixLocked 只读取模型索引并返回完全独立的结果；排序等纯结果处理在
// 释放读锁后完成，以缩短写入等待时间。
func (c *ModelCache) matchPrefixLocked(hashes []PrefixHash) PrefixMatchResult {
	first := c.nodes[hashes[0]]
	if first == nil {
		return PrefixMatchResult{}
	}

	candidates := placementsByWorker(first)
	if len(candidates) == 0 {
		return PrefixMatchResult{}
	}

	matches := make(map[WorkerKey]WorkerPrefixMatch, len(candidates))
	for worker, media := range candidates {
		matches[worker] = WorkerPrefixMatch{
			Worker:        worker,
			MatchedBlocks: 1,
			Media:         cloneStrings(media),
		}
	}

	for index := 1; index < len(hashes) && len(candidates) > 0; index++ {
		node := c.nodes[hashes[index]]
		// Parent 不连续表示请求或索引链在这里断开，所有候选都停止。
		if node == nil || node.ParentHash == nil || *node.ParentHash != hashes[index-1] {
			break
		}

		current := placementsByWorker(node)
		for worker := range candidates {
			media, exists := current[worker]
			if !exists {
				delete(candidates, worker)
				continue
			}
			candidates[worker] = media
			matches[worker] = WorkerPrefixMatch{
				Worker:        worker,
				MatchedBlocks: index + 1,
				Media:         cloneStrings(media),
			}
		}
	}

	result := PrefixMatchResult{Matches: make([]WorkerPrefixMatch, 0, len(matches))}
	for _, match := range matches {
		result.Matches = append(result.Matches, match)
	}
	return result
}

func placementsByWorker(node *PrefixNode) map[WorkerKey][]string {
	mediaSets := make(map[WorkerKey]map[string]struct{})
	for key := range node.Placements {
		if mediaSets[key.Worker] == nil {
			mediaSets[key.Worker] = make(map[string]struct{})
		}
		mediaSets[key.Worker][key.Medium] = struct{}{}
	}

	result := make(map[WorkerKey][]string, len(mediaSets))
	for worker, mediaSet := range mediaSets {
		media := make([]string, 0, len(mediaSet))
		for value := range mediaSet {
			media = append(media, value)
		}
		result[worker] = media
	}
	return result
}

func cloneStrings(values []string) []string {
	return append([]string(nil), values...)
}
