package kvcache

import (
	"sort"
	"time"
)

// longestPrefixMatch 用二分查找返回 hashes 的最长连续前缀命中数，以及最后命中
// 节点上的介质副本。假设前缀属性成立：hashes[i] 存在则 hashes[0..i-1] 也存在。
func longestPrefixMatch(state *WorkerState, hashes []PrefixHash) (int, []string) {
	state.mu.RLock()
	defer state.mu.RUnlock()
	lo, hi, result := 0, len(hashes)-1, 0
	for lo <= hi {
		mid := (lo + hi) / 2
		if _, exists := state.prefixes[hashes[mid]]; exists {
			result = mid + 1
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	if result == 0 {
		return 0, nil
	}
	state.touch(time.Now())
	return result, sortedMedia(state.prefixes[hashes[result-1]].Media)
}

// MatchPrefix 返回每个 worker/rank 对请求累计 PrefixHash 序列的最长连续命中。
func (c *Cache) MatchPrefix(modelName string, hashes []PrefixHash) PrefixMatchResult {
	if len(hashes) == 0 {
		return PrefixMatchResult{}
	}
	key := ModelKey{ModelName: modelName, Role: ScheduleRoleUnspecified}
	model, ok := c.findModel(key)
	if !ok {
		return PrefixMatchResult{}
	}
	model.lifecycleMu.RLock()
	defer model.lifecycleMu.RUnlock()

	var matches []WorkerPrefixMatch
	model.workers.Range(func(k, v any) bool {
		workerKey := k.(WorkerKey)
		state := v.(*WorkerState)
		matched, media := longestPrefixMatch(state, hashes)
		if matched == 0 {
			return true
		}
		matches = append(matches, WorkerPrefixMatch{
			Worker:        workerKey,
			MatchedBlocks: matched,
			Media:         media,
		})
		return true
	})

	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Worker.PodIP != matches[j].Worker.PodIP {
			return matches[i].Worker.PodIP < matches[j].Worker.PodIP
		}
		return matches[i].Worker.RankID < matches[j].Worker.RankID
	})
	return PrefixMatchResult{Matches: matches}
}
