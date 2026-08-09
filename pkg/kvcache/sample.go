package kvcache

import "sort"

// workerSample 是采样日志中单个 worker 的快照，便于人工核对内存结构。
type workerSample struct {
	Worker     WorkerKey
	Prefixes   int
	Sample     []prefixSample
}

type prefixSample struct {
	Hash   PrefixHash
	Parent *PrefixHash
	Media  []string
}

// sampleWorkers 返回指定模型分片下最多 maxWorkers 个 worker 的快照，
// 每个 worker 最多带 maxPrefixes 个前缀。前缀按 hash 升序取前 N 个，
// 使不同时刻打印的样本在结构上可比。
func (c *Cache) sampleWorkers(modelKey ModelKey, maxWorkers, maxPrefixes int) []workerSample {
	model, ok := c.findModel(modelKey)
	if !ok {
		return nil
	}
	var samples []workerSample
	model.lifecycleMu.RLock()
	defer model.lifecycleMu.RUnlock()
	model.workers.Range(func(key, value any) bool {
		worker := key.(WorkerKey)
		state := value.(*WorkerState)
		state.mu.RLock()
		hashes := make([]PrefixHash, 0, len(state.prefixes))
		for hash := range state.prefixes {
			hashes = append(hashes, hash)
		}
		sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })
		sample := workerSample{Worker: worker, Prefixes: len(hashes)}
		for i := 0; i < len(hashes) && i < maxPrefixes; i++ {
			prefix := state.prefixes[hashes[i]]
			media := make([]string, 0, len(prefix.Media))
			for m := range prefix.Media {
				media = append(media, m)
			}
			sort.Strings(media)
			sample.Sample = append(sample.Sample, prefixSample{
				Hash:   hashes[i],
				Parent: clonePrefixHash(prefix.ParentHash),
				Media:  media,
			})
		}
		state.mu.RUnlock()
		samples = append(samples, sample)
		return len(samples) < maxWorkers
	})
	return samples
}
