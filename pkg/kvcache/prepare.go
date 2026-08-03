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
type preparedBatch struct {
	delta StagedDelta
	patch map[PrefixHash]*PrefixNode
}

func (c *Cache) StageBatch(modelName string, worker WorkerKey, batch kvevent.KVEventBatch) (StagedDelta, error) {
	prepared, err := c.prepareBatch(modelName, worker, batch)
	return prepared.delta, err
}

// prepareBatch 同时生成 Redis delta 和最终节点 patch。调用方持有模型事务锁时，
// Redis 成功后可用 publishBatch 在很短的写锁临界区内发布 patch。
func (c *Cache) prepareBatch(modelName string, worker WorkerKey, batch kvevent.KVEventBatch) (preparedBatch, error) {
	if err := validateModelName(modelName); err != nil {
		return preparedBatch{}, err
	}
	model := c.getOrCreateModel(modelName)
	model.mu.RLock()
	if err := model.validateBatchLocked(batch); err != nil {
		model.mu.RUnlock()
		return preparedBatch{}, err
	}

	touched := make(map[PrefixHash]struct{})
	for _, event := range batch.Events {
		for _, rawHash := range event.Hashes {
			touched[PrefixHash(rawHash)] = struct{}{}
		}
	}

	stagedAt := c.now()
	before := make(map[PrefixHash]*PrefixNode, len(touched))
	temporary := &ModelCache{
		nodes:        make(map[PrefixHash]*PrefixNode, len(touched)),
		workerHashes: make(map[WorkerKey]map[PrefixHash]struct{}),
	}
	workerSet := make(map[PrefixHash]struct{})
	for hash := range touched {
		if node := model.nodes[hash]; node != nil {
			before[hash] = cloneNode(node)
			temporary.nodes[hash] = cloneNode(node)
		}
		if _, exists := model.workerHashes[worker][hash]; exists {
			workerSet[hash] = struct{}{}
		}
	}
	if len(workerSet) > 0 {
		temporary.workerHashes[worker] = workerSet
	}
	model.mu.RUnlock()

	if _, err := temporary.applyBatch(modelName, worker, batch, stagedAt); err != nil {
		return preparedBatch{}, err
	}
	patch := make(map[PrefixHash]*PrefixNode, len(touched))
	for hash := range touched {
		patch[hash] = temporary.nodes[hash]
	}
	return preparedBatch{
		delta: buildNetDelta(modelName, worker, before, temporary.nodes, touched),
		patch: patch,
	}, nil
}

// publishBatch 原子发布 prepareBatch 生成的节点最终状态。调用方必须持有该模型
// 的 mutationMu，确保 Prepare 与 Publish 之间没有同模型写事务插入。
func (c *Cache) publishBatch(modelName string, worker WorkerKey, prepared preparedBatch) {
	model := c.getOrCreateModel(modelName)
	model.mu.Lock()
	defer model.mu.Unlock()

	for hash, node := range prepared.patch {
		if node == nil {
			delete(model.nodes, hash)
			delete(model.workerHashes[worker], hash)
			continue
		}
		model.nodes[hash] = node
		if nodeHasWorker(node, worker) {
			if model.workerHashes[worker] == nil {
				model.workerHashes[worker] = make(map[PrefixHash]struct{})
			}
			model.workerHashes[worker][hash] = struct{}{}
		} else {
			delete(model.workerHashes[worker], hash)
		}
	}
	if len(model.workerHashes[worker]) == 0 {
		delete(model.workerHashes, worker)
	}
}

// applyBatch 在调用方独占 ModelCache 时应用 batch，供 Stage 的临时模型复用。
func (c *ModelCache) applyBatch(modelName string, worker WorkerKey, batch kvevent.KVEventBatch, updatedAt time.Time) (StagedDelta, error) {
	if err := c.validateBatchLocked(batch); err != nil {
		return StagedDelta{}, err
	}
	before := make(map[PrefixHash]*PrefixNode)
	touched := make(map[PrefixHash]struct{})
	for _, event := range batch.Events {
		for _, rawHash := range event.Hashes {
			hash := PrefixHash(rawHash)
			touched[hash] = struct{}{}
			if _, copied := before[hash]; !copied && c.nodes[hash] != nil {
				before[hash] = cloneNode(c.nodes[hash])
			}
		}
	}
	delta := newStagedDelta(modelName, worker)
	for _, event := range batch.Events {
		switch event.Kind {
		case kvevent.KindBlockStored:
			c.applyStoreLocked(worker, event, updatedAt, &delta)
		case kvevent.KindBlockRemoved:
			c.applyRemoveLocked(worker, event.Hashes, &delta)
		default:
			return StagedDelta{}, ErrInvalidEvent
		}
	}
	return buildNetDelta(modelName, worker, before, c.nodes, touched), nil
}

// buildNetDelta 只描述 batch 执行后相对于执行前的最终差异。
// 同一 (hash, medium) 不会同时出现在 Puts 和 Drops 中。
func buildNetDelta(
	modelName string,
	worker WorkerKey,
	before, after map[PrefixHash]*PrefixNode,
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
func (c *Cache) StageClearRank(modelName string, worker WorkerKey) (StagedDelta, error) {
	if err := validateModelName(modelName); err != nil {
		return StagedDelta{}, err
	}
	model, ok := c.findModel(modelName)
	if !ok {
		delta := newStagedDelta(modelName, worker)
		delta.Cleared = true
		return delta, nil
	}
	model.mu.RLock()
	defer model.mu.RUnlock()

	delta := newStagedDelta(modelName, worker)
	delta.Cleared = true
	hashes := make([]PrefixHash, 0, len(model.workerHashes[worker]))
	for hash := range model.workerHashes[worker] {
		hashes = append(hashes, hash)
	}
	sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })

	for _, hash := range hashes {
		node := model.nodes[hash]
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
