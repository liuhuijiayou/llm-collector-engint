package kvcache

import "fmt"

// Restore 保留旧的节点/反向索引签名以兼容 kvrecover。内部会把已校验的共享
// PrefixNode 展开为 Worker 私有状态。新周期 checkpoint 使用 RestoreFullSnapshot。
func (c *Cache) Restore(modelName string, nodes map[PrefixHash]*PrefixNode, workerHashes map[WorkerKey]map[PrefixHash]struct{}) error {
	if err := validateModelName(modelName); err != nil {
		return err
	}
	if err := validateSnapshot(nodes, workerHashes); err != nil {
		return err
	}
	workers := workersFromLegacyIndexes(nodes)
	return c.restoreModelWorkers(ModelKey{ModelName: modelName, Role: ScheduleRoleUnspecified}, workers)
}

func (c *Cache) restoreModelWorkers(key ModelKey, workers map[WorkerKey]*WorkerState) error {
	if err := validateModelName(key.ModelName); err != nil {
		return err
	}
	model := c.getOrCreateModel(key)
	model.lifecycleMu.Lock()
	defer model.lifecycleMu.Unlock()
	if !model.emptyUnlocked() {
		return fmt.Errorf("kvcache: Restore requires an empty cache")
	}
	for worker, state := range workers {
		if state == nil || len(state.prefixes) == 0 {
			return fmt.Errorf("kvcache: snapshot worker %+v has empty state", worker)
		}
		model.workers.Store(worker, cloneWorkerState(state))
	}
	return nil
}

func workersFromLegacyIndexes(nodes map[PrefixHash]*PrefixNode) map[WorkerKey]*WorkerState {
	workers := make(map[WorkerKey]*WorkerState)
	for hash, node := range nodes {
		for placementKey, placement := range node.Placements {
			state := workers[placementKey.Worker]
			if state == nil {
				state = newWorkerState()
				workers[placementKey.Worker] = state
			}
			prefix := state.prefixes[hash]
			if prefix == nil {
				prefix = &WorkerPrefix{ParentHash: clonePrefixHash(node.ParentHash), Media: make(map[string]struct{})}
				state.prefixes[hash] = prefix
			}
			prefix.Media[placementKey.Medium] = struct{}{}
			if placement.UpdatedAt.After(prefix.UpdatedAt) {
				prefix.UpdatedAt = placement.UpdatedAt
			}
		}
	}
	return workers
}

func cloneWorkerState(state *WorkerState) *WorkerState {
	cloned := newWorkerState()
	for hash, prefix := range state.prefixes {
		cloned.prefixes[hash] = cloneWorkerPrefix(prefix)
	}
	return cloned
}

func (c *ModelCache) emptyUnlocked() bool {
	empty := true
	c.workers.Range(func(_, value any) bool {
		state := value.(*WorkerState)
		state.mu.RLock()
		hasPrefixes := len(state.prefixes) != 0
		state.mu.RUnlock()
		if hasPrefixes {
			empty = false
			return false
		}
		return true
	})
	return empty
}

// validateSnapshot 校验旧节点/反向索引格式的两条索引不变量。
func validateSnapshot(nodes map[PrefixHash]*PrefixNode, workerHashes map[WorkerKey]map[PrefixHash]struct{}) error {
	for hash, node := range nodes {
		if node == nil {
			return fmt.Errorf("kvcache: snapshot node %d is nil", hash)
		}
		if len(node.Placements) == 0 {
			return fmt.Errorf("kvcache: snapshot node %d has no placements", hash)
		}
		for key := range node.Placements {
			if _, exists := workerHashes[key.Worker][hash]; !exists {
				return fmt.Errorf("kvcache: snapshot node %d placement %+v missing reverse index", hash, key.Worker)
			}
		}
	}
	for worker, hashes := range workerHashes {
		if len(hashes) == 0 {
			return fmt.Errorf("kvcache: snapshot worker %+v has empty hash set", worker)
		}
		for hash := range hashes {
			node := nodes[hash]
			if node == nil {
				return fmt.Errorf("kvcache: snapshot worker %+v references missing node %d", worker, hash)
			}
			if !nodeHasWorker(node, worker) {
				return fmt.Errorf("kvcache: snapshot node %d has no placement for worker %+v", hash, worker)
			}
		}
	}
	return nil
}

func nodeHasWorker(node *PrefixNode, worker WorkerKey) bool {
	for key := range node.Placements {
		if key.Worker == worker {
			return true
		}
	}
	return false
}

// Snapshot 聚合 Worker 私有状态为旧节点/反向索引格式，供兼容测试与诊断使用。
// 跨 Worker ParentHash 差异无法由旧格式表达；规范持久化请使用 FullSnapshot v2。
func (c *Cache) Snapshot(modelName string) (map[PrefixHash]*PrefixNode, map[WorkerKey]map[PrefixHash]struct{}) {
	key := ModelKey{ModelName: modelName, Role: ScheduleRoleUnspecified}
	model, ok := c.findModel(key)
	if !ok {
		return map[PrefixHash]*PrefixNode{}, map[WorkerKey]map[PrefixHash]struct{}{}
	}
	model.lifecycleMu.RLock()
	defer model.lifecycleMu.RUnlock()
	nodes := make(map[PrefixHash]*PrefixNode)
	workerHashes := make(map[WorkerKey]map[PrefixHash]struct{})
	model.workers.Range(func(workerKey, value any) bool {
		worker := workerKey.(WorkerKey)
		state := value.(*WorkerState)
		state.mu.RLock()
		for hash, prefix := range state.prefixes {
			node := nodes[hash]
			if node == nil {
				node = &PrefixNode{Hash: hash, ParentHash: clonePrefixHash(prefix.ParentHash), Placements: make(map[PlacementKey]Placement)}
				nodes[hash] = node
			}
			for medium := range prefix.Media {
				key := PlacementKey{Worker: worker, Medium: medium}
				node.Placements[key] = Placement{Key: key, UpdatedAt: prefix.UpdatedAt}
			}
			if workerHashes[worker] == nil {
				workerHashes[worker] = make(map[PrefixHash]struct{})
			}
			workerHashes[worker][hash] = struct{}{}
		}
		state.mu.RUnlock()
		return true
	})
	return nodes, workerHashes
}
