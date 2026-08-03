package kvcache

import "fmt"

// Restore 用 Layer F 从 Redis snapshot 加载的数据重建内存索引。
//
// 它只允许在 Cache 为空时调用（即进程启动、尚未消费任何 Kafka 事件时），
// 以避免与正在进行的 Apply 竞争或产生半覆盖状态。
//
// 传入数据必须已通过 Layer F 的一致性校验：本方法只做不变量的最终防线检查，
// 不负责自愈。校验失败返回错误，由调用方决定是 crash 还是降级。
func (c *Cache) Restore(modelName string, nodes map[PrefixHash]*PrefixNode, workerHashes map[WorkerKey]map[PrefixHash]struct{}) error {
	if err := validateModelName(modelName); err != nil {
		return err
	}
	model := c.getOrCreateModel(modelName)
	model.mu.Lock()
	defer model.mu.Unlock()

	if len(model.nodes) != 0 || len(model.workerHashes) != 0 {
		return fmt.Errorf("kvcache: Restore requires an empty cache")
	}
	if err := validateSnapshot(nodes, workerHashes); err != nil {
		return err
	}

	model.nodes = make(map[PrefixHash]*PrefixNode, len(nodes))
	for hash, node := range nodes {
		placements := make(map[PlacementKey]Placement, len(node.Placements))
		for key, placement := range node.Placements {
			placements[key] = placement
		}
		model.nodes[hash] = &PrefixNode{
			Hash:       hash,
			ParentHash: clonePrefixHash(node.ParentHash),
			Placements: placements,
		}
	}

	model.workerHashes = make(map[WorkerKey]map[PrefixHash]struct{}, len(workerHashes))
	for worker, hashes := range workerHashes {
		copied := make(map[PrefixHash]struct{}, len(hashes))
		for hash := range hashes {
			copied[hash] = struct{}{}
		}
		model.workerHashes[worker] = copied
	}
	return nil
}

// validateSnapshot 校验 Layer D 文档 §6.3 的两条索引不变量。
func validateSnapshot(nodes map[PrefixHash]*PrefixNode, workerHashes map[WorkerKey]map[PrefixHash]struct{}) error {
	for hash, node := range nodes {
		if node == nil {
			return fmt.Errorf("kvcache: snapshot node %d is nil", hash)
		}
		// 不变量：PrefixNode 存在 ⇒ Placements 非空。
		if len(node.Placements) == 0 {
			return fmt.Errorf("kvcache: snapshot node %d has no placements", hash)
		}
		// 不变量：正向索引中的 worker 必须出现在反向索引中。
		for key := range node.Placements {
			if _, exists := workerHashes[key.Worker][hash]; !exists {
				return fmt.Errorf("kvcache: snapshot node %d placement %+v missing reverse index", hash, key.Worker)
			}
		}
	}

	// 不变量：反向索引中的每个 hash 都必须在正向索引中有该 worker 的 placement。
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

// Snapshot 返回内存索引的深拷贝，供 Layer F 的往返测试与运维诊断使用。
func (c *Cache) Snapshot(modelName string) (map[PrefixHash]*PrefixNode, map[WorkerKey]map[PrefixHash]struct{}) {
	model, ok := c.findModel(modelName)
	if !ok {
		return map[PrefixHash]*PrefixNode{}, map[WorkerKey]map[PrefixHash]struct{}{}
	}
	model.mu.RLock()
	defer model.mu.RUnlock()

	nodes := make(map[PrefixHash]*PrefixNode, len(model.nodes))
	for hash, node := range model.nodes {
		placements := make(map[PlacementKey]Placement, len(node.Placements))
		for key, placement := range node.Placements {
			placements[key] = placement
		}
		nodes[hash] = &PrefixNode{
			Hash:       hash,
			ParentHash: clonePrefixHash(node.ParentHash),
			Placements: placements,
		}
	}

	workerHashes := make(map[WorkerKey]map[PrefixHash]struct{}, len(model.workerHashes))
	for worker, hashes := range model.workerHashes {
		copied := make(map[PrefixHash]struct{}, len(hashes))
		for hash := range hashes {
			copied[hash] = struct{}{}
		}
		workerHashes[worker] = copied
	}
	return nodes, workerHashes
}
