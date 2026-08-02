package kvrecover

import (
	"fmt"
	"log/slog"
	"strconv"
	"sync"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
)

// 不一致类型。首版策略是「发现即报告 + 修正内存，不写回 Redis」，
// 保留 Redis 侧的 evidence 便于事后分析；这些偏差在 Kafka 重放阶段会被
// 后续事件覆盖，最终收敛到正确状态。
const (
	// KindMissingReverse：节点上有某 worker 的 placement，但反向索引里没有该 hash。
	KindMissingReverse = "missing_reverse"
	// KindDanglingReverse：反向索引含某 hash，但节点不存在或不含该 worker 的 placement。
	KindDanglingReverse = "dangling_reverse"
	// KindOrphanNode：节点存在但没有任何 placement（只剩元数据字段）。
	KindOrphanNode = "orphan_node"
	// KindDanglingParent：节点的 parent 指向一个不在 snapshot 中的 hash。
	KindDanglingParent = "dangling_parent"
	// KindEmptyWorkerSet：注册表里有该 worker，但其反向索引 Set 为空。
	KindEmptyWorkerSet = "empty_worker_set"
	// KindMissingCursor：worker 存在但没有持久化游标。
	KindMissingCursor = "missing_cursor"
	// KindReadError：单个 key 读取或解析失败，已跳过。
	KindReadError = "read_error"
)

// report 统计各类不一致的出现次数。
type report struct {
	mu      sync.Mutex
	counts_ map[string]int
}

func newReport() *report { return &report{counts_: make(map[string]int)} }

func (r *report) add(kind string) {
	r.mu.Lock()
	r.counts_[kind]++
	r.mu.Unlock()
}

func (r *report) counts() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := make(map[string]int, len(r.counts_))
	for kind, count := range r.counts_ {
		copied[kind] = count
	}
	return copied
}

// reconcile 修正 snapshot，使其满足 Layer D §6.3 的索引不变量。
//
// 这一步是必需的而非可选的：Cache.Restore 会强校验不变量，任何残留的不一致
// 都会让整个恢复失败。与其让进程起不来，不如自愈到一个自洽的状态，再靠
// Kafka 重放补齐。
func reconcile(
	nodes map[kvcache.PrefixHash]*kvcache.PrefixNode,
	workerHashes map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{},
	report *report,
) {
	reconcileMissingReverse(nodes, workerHashes, report)
	reconcileDanglingReverse(nodes, workerHashes, report)
	reportDanglingParent(nodes, report)
}

// reconcileMissingReverse 为节点上的每个 placement 补齐反向索引。
//
// 成因：Layer E 的 HSET 与 SADD 虽在同一 pipeline，但 Redis 在极端情况下
// （如 MULTI 执行中被 OOM kill）仍可能只落一半。
func reconcileMissingReverse(
	nodes map[kvcache.PrefixHash]*kvcache.PrefixNode,
	workerHashes map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{},
	report *report,
) {
	for hash, node := range nodes {
		for key := range node.Placements {
			hashes := workerHashes[key.Worker]
			if hashes == nil {
				hashes = make(map[kvcache.PrefixHash]struct{})
				workerHashes[key.Worker] = hashes
			}
			if _, exists := hashes[hash]; !exists {
				hashes[hash] = struct{}{}
				report.add(KindMissingReverse)
				slog.Warn("snapshot repaired missing reverse index", "hash", hash, "worker", key.Worker)
			}
		}
	}
}

// reconcileDanglingReverse 移除指向不存在节点、或节点上已无该 worker placement
// 的反向索引条目。
func reconcileDanglingReverse(
	nodes map[kvcache.PrefixHash]*kvcache.PrefixNode,
	workerHashes map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{},
	report *report,
) {
	for worker, hashes := range workerHashes {
		for hash := range hashes {
			node := nodes[hash]
			if node != nil && nodeHasWorker(node, worker) {
				continue
			}
			delete(hashes, hash)
			report.add(KindDanglingReverse)
			slog.Warn("snapshot dropped dangling reverse index", "hash", hash, "worker", worker)
		}
		// 反向索引清空后必须删除该 worker：Cache.Restore 不接受空集合。
		if len(hashes) == 0 {
			delete(workerHashes, worker)
		}
	}
}

// reportDanglingParent 报告父节点当前不在 snapshot 中的节点，但保留 ParentHash。
//
// BlockRemoved 允许只删除父 hash、保留子节点，所以 dangling parent 不一定是
// Redis 损坏。若把它改成根节点，后续合法 Store 重新声明原 parent 时反而会触发
// ErrParentConflict，使整个 worker 流进入 Stale。MatchPrefix 已会在父节点缺失时
// 自然停止，因此这里只观测、不修改领域状态。
func reportDanglingParent(nodes map[kvcache.PrefixHash]*kvcache.PrefixNode, report *report) {
	for hash, node := range nodes {
		if node.ParentHash == nil {
			continue
		}
		if _, exists := nodes[*node.ParentHash]; exists {
			continue
		}
		slog.Warn("snapshot contains node whose parent is not currently present",
			"hash", hash, "parent", *node.ParentHash)
		report.add(KindDanglingParent)
	}
}

func nodeHasWorker(node *kvcache.PrefixNode, worker kvcache.WorkerKey) bool {
	for key := range node.Placements {
		if key.Worker == worker {
			return true
		}
	}
	return false
}

func parseHash(value string) (kvcache.PrefixHash, error) {
	raw, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("kvrecover: malformed hash %q: %w", value, err)
	}
	return kvcache.PrefixHash(raw), nil
}
