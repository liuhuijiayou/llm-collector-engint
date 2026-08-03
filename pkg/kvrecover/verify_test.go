package kvrecover

import (
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
)

func placement(worker kvcache.WorkerKey, medium string) (kvcache.PlacementKey, kvcache.Placement) {
	key := kvcache.PlacementKey{Worker: worker, Medium: medium}
	return key, kvcache.Placement{Key: key}
}

func nodeWith(hash kvcache.PrefixHash, parent *kvcache.PrefixHash, workers ...kvcache.WorkerKey) *kvcache.PrefixNode {
	placements := make(map[kvcache.PlacementKey]kvcache.Placement, len(workers))
	for _, worker := range workers {
		key, value := placement(worker, "GPU")
		placements[key] = value
	}
	return &kvcache.PrefixNode{Hash: hash, ParentHash: parent, Placements: placements}
}

// 节点上有 placement 但反向索引缺失时，必须补齐——否则 Cache.Restore 的
// 不变量校验会失败，整个进程起不来。
func TestReconcileRepairsMissingReverseIndex(t *testing.T) {
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	nodes := map[kvcache.PrefixHash]*kvcache.PrefixNode{101: nodeWith(101, nil, worker)}
	workerHashes := map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}{}
	report := newReport()

	reconcile(nodes, workerHashes, report)

	if _, exists := workerHashes[worker][101]; !exists {
		t.Fatal("missing reverse index was not repaired")
	}
	if report.counts()[KindMissingReverse] != 1 {
		t.Fatalf("counts=%v, want one missing_reverse", report.counts())
	}
	if err := kvcache.NewCache().Restore(testModelName, nodes, workerHashes); err != nil {
		t.Fatalf("repaired snapshot still violates invariants: %v", err)
	}
}

// 反向索引指向不存在的节点时必须剔除。
func TestReconcileDropsDanglingReverseIndex(t *testing.T) {
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	nodes := map[kvcache.PrefixHash]*kvcache.PrefixNode{}
	workerHashes := map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}{worker: {999: {}}}
	report := newReport()

	reconcile(nodes, workerHashes, report)

	if _, exists := workerHashes[worker]; exists {
		t.Fatal("dangling worker entry should be removed entirely")
	}
	if report.counts()[KindDanglingReverse] != 1 {
		t.Fatalf("counts=%v, want one dangling_reverse", report.counts())
	}
}

// 反向索引含 hash，但节点上没有该 worker 的 placement（属于另一个 worker）。
func TestReconcileDropsReverseIndexForForeignNode(t *testing.T) {
	owner := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	stranger := kvcache.WorkerKey{InstanceName: "engine-2", AttnDPRank: 0}
	nodes := map[kvcache.PrefixHash]*kvcache.PrefixNode{101: nodeWith(101, nil, owner)}
	workerHashes := map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}{
		owner:    {101: {}},
		stranger: {101: {}},
	}
	report := newReport()

	reconcile(nodes, workerHashes, report)

	if _, exists := workerHashes[stranger]; exists {
		t.Fatal("reverse index for a worker without placement must be dropped")
	}
	if len(workerHashes[owner]) != 1 {
		t.Fatal("owner reverse index must survive")
	}
}

// 父节点缺失可能是合法的部分删除；应保留 parent，只记录观测数据。
func TestReconcileKeepsNodeWithDanglingParent(t *testing.T) {
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	missing := kvcache.PrefixHash(999)
	nodes := map[kvcache.PrefixHash]*kvcache.PrefixNode{101: nodeWith(101, &missing, worker)}
	workerHashes := map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}{worker: {101: {}}}
	report := newReport()

	reconcile(nodes, workerHashes, report)

	if nodes[101] == nil {
		t.Fatal("node must be kept, not discarded")
	}
	if nodes[101].ParentHash == nil || *nodes[101].ParentHash != missing {
		t.Fatalf("parent=%v, want preserved parent %d", nodes[101].ParentHash, missing)
	}
	if report.counts()[KindDanglingParent] != 1 {
		t.Fatalf("counts=%v, want one dangling_parent", report.counts())
	}
}

// 父节点存在时不得改动 parent。
func TestReconcileKeepsValidParentChain(t *testing.T) {
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	parent := kvcache.PrefixHash(101)
	nodes := map[kvcache.PrefixHash]*kvcache.PrefixNode{
		101: nodeWith(101, nil, worker),
		102: nodeWith(102, &parent, worker),
	}
	workerHashes := map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}{worker: {101: {}, 102: {}}}
	report := newReport()

	reconcile(nodes, workerHashes, report)

	if nodes[102].ParentHash == nil || *nodes[102].ParentHash != 101 {
		t.Fatalf("valid parent chain was broken: %v", nodes[102].ParentHash)
	}
	if count := report.counts()[KindDanglingParent]; count != 0 {
		t.Fatalf("dangling_parent=%d, want 0", count)
	}
}

// 修复后的 snapshot 必须始终能通过 Restore 的不变量校验，
// 这是 reconcile 存在的根本目的。
func TestReconcileAlwaysYieldsRestorableSnapshot(t *testing.T) {
	workerA := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	workerB := kvcache.WorkerKey{InstanceName: "engine-2", AttnDPRank: 1}
	missing := kvcache.PrefixHash(777)

	nodes := map[kvcache.PrefixHash]*kvcache.PrefixNode{
		101: nodeWith(101, nil, workerA),      // 反向索引缺失
		102: nodeWith(102, &missing, workerB), // 父节点缺失
	}
	workerHashes := map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}{
		workerA: {101: {}, 999: {}}, // 999 是悬空条目
	}

	reconcile(nodes, workerHashes, newReport())

	if err := kvcache.NewCache().Restore(testModelName, nodes, workerHashes); err != nil {
		t.Fatalf("reconciled snapshot must be restorable: %v", err)
	}
}

func TestParseHashRejectsMalformedValue(t *testing.T) {
	if _, err := parseHash("not-a-number"); err == nil {
		t.Fatal("expected malformed hash rejection")
	}
	got, err := parseHash("-42")
	if err != nil || got != -42 {
		t.Fatalf("parseHash(-42)=(%d, %v)", got, err)
	}
}
