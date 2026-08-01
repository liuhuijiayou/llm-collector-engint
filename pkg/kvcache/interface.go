package kvcache

import "git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"

// Applier 是 Layer D 的最小写能力。
type Applier interface {
	ApplyBatch(worker WorkerKey, batch kvevent.KVEventBatch) error
	ClearRank(worker WorkerKey) error
}

// PrefixReader 是 Layer D 的最长连续前缀查询能力。
type PrefixReader interface {
	MatchPrefix(hashes []PrefixHash) PrefixMatchResult
}
