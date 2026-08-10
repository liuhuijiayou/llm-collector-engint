package kvcache

import (
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

// Applier 是 Layer D 的直接内存提交能力。
type Applier interface {
	ApplyBatch(modelName string, worker WorkerKey, batch kvevent.KVEventBatch) (StagedDelta, error)
	ClearRank(modelName string, worker WorkerKey) (StagedDelta, error)
}

type ScheduleRole = discovery.ScheduleRole

const (
	// ScheduleRoleUnspecified 表示未指定 Worker 角色。
	ScheduleRoleUnspecified = discovery.ScheduleRoleUnspecified
	// ScheduleRolePD 表示 P&D 同机 Worker。
	ScheduleRolePD = discovery.ScheduleRolePD
	// ScheduleRolePrefill 表示 PD 分离场景中的 Prefill Worker。
	ScheduleRolePrefill = discovery.ScheduleRolePrefill
)

// CacheCandidate 是参与 KV Cache 命中查询的候选 Worker。
type CacheCandidate struct {
	// PodIP 是 Worker 所在 Pod 的 IP。
	PodIP string
	// RankID 是 Worker 的 attention data-parallel rank 标识。
	RankID int
}

// CacheMatch 是单个候选 Worker 的 KV Cache 命中结果。
type CacheMatch struct {
	// PodIP 是 Worker 所在 Pod 的 IP。
	PodIP string
	// RankID 是 Worker 的 attention data-parallel rank 标识。
	RankID int
	// MatchedBlocks 是精准命中的 Block 数，取值范围为 [0, len(hashes)]。
	MatchedBlocks int
	// HitRate 是精准命中率，取值范围为 [0, 1]。
	HitRate float64
}

// CacheMatchResult 包含各候选 Worker 的命中结果。
type CacheMatchResult struct {
	// Matches 是各候选 Worker 的命中情况，顺序与输入的 candidates 一致。
	Matches []CacheMatch
}

// BlockQuery 是 Block 枚举查询的入参。
//
// ModelName 与 Role 必填（Role 不允许 ScheduleRoleUnspecified）；PodIP 与
// RankID 为可选过滤器，未提供时返回该粒度下全部数据。RankID 用 *int 表示，
// nil 表示不过滤，避免 rank=0 被误判为未指定。
type BlockQuery struct {
	ModelName string
	Role      ScheduleRole
	PodIP     string
	RankID    *int
}

// BlockDetail 是单个 Block 的明细快照。
type BlockDetail struct {
	Hash       PrefixHash
	ParentHash *PrefixHash
	Media      []string
	UpdatedAt  time.Time
}

// WorkerBlocks 是单个 Worker 持有的 Block 明细集合。
type WorkerBlocks struct {
	Worker      WorkerKey
	TotalBlocks int
	Blocks      []BlockDetail
}

// BlockQueryResult 是一次 Block 枚举查询的结果。
type BlockQueryResult struct {
	Workers        []WorkerBlocks
	ReturnedBlocks int
}

// PrefixReader 保留 Layer D 查询接口；当前实现固定返回空结果。
type PrefixReader interface {
	MatchPrefix(modelName string, hashes []PrefixHash) PrefixMatchResult
	// MatchPrefixByRole 按角色查询候选 Worker 的 KV Cache 精准命中情况。
	// 返回 ErrModelNotFound 表示按 (ModelName, Role) 未找到任何模型分片。
	MatchPrefixByRole(modelName string, role ScheduleRole, hashes []PrefixHash, candidates []CacheCandidate) (CacheMatchResult, error)
	// ListBlocks 枚举指定 Model/Role/Pod/Rank 范围内 Worker 持有的全部 Block 明细。
	// 不刷新 Worker 的 lastAccess，避免干扰 LRU 淘汰序。ModelNotFound 表示
	// 按 (ModelName, Role) 未找到任何模型分片。
	ListBlocks(query BlockQuery) (BlockQueryResult, error)
}

// Sink 是 Layer E 对 Layer D 暴露的持久化能力。
//
// 定义在本包是为了避免 kvcache 反向依赖 kvsink 造成的循环导入。
type Sink interface {
	// Flush 同步写入并等待确认。只有它返回 nil，调用方才可以提交 cursor
	// 并推进 Kafka offset。
	Flush(delta StagedDelta) error
}
