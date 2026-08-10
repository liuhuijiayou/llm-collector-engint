package kvcache

import (
	"errors"
	"fmt"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
)

// PrefixHash 是从根或已有 Parent 到当前 block 的累计前缀 Hash。
// 它对应 BlockStored.hashes 中的元素，也由请求侧使用相同算法生成。
type PrefixHash int64

// WorkerKey 标识一个独立的 KV Cache worker/rank，与 gRPC 协议 CacheCandidate
// 的 (pod_ip, rank_id) 一一对应。
//
// PodIP 是 Worker 所在 Pod 的真实 IP（如 "1.0.1.1"），由 discovery 按
// (ClusterName, PodUID) 反查 Instance.Address 取 host 部分得到。
// RankID 是该实例上的 attention data-parallel rank，来自 SGLang payload 的
// attn_dp_rank，与 gRPC 协议的 rank_id 字段一致。
type WorkerKey struct {
	PodIP  string
	RankID int
}

// ModelKey 是 Layer D 内存索引的分片键。同一个模型名称下的 PD-colocated 与
// Prefill 两种 Worker 角色的 PrefixHash 索引相互独立，因此缓存以 (ModelName, Role)
// 二元组进行分片。
type ModelKey struct {
	ModelName string
	Role      ScheduleRole
}

// PlacementKey 标识一个 worker 在特定存储介质上的 placement。
type PlacementKey struct {
	Worker WorkerKey
	Medium string
}

// Placement 表示某个累计前缀当前存在于哪个 worker/rank/medium。
type Placement struct {
	Key       PlacementKey
	UpdatedAt time.Time
}

// PrefixNode 保存一个累计前缀的直接父节点和全部 placements。
type PrefixNode struct {
	Hash       PrefixHash
	ParentHash *PrefixHash
	Placements map[PlacementKey]Placement
}

// WorkerPrefixMatch 是某个 worker 对请求前缀的最长连续匹配结果。
type WorkerPrefixMatch struct {
	Worker        WorkerKey
	MatchedBlocks int
	// Media 是最后一个成功匹配节点上该 worker 的可用 medium 副本。
	Media []string
}

// PrefixMatchResult 包含所有至少匹配第一个 block 的 worker。
type PrefixMatchResult struct {
	Matches []WorkerPrefixMatch
}

// ErrParentConflict 表示同一个 PrefixHash 被声明为不同父节点。
var ErrParentConflict = errors.New("prefix hash parent conflict")

// ErrInvalidModelName 表示调用方没有提供可用的模型名称。
var ErrInvalidModelName = errors.New("invalid model name")

// ErrModelNotFound 表示按 (ModelName, Role) 查询时模型索引不存在。常见于
// Lucario 尚未从 Kafka 收到该模型的任何 KV 事件，或对应角色分片尚未建立。
var ErrModelNotFound = errors.New("model not found")

// ErrInvalidRole 表示调用方提供的 ScheduleRole 不合法（如未指定）。
var ErrInvalidRole = errors.New("invalid schedule role")

func validateModelName(modelName string) error {
	if modelName == "" {
		return ErrInvalidModelName
	}
	return nil
}

// InstanceLabel 是 Kubernetes Pod 上标记 Worker 角色的标签键。
//
// 定义已迁移到 discovery 包（discovery.InstanceLabel），这里通过常量别名
// 重新导出，保持下游（如 pkg/consumer 测试）引用 kvcache.InstanceLabel 稳定。
const InstanceLabel = discovery.InstanceLabel

const (
	// PrefillInstance 标记 PD 分离场景中的 Prefill Worker。
	PrefillInstance = discovery.PrefillInstance
	// DecodeInstance 标记 PD 分离场景中的 Decode Worker。
	DecodeInstance = discovery.DecodeInstance
)

// ScheduleRoleFromInstance 根据 Pod 上的 InstanceLabel 推断 Worker 的调度角色。
//
// 角色推断已下沉到 discovery 并在 instanceFromPod 时一次性填入 Instance.Role，
// 下游应直接读 instance.Role；本函数保留为薄封装，供尚未持有 Instance、
// 只有 Labels 的调用方使用。
func ScheduleRoleFromInstance(labels map[string]string) ScheduleRole {
	switch labels[InstanceLabel] {
	case PrefillInstance:
		return ScheduleRolePrefill
	case DecodeInstance:
		return ScheduleRolePD
	case "":
		return ScheduleRoleUnspecified
	default:
		// 既非 prefill 也非 decode 的标签视为 P&D 同机 Worker。
		return ScheduleRolePD
	}
}

// ParentConflictError 携带冲突节点及父节点，属于不可重试的数据错误。
type ParentConflictError struct {
	Hash           PrefixHash
	ExistingParent *PrefixHash
	IncomingParent *PrefixHash
}

func (e *ParentConflictError) Error() string {
	return fmt.Sprintf("%v: hash=%d existing_parent=%s incoming_parent=%s",
		ErrParentConflict, e.Hash, formatParent(e.ExistingParent), formatParent(e.IncomingParent))
}

func (e *ParentConflictError) Unwrap() error { return ErrParentConflict }

func formatParent(parent *PrefixHash) string {
	if parent == nil {
		return "nil"
	}
	return fmt.Sprintf("%d", *parent)
}

func clonePrefixHash(hash *PrefixHash) *PrefixHash {
	if hash == nil {
		return nil
	}
	copy := *hash
	return &copy
}
