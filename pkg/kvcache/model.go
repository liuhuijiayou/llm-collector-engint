package kvcache

import (
	"errors"
	"fmt"
	"time"
)

// PrefixHash 是从根或已有 Parent 到当前 block 的累计前缀 Hash。
// 它对应 BlockStored.hashes 中的元素，也由请求侧使用相同算法生成。
type PrefixHash int64

// WorkerKey 标识一个独立的 KV Cache worker/rank。
type WorkerKey struct {
	InstanceName string
	AttnDPRank   int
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

func validateModelName(modelName string) error {
	if modelName == "" {
		return ErrInvalidModelName
	}
	return nil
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
