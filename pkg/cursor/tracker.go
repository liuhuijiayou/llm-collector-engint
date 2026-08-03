// Package cursor implements Layer C sequence cursors for normalized KV events.
// It guarantees that downstream layers only receive initialized, ordered, and
// non-duplicate event batches for each (instance_name, attn_dp_rank) stream.
package cursor

import (
	"fmt"
	"sync"
)

// Key identifies one independent engine sequence stream.
type Key struct {
	ModelName    string
	InstanceName string
	AttnDPRank   int
}

// State is the trust state of a sequence stream.
type State uint8

const (
	StateUninitialized State = iota
	StateHealthy
	StateStale
)

// String 返回持久化用的稳定名称。
//
// Layer E 会把它连同 LastSequence 一起写入 Redis，Layer F 再解析回来。
// 只持久化序号是不够的：无法区分「healthy，可以接下一条」与「stale，必须等
// Clear Barrier」，误判为 healthy 会把不可信事件应用进索引。
func (s State) String() string {
	switch s {
	case StateHealthy:
		return "healthy"
	case StateStale:
		return "stale"
	default:
		return "uninitialized"
	}
}

// ParseState 是 String 的逆操作。未知取值一律降级为 StateStale，
// 这是失败安全的方向：宁可等一个 Clear Barrier，也不要信任来源不明的序号。
func ParseState(value string) State {
	switch value {
	case "healthy":
		return StateHealthy
	case "stale":
		return StateStale
	default:
		return StateStale
	}
}

// Decision tells the caller how to handle the current batch.
type Decision uint8

const (
	// DecisionApply means the batch is the next continuous batch. The caller must
	// apply it to Layer D and call CommitApply only after that succeeds.
	DecisionApply Decision = iota
	// DecisionDuplicate means this sequence was already applied; acknowledge it
	// without applying it again.
	DecisionDuplicate
	// DecisionGap means one or more sequences are missing. The tracker has
	// already marked the stream stale; acknowledge but do not apply the batch.
	DecisionGap
	// DecisionStale means the stream was already stale. Acknowledge and ignore
	// ordinary incremental batches until a clear barrier arrives.
	DecisionStale
	// DecisionClearBarrier means this is an isolated AllBlocksCleared batch. The
	// caller must clear Layer D and call CommitClearBarrier only after that succeeds.
	DecisionClearBarrier
	// DecisionInvalidClearBarrier means AllBlocksCleared was mixed with other events.
	// The tracker marks the stream stale because reset ordering is ambiguous.
	DecisionInvalidClearBarrier
	// DecisionSynthetic means sequence zero does not participate in the cursor.
	// It may be applied, but must not advance LastSequence.
	DecisionSynthetic
)

// Evaluation contains a cursor decision and gap details for observability.
type Evaluation struct {
	Key          Key
	Sequence     uint64
	Decision     Decision
	MissingStart uint64
	MissingEnd   uint64
}

// Snapshot is a copy of one cursor's committed state.
type Snapshot struct {
	State        State
	LastSequence uint64
}

type entry struct {
	state        State
	lastSequence uint64
}

// Tracker keeps an independent cursor per (ModelName, InstanceName, AttnDPRank).
// Kafka partitions by InstanceName, so normal calls for one instance are
// serialized; the mutex also makes inspection/restoration safe across partitions.
type Tracker struct {
	mu      sync.Mutex
	entries map[Key]entry
}

func NewTracker() *Tracker {
	return &Tracker{entries: make(map[Key]entry)}
}

// Evaluate classifies a batch without advancing a healthy cursor.
//
// isClearBarrier must only be true for a batch containing exactly one
// AllBlocksCleared event. Clear-barrier recognition deliberately precedes
// sequence comparison so a restarted engine may reset its sequence safely.
func (t *Tracker) Evaluate(key Key, sequence uint64, isClearBarrier bool) Evaluation {
	t.mu.Lock()
	defer t.mu.Unlock()

	// Load the committed cursor state for this independent stream.
	current, exists := t.entries[key]
	if !exists {
		current.state = StateUninitialized
	}

	// Clear barriers and synthetic events bypass normal sequence comparison.
	if isClearBarrier {
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionClearBarrier}
	}
	if sequence == 0 {
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionSynthetic}
	}
	// Once stale, reject incremental batches until a clear barrier resets the stream.
	if current.state == StateStale {
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionStale}
	}
	// Without a trusted origin, mark the stream stale and report the initial gap.
	if current.state == StateUninitialized {
		t.entries[key] = entry{state: StateStale}
		result := Evaluation{Key: key, Sequence: sequence, Decision: DecisionGap}
		if sequence > 1 {
			result.MissingStart = 1
			result.MissingEnd = sequence - 1
		}
		return result
	}

	switch {
	// Older or equal sequences were already applied.
	case sequence <= current.lastSequence:
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionDuplicate}
	// Only the immediate successor is safe to apply.
	case sequence == current.lastSequence+1:
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionApply}
	// A forward jump makes the cursor untrustworthy until it is reset.
	default:
		t.entries[key] = entry{state: StateStale, lastSequence: current.lastSequence}
		return Evaluation{
			Key:          key,
			Sequence:     sequence,
			Decision:     DecisionGap,
			MissingStart: current.lastSequence + 1,
			MissingEnd:   sequence - 1,
		}
	}
}

// MarkStale 将一个流标记为不可信，同时保留最后成功提交的 Sequence。
// Layer D 检测到不可重试的数据冲突时使用它，后续增量会被忽略直到 Clear Barrier。
func (t *Tracker) MarkStale(key Key) Snapshot {
	t.mu.Lock()
	current := t.entries[key]
	current.state = StateStale
	t.entries[key] = current
	t.mu.Unlock()
	return Snapshot{State: current.state, LastSequence: current.lastSequence}
}

// MarkInvalidClearBarrier marks a stream stale when AllBlocksCleared is mixed
// with other events, making reset ordering ambiguous.
func (t *Tracker) MarkInvalidClearBarrier(key Key, sequence uint64) Evaluation {
	t.MarkStale(key)
	return Evaluation{Key: key, Sequence: sequence, Decision: DecisionInvalidClearBarrier}
}

// CommitApply advances a healthy cursor after Layer D successfully applies the
// batch. It rejects stale/evaluated-out-of-order commits.
func (t *Tracker) CommitApply(e Evaluation) error {
	if e.Decision != DecisionApply {
		return fmt.Errorf("cursor: cannot commit decision %d as apply", e.Decision)
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	current, exists := t.entries[e.Key]
	if !exists || current.state != StateHealthy {
		return fmt.Errorf("cursor: stream is not healthy")
	}
	if e.Sequence != current.lastSequence+1 {
		return fmt.Errorf("cursor: expected sequence %d, got %d", current.lastSequence+1, e.Sequence)
	}
	current.lastSequence = e.Sequence
	t.entries[e.Key] = current
	return nil
}

// CommitClearBarrier establishes a new trusted origin after Layer D successfully
// clears all blocks for this stream. It works from any prior state and allows
// sequence reset after an engine restart.
func (t *Tracker) CommitClearBarrier(e Evaluation) error {
	if e.Decision != DecisionClearBarrier {
		return fmt.Errorf("cursor: cannot commit decision %d as clear barrier", e.Decision)
	}
	t.mu.Lock()
	t.entries[e.Key] = entry{state: StateHealthy, lastSequence: e.Sequence}
	t.mu.Unlock()
	return nil
}

// Snapshot returns a copy for tests, recovery, and observability.
func (t *Tracker) Snapshot(key Key) Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	current, exists := t.entries[key]
	if !exists {
		return Snapshot{State: StateUninitialized}
	}
	return Snapshot{State: current.state, LastSequence: current.lastSequence}
}

// Restore 用 Layer F 从 Redis 加载的游标状态重建 tracker。
//
// 必须在开始消费 Kafka 之前调用。如果不恢复游标，重放的第一条消息会命中
// StateUninitialized 分支被判成 Gap 并标记 Stale，之后所有增量都会被忽略，
// 直到引擎下次重启发出 AllBlocksCleared——内存里躺着从 Redis 恢复的数据
// 却永不更新，比崩溃更难发现。
func (t *Tracker) Restore(snapshots map[Key]Snapshot) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.entries) != 0 {
		return fmt.Errorf("cursor: Restore requires an empty tracker")
	}
	t.entries = make(map[Key]entry, len(snapshots))
	for key, snapshot := range snapshots {
		t.entries[key] = entry{state: snapshot.State, lastSequence: snapshot.LastSequence}
	}
	return nil
}
