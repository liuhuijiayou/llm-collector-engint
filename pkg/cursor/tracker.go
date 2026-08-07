// Package cursor implements Layer C sequence cursors for normalized KV events.
// It classifies duplicate and missing event batches for each
// (pod_ip, rank_id) stream while only advancing committed cursors
// after downstream persistence succeeds.
package cursor

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// Key identifies one independent engine sequence stream.
type Key struct {
	ModelName string
	PodIP     string
	RankID    int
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
	// DecisionGap means one or more sequences are missing. The caller may apply
	// the batch because each placement event is independently useful, but should
	// report the missing range and only advance the cursor after memory apply.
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
	// DecisionBaseline means no cursor exists yet. Apply the first observed
	// event and establish its sequence without reporting an unverifiable gap.
	DecisionBaseline
)

// String 返回便于日志可读的稳定名称。仅用于诊断/测试日志，不参与持久化
// （持久化使用 State.String 而非 Decision.String）。
func (d Decision) String() string {
	switch d {
	case DecisionApply:
		return "apply"
	case DecisionDuplicate:
		return "duplicate"
	case DecisionGap:
		return "gap"
	case DecisionStale:
		return "stale"
	case DecisionClearBarrier:
		return "clear_barrier"
	case DecisionInvalidClearBarrier:
		return "invalid_clear_barrier"
	case DecisionSynthetic:
		return "synthetic"
	case DecisionBaseline:
		return "baseline"
	default:
		return fmt.Sprintf("unknown(%d)", d)
	}
}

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

// lockedEntry 是单个 cursor 流的私有状态，带独立的互斥锁。
//
// 设计约束：instanceActor 保证同一 Key 的所有 Handle() 调用串行执行，
// 因此同一 Key 的 lockedEntry.mu 在热路径（Evaluate/CommitApply/CommitClearBarrier）
// 中不存在竞争。互斥锁仅用于防止热路径写入与冷路径读取（Snapshot）并发。
type lockedEntry struct {
	mu           sync.Mutex
	state        State
	lastSequence uint64
}

// Tracker keeps an independent cursor per (ModelName, InstanceName, AttnDPRank).
//
// 并发模型：
//   - 热路径（Evaluate / CommitApply / CommitClearBarrier / MarkStale）：
//     每个 Key 独占一个 lockedEntry，instanceActor 已保证同一 Key 的调用串行。
//     lockedEntry.mu 仅保护该 Key 对应的状态，不同 Key 之间无锁竞争。
//   - 冷路径（Snapshot）：持有目标 lockedEntry.mu 的读锁后读取快照。
//   - 启动路径（Restore）：Kafka 消费开始前一次性调用，无其他并发操作。
//
// 与旧设计相比，消除了 Tracker 级全局 Mutex，2000 个并发 Instance 下
// 锁竞争从 O(N) 降为 O(1)（同一 Key 内部最多 1 个等待者）。
type Tracker struct {
	entries sync.Map    // map[Key]*lockedEntry
	count   atomic.Int64 // 已注册的 entry 数，供 Restore 检查空状态
}

func NewTracker() *Tracker {
	return &Tracker{}
}

// getOrCreate 返回 key 对应的 lockedEntry，若不存在则原子创建。
func (t *Tracker) getOrCreate(key Key) *lockedEntry {
	created := &lockedEntry{state: StateUninitialized}
	actual, loaded := t.entries.LoadOrStore(key, created)
	if !loaded {
		t.count.Add(1)
	}
	return actual.(*lockedEntry)
}

// get 返回 key 对应的 lockedEntry，若不存在返回 nil（不创建）。
func (t *Tracker) get(key Key) *lockedEntry {
	val, ok := t.entries.Load(key)
	if !ok {
		return nil
	}
	return val.(*lockedEntry)
}

// Evaluate classifies a batch without advancing a healthy cursor.
//
// isClearBarrier must only be true for a batch containing exactly one
// AllBlocksCleared event. Clear-barrier recognition deliberately precedes
// sequence comparison so a restarted engine may reset its sequence safely.
func (t *Tracker) Evaluate(key Key, sequence uint64, isClearBarrier bool) Evaluation {
	// Clear barriers and synthetic events bypass state lookup entirely.
	if isClearBarrier {
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionClearBarrier}
	}
	if sequence == 0 {
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionSynthetic}
	}

	e := t.get(key)
	if e == nil {
		// 尚无任何 cursor 记录：视为 Uninitialized → Baseline。
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionBaseline}
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	switch e.state {
	case StateStale:
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionStale}
	case StateUninitialized:
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionBaseline}
	}

	// StateHealthy：按序号关系分类。
	switch {
	case sequence <= e.lastSequence:
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionDuplicate}
	case sequence == e.lastSequence+1:
		return Evaluation{Key: key, Sequence: sequence, Decision: DecisionApply}
	default:
		return Evaluation{
			Key:          key,
			Sequence:     sequence,
			Decision:     DecisionGap,
			MissingStart: e.lastSequence + 1,
			MissingEnd:   sequence - 1,
		}
	}
}

// MarkStale 将一个流标记为不可信，同时保留最后成功提交的 Sequence。
// Layer D 检测到不可重试的数据冲突时使用它，后续增量会被忽略直到 Clear Barrier。
func (t *Tracker) MarkStale(key Key) Snapshot {
	e := t.getOrCreate(key)
	e.mu.Lock()
	e.state = StateStale
	snap := Snapshot{State: e.state, LastSequence: e.lastSequence}
	e.mu.Unlock()
	return snap
}

// MarkInvalidClearBarrier marks a stream stale when AllBlocksCleared is mixed
// with other events, making reset ordering ambiguous.
func (t *Tracker) MarkInvalidClearBarrier(key Key, sequence uint64) Evaluation {
	t.MarkStale(key)
	return Evaluation{Key: key, Sequence: sequence, Decision: DecisionInvalidClearBarrier}
}

// CommitApply advances a cursor after Layer D successfully applies the batch.
// A baseline establishes the first sequence, a continuous apply advances by one,
// and a gap apply may jump forward. In all cases the committed state is rechecked
// so an obsolete Evaluation cannot overwrite a newer cursor.
func (t *Tracker) CommitApply(ev Evaluation) error {
	if ev.Decision != DecisionApply && ev.Decision != DecisionGap && ev.Decision != DecisionBaseline {
		return fmt.Errorf("cursor: cannot commit decision %d as apply", ev.Decision)
	}

	e := t.getOrCreate(ev.Key)
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.state == StateStale {
		return fmt.Errorf("cursor: stream is stale")
	}

	exists := e.state != StateUninitialized
	switch ev.Decision {
	case DecisionBaseline:
		if exists {
			return fmt.Errorf("cursor: baseline already exists in state %s", e.state)
		}
	case DecisionApply:
		if e.state != StateHealthy {
			return fmt.Errorf("cursor: stream is not healthy")
		}
		if ev.Sequence != e.lastSequence+1 {
			return fmt.Errorf("cursor: expected sequence %d, got %d", e.lastSequence+1, ev.Sequence)
		}
	case DecisionGap:
		if e.state == StateHealthy {
			if ev.MissingStart != e.lastSequence+1 || ev.MissingEnd != ev.Sequence-1 {
				return fmt.Errorf("cursor: gap evaluation no longer matches committed sequence %d", e.lastSequence)
			}
		} else if exists {
			return fmt.Errorf("cursor: unexpected state %s for initial gap", e.state)
		}
	}
	e.state = StateHealthy
	e.lastSequence = ev.Sequence
	return nil
}

// CommitClearBarrier establishes a new trusted origin after Layer D successfully
// clears all blocks for this stream. It works from any prior state and allows
// sequence reset after an engine restart.
func (t *Tracker) CommitClearBarrier(ev Evaluation) error {
	if ev.Decision != DecisionClearBarrier {
		return fmt.Errorf("cursor: cannot commit decision %d as clear barrier", ev.Decision)
	}
	e := t.getOrCreate(ev.Key)
	e.mu.Lock()
	e.state = StateHealthy
	e.lastSequence = ev.Sequence
	e.mu.Unlock()
	return nil
}

// Snapshot returns a copy for tests, recovery, and observability.
func (t *Tracker) Snapshot(key Key) Snapshot {
	e := t.get(key)
	if e == nil {
		return Snapshot{State: StateUninitialized}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return Snapshot{State: e.state, LastSequence: e.lastSequence}
}

// Restore 用 Layer F 从 Redis 加载的游标状态重建 tracker。
//
// 必须在开始消费 Kafka 之前调用。如果不恢复游标，Redis 已经完成但 Kafka 尚未
// 提交的旧消息会被误当作新的 best-effort 基线重新应用，失去按 Sequence 去重和
// 防止旧事件覆盖新状态的能力。
func (t *Tracker) Restore(snapshots map[Key]Snapshot) error {
	if t.count.Load() != 0 {
		return fmt.Errorf("cursor: Restore requires an empty tracker")
	}
	for key, snapshot := range snapshots {
		e := &lockedEntry{state: snapshot.State, lastSequence: snapshot.LastSequence}
		t.entries.Store(key, e)
		t.count.Add(1)
	}
	return nil
}
