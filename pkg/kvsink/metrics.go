package kvsink

import (
	"sync"
	"sync/atomic"
	"time"
)

// Metrics 汇总 Layer E 的观测数据。
//
// 首版用原子计数器而非 Prometheus 客户端：go.mod 目前没有该直接依赖，
// 而 /metrics endpoint 属于 Layer F 的可选项。Snapshot 返回的扁平结构
// 便于将来接入任意上报后端。
type Metrics struct {
	flushTotal                atomic.Int64
	flushFailed               atomic.Int64
	flushDurationNanos        atomic.Int64
	orphanNodeReclaimed       atomic.Int64
	staleLeaderWriteSuspected atomic.Int64

	mu                sync.Mutex
	batchSizeMax      int
	workerSetSizeMax  int64
	flushDurationPeak time.Duration
}

func NewMetrics() *Metrics { return &Metrics{} }

func (m *Metrics) observeFlush(duration time.Duration) {
	m.flushTotal.Add(1)
	m.flushDurationNanos.Add(duration.Nanoseconds())
	m.mu.Lock()
	if duration > m.flushDurationPeak {
		m.flushDurationPeak = duration
	}
	m.mu.Unlock()
}

func (m *Metrics) observeBatch(size int) {
	m.mu.Lock()
	if size > m.batchSizeMax {
		m.batchSizeMax = size
	}
	m.mu.Unlock()
}

// recordWorkerSetSize 记录反向索引 Set 的最大成员数。
//
// 软阈值 100k / 硬阈值 500k：超过后需要考虑按 hash range 二次分片，
// 否则 slot 迁移与 RDB dump 会受影响。
func (m *Metrics) recordWorkerSetSize(size int64) {
	m.mu.Lock()
	if size > m.workerSetSizeMax {
		m.workerSetSizeMax = size
	}
	m.mu.Unlock()
}

// Snapshot 是指标的一次快照。
type Snapshot struct {
	FlushTotal                int64
	FlushFailed               int64
	FlushDurationAvg          time.Duration
	FlushDurationPeak         time.Duration
	FlushBatchSizeMax         int
	WorkerSetSizeMax          int64
	OrphanNodeReclaimed       int64
	StaleLeaderWriteSuspected int64
}

func (m *Metrics) Snapshot() Snapshot {
	total := m.flushTotal.Load()
	var average time.Duration
	if total > 0 {
		average = time.Duration(m.flushDurationNanos.Load() / total)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return Snapshot{
		FlushTotal:                total,
		FlushFailed:               m.flushFailed.Load(),
		FlushDurationAvg:          average,
		FlushDurationPeak:         m.flushDurationPeak,
		FlushBatchSizeMax:         m.batchSizeMax,
		WorkerSetSizeMax:          m.workerSetSizeMax,
		OrphanNodeReclaimed:       m.orphanNodeReclaimed.Load(),
		StaleLeaderWriteSuspected: m.staleLeaderWriteSuspected.Load(),
	}
}
