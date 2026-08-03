package kvrecover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
)

// Phase 是恢复状态机的阶段。
type Phase int32

const (
	// PhaseIdle 尚未开始。
	PhaseIdle Phase = 0
	// PhaseSnapshot 正在从 Redis 加载 snapshot。
	PhaseSnapshot Phase = 1
	// PhaseCatchUp snapshot 已载入，正在靠 Kafka 重放追平。
	PhaseCatchUp Phase = 2
	// PhaseReady 已追平，可对外服务。
	PhaseReady Phase = 3
)

func (p Phase) String() string {
	switch p {
	case PhaseSnapshot:
		return "snapshot"
	case PhaseCatchUp:
		return "catchup"
	case PhaseReady:
		return "ready"
	default:
		return "idle"
	}
}

// Clock 抽象时间获取，便于测试注入。
type Clock func() time.Time

// CatchUpConfig 控制追平判定。
//
// 之所以用时间水位而非 offset lag：fwkafka 完全封装了 sarama，不暴露
// HighWaterMarkOffset（KSConsumerSession 只有 Commit / MarkOffsetByContext /
// Context 三个方法），因此 highWatermark − currentOffset 无法计算。
// 可用的只有 MessageContext.TimeStamp（kafka/consumer.go:310 确认已填充）。
type CatchUpConfig struct {
	// Freshness：最近处理消息的时间距今小于该值即视为追平。
	Freshness time.Duration
	// IdleTimeout：连续该时长没有新消息，视为分区已消费到底。
	IdleTimeout time.Duration
	// PollInterval 是追平判定的轮询间隔。
	PollInterval time.Duration
}

func (c CatchUpConfig) withDefaults() CatchUpConfig {
	if c.Freshness <= 0 {
		c.Freshness = 5 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 3 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 200 * time.Millisecond
	}
	return c
}

// PartitionProgress 是单个 Kafka partition 的成功处理进度。
// 只有 Redis、内存和 Kafka offset 全部提交后，CompletedAt 才能更新。
type PartitionProgress struct {
	Seen        bool
	InFlight    bool
	MessageTime time.Time
	CompletedAt time.Time
}

type ProgressSnapshot struct {
	ExpectedPartitions int
	Partitions         map[int32]PartitionProgress
}

// Progress 暴露 Kafka 消费进度，由 pkg/consumer 实现。
type Progress interface {
	ProgressSnapshot() ProgressSnapshot
}

// Coordinator 驱动恢复状态机。
type Coordinator struct {
	loader  *Loader
	cache   *kvcache.Cache
	cursors *cursor.Tracker
	catchUp CatchUpConfig
	clock   Clock

	phase atomic.Int32
	stats atomic.Pointer[Stats]
}

// NewCoordinator 创建协调器。cache 与 cursors 必须为空（进程刚启动）。
func NewCoordinator(loader *Loader, cache *kvcache.Cache, cursors *cursor.Tracker, catchUp CatchUpConfig, clock Clock) (*Coordinator, error) {
	if loader == nil {
		return nil, errors.New("kvrecover: loader is required")
	}
	if cache == nil || cursors == nil {
		return nil, errors.New("kvrecover: cache and cursors are required")
	}
	if clock == nil {
		clock = time.Now
	}
	return &Coordinator{
		loader:  loader,
		cache:   cache,
		cursors: cursors,
		catchUp: catchUp.withDefaults(),
		clock:   clock,
	}, nil
}

// Phase 返回当前阶段。
func (c *Coordinator) Phase() Phase { return Phase(c.phase.Load()) }

// Ready 表示已追平，可对外服务。
func (c *Coordinator) Ready() bool { return c.Phase() == PhaseReady }

// Stats 返回最近一次 snapshot 加载的统计。
func (c *Coordinator) Stats() Stats {
	if value := c.stats.Load(); value != nil {
		return *value
	}
	return Stats{}
}

// LoadSnapshot 执行 Phase 1：从 Redis 加载并回填内存。
//
// 必须在 Kafka consumer 启动之前调用：Cache.Restore 要求空 Cache，
// 一旦消费者开始应用事件就无法再安全回填。
func (c *Coordinator) LoadSnapshot(ctx context.Context) error {
	c.phase.Store(int32(PhaseSnapshot))
	if !c.cache.Empty() {
		return fmt.Errorf("restore cache: kvcache Restore requires an empty cache")
	}

	result, err := c.loader.Load(ctx)
	if err != nil {
		return fmt.Errorf("load snapshot: %w", err)
	}
	for modelName, model := range result.Models {
		if err := c.cache.Restore(modelName, model.Nodes, model.WorkerHashes); err != nil {
			return fmt.Errorf("restore cache model %q: %w", modelName, err)
		}
	}
	// 游标必须与账本一起恢复：否则重放的第一条消息会命中
	// StateUninitialized 分支被判成 Gap 并标记 Stale，之后所有增量都被忽略，
	// 内存里躺着恢复来的数据却永不更新。
	if err := c.cursors.Restore(result.Cursors); err != nil {
		return fmt.Errorf("restore cursors: %w", err)
	}

	c.stats.Store(&result.Stats)
	c.phase.Store(int32(PhaseCatchUp))
	slog.Info("kv snapshot restored",
		"workers", result.Stats.Workers,
		"nodes", result.Stats.NodesLoaded,
		"placements", result.Stats.PlacementsTotal,
		"worker_set_max", result.Stats.WorkerSetMax,
		"duration", result.Stats.Duration,
		"inconsistencies", result.Stats.Inconsistencies)
	return nil
}

// WaitForCatchUp 执行 Phase 2→3：等待 Kafka 重放追平后置为 Ready。
//
// 判定条件二者其一：
//   - 最近处理的消息足够新（说明已在处理实时流量）；
//   - 连续 IdleTimeout 没有新消息（说明分区已消费到底）。
//
// 「无消息」也算追平：一个刚部署、topic 尚无流量的环境不应永远 not ready。
func (c *Coordinator) WaitForCatchUp(ctx context.Context, progress Progress) error {
	if progress == nil {
		return errors.New("kvrecover: progress is required")
	}
	ticker := time.NewTicker(c.catchUp.PollInterval)
	defer ticker.Stop()

	startedAt := c.clock()
	for {
		if c.caughtUp(progress, startedAt) {
			c.phase.Store(int32(PhaseReady))
			slog.Info("kv catch-up complete", "phase", c.Phase())
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// caughtUp 判断是否已追平。
func (c *Coordinator) caughtUp(progress Progress, startedAt time.Time) bool {
	now := c.clock()
	snapshot := progress.ProgressSnapshot()
	count := snapshot.ExpectedPartitions
	if count <= 0 {
		return false
	}
	partitions := snapshot.Partitions
	for partition := int32(0); partition < int32(count); partition++ {
		state, seen := partitions[partition]
		if !seen || !state.Seen {
			// 空 partition 可能永远没有消息；等待一个完整 idle 窗口后视为已排空。
			if now.Sub(startedAt) < c.catchUp.IdleTimeout {
				return false
			}
			continue
		}
		if state.InFlight {
			return false
		}
		if !state.MessageTime.IsZero() && now.Sub(state.MessageTime) <= c.catchUp.Freshness {
			continue
		}
		if !state.CompletedAt.IsZero() && now.Sub(state.CompletedAt) >= c.catchUp.IdleTimeout {
			continue
		}
		return false
	}
	return true
}

// MarkReady 在恢复被禁用时直接置为 Ready。
func (c *Coordinator) MarkReady() { c.phase.Store(int32(PhaseReady)) }
