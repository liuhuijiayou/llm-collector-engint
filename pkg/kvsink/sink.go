package kvsink

import (
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
	"github.com/go-redis/redis/v7"
)

// Config 控制 Layer E 的行为。
type Config struct {
	// Prefix 是所有 key 的统一前缀，用于环境隔离，例 "lucario-dev-"。
	Prefix string
	// Shards 决定按 worker 分片的锁数量。同一 worker 的 delta 始终落在同一
	// 分片上串行执行，避免 Store→Drop→Store 乱序覆盖。
	Shards int
	// MaxRetry 是单次 flush 的最大重试次数。
	MaxRetry int
	// RetryBackoff 是首次重试的等待时长，之后指数递增。
	RetryBackoff time.Duration
	// CursorTTL 限制 cursor 的最长静默保留时间；每次成功写入都会刷新。
	CursorTTL time.Duration
	// WorkerSetSampleRate 控制多久采样一次反向索引大小（每 N 次 flush 一次）。
	// 0 表示不采样。
	WorkerSetSampleRate int
}

// ErrInvalidDelta 表示 delta 不是一份自洽的最终状态差分。
var ErrInvalidDelta = errors.New("kvsink: invalid staged delta")

// defaultMaxRetry 刻意取较大值，用于在 Sink 层吸收 Redis 抖动。
//
// Sink 先用较短窗口吸收常见 Redis 抖动，避免每次瞬时故障都进入 Consumer 的
// partition 级持续重试。10 次、20ms 起指数退避，累计约 20s；最终失败继续
// 上抛，Consumer 不会标记该消息的 Kafka offset。
const defaultMaxRetry = 10

func (c Config) withDefaults() Config {
	if c.Shards <= 0 {
		c.Shards = 8
	}
	if c.MaxRetry <= 0 {
		c.MaxRetry = defaultMaxRetry
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 20 * time.Millisecond
	}
	if c.CursorTTL <= 0 {
		c.CursorTTL = 72 * time.Hour
	}
	if c.WorkerSetSampleRate < 0 {
		c.WorkerSetSampleRate = 0
	}
	return c
}

// Sink 把 Layer D 的内存变更同步写入 Redis。
//
// 它实现 kvcache.Sink。Flush 返回 nil 之后，调用方才可以提交 Layer C 游标
// 并推进 Kafka offset——这是核心不变量 C ≤ R 的实现点。
type Sink struct {
	commands Commands
	keys     keyspace
	cfg      Config
	metrics  *Metrics

	// shards 按 worker 分片加锁，保证同一 worker 的写入顺序。
	shards []sync.Mutex

	flushCount uint64
	countMu    sync.Mutex
}

// New 创建一个 Sink。commands 通常是 *kedis.Kedis。
func New(commands Commands, cfg Config, metrics *Metrics) (*Sink, error) {
	if commands == nil {
		return nil, errors.New("kvsink: commands is required")
	}
	if metrics == nil {
		metrics = NewMetrics()
	}
	cfg = cfg.withDefaults()
	return &Sink{
		commands: commands,
		keys:     newKeyspace(cfg.Prefix),
		cfg:      cfg,
		metrics:  metrics,
		shards:   make([]sync.Mutex, cfg.Shards),
	}, nil
}

// Metrics 暴露观测数据，供 Layer F 统一上报。
func (s *Sink) Metrics() *Metrics { return s.metrics }

// Flush 同步写入 Redis 并等待确认。
//
// 失败时返回错误，调用方应转成 events.Retry 让 Kafka 重投——而不是记录
// dead-letter 后继续，后者本质上是静默丢数据。
func (s *Sink) Flush(delta kvcache.StagedDelta) error {
	if err := validateDelta(delta); err != nil {
		return err
	}
	if isEmpty(delta) {
		return nil
	}

	shard := &s.shards[shardIndex(delta.ModelName, delta.Worker, len(s.shards))]
	shard.Lock()
	defer shard.Unlock()

	start := time.Now()
	err := s.flushWithRetry(delta)
	s.metrics.observeFlush(time.Since(start))
	if err != nil {
		s.metrics.flushFailed.Add(1)
		return err
	}
	s.sampleWorkerSet(delta.ModelName, delta.Worker)
	return nil
}

// validateDelta 防止过程型 delta 再次进入 Sink。Sink 只接受 batch 执行后的
// 最终差分：同一 placement 不能既 Put 又 Drop，整个节点被删除后也不能再 Put。
func validateDelta(delta kvcache.StagedDelta) error {
	if delta.ModelName == "" {
		return fmt.Errorf("%w: model name is required", ErrInvalidDelta)
	}
	type placementKey struct {
		hash   kvcache.PrefixHash
		medium string
	}
	puts := make(map[placementKey]struct{}, len(delta.Puts))
	putHashes := make(map[kvcache.PrefixHash]struct{}, len(delta.Puts))
	for _, put := range delta.Puts {
		key := placementKey{hash: put.Hash, medium: put.Medium}
		if _, exists := puts[key]; exists {
			return fmt.Errorf("%w: duplicate put for hash=%d medium=%q", ErrInvalidDelta, put.Hash, put.Medium)
		}
		puts[key] = struct{}{}
		putHashes[put.Hash] = struct{}{}
	}

	dropHashes := make(map[kvcache.PrefixHash]struct{}, len(delta.Drops))
	for _, drop := range delta.Drops {
		if _, exists := dropHashes[drop.Hash]; exists {
			return fmt.Errorf("%w: duplicate drop for hash=%d", ErrInvalidDelta, drop.Hash)
		}
		dropHashes[drop.Hash] = struct{}{}
		seenMedia := make(map[string]struct{}, len(drop.Media))
		for _, medium := range drop.Media {
			if _, exists := seenMedia[medium]; exists {
				return fmt.Errorf("%w: duplicate dropped medium for hash=%d medium=%q", ErrInvalidDelta, drop.Hash, medium)
			}
			seenMedia[medium] = struct{}{}
			if _, exists := puts[placementKey{hash: drop.Hash, medium: medium}]; exists {
				return fmt.Errorf("%w: placement both put and dropped for hash=%d medium=%q", ErrInvalidDelta, drop.Hash, medium)
			}
		}
		if drop.NodeRemoved {
			if _, exists := putHashes[drop.Hash]; exists {
				return fmt.Errorf("%w: node %d is removed and put in the same delta", ErrInvalidDelta, drop.Hash)
			}
		}
	}
	return nil
}

// Close 释放资源。当前实现无后台 goroutine，保留以稳定接口。
func (s *Sink) Close() error { return nil }

// isEmpty 判断 delta 是否不需要任何 Redis 写入。
//
// Cleared 必须视为非空：即使没有 placement 被删除，也要清理反向索引与
// 注册表成员，并刷新游标。
func isEmpty(delta kvcache.StagedDelta) bool {
	return !delta.Cleared && len(delta.Puts) == 0 && len(delta.Drops) == 0 && delta.CursorState == ""
}

// shardIndex 把 worker 映射到固定分片，保证同一 worker 串行。
func shardIndex(modelName string, worker kvcache.WorkerKey, shards int) int {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(modelName))
	_, _ = hasher.Write([]byte{0})
	_, _ = hasher.Write([]byte(worker.PodIP))
	_, _ = hasher.Write([]byte{byte(worker.RankID), byte(worker.RankID >> 8)})
	return int(hasher.Sum32() % uint32(shards))
}

func (s *Sink) flushWithRetry(delta kvcache.StagedDelta) error {
	backoff := s.cfg.RetryBackoff
	var lastErr error
	for attempt := 0; attempt <= s.cfg.MaxRetry; attempt++ {
		if attempt > 0 {
			time.Sleep(backoff)
			backoff *= 2
		}
		err := s.flushOnce(delta)
		if err == nil {
			return nil
		}
		// 编码错误不可能通过重试恢复，立即返回。
		if errors.Is(err, ErrInvalidKeyComponent) || errors.Is(err, ErrInvalidDelta) {
			return err
		}
		lastErr = err
		slog.Error("flush kv delta to redis failed",
			"pod_ip", delta.Worker.PodIP,
			"rank_id", delta.Worker.RankID,
			"attempt", attempt+1,
			"err", err)
	}
	return fmt.Errorf("kvsink: flush failed after %d attempts: %w", s.cfg.MaxRetry+1, lastErr)
}

func (s *Sink) flushOnce(delta kvcache.StagedDelta) (err error) {
	start := time.Now()
	defer perf.RecordCostUS(perf.MetricRedisCostUS, start, func(panicked bool) []perf.Tag {
		status := "ok"
		if err != nil || panicked {
			status = "error"
		}
		return []perf.Tag{
			perf.Tag{Key: perf.TagOp, Value: perf.RedisOpKVFlush},
			perf.Tag{Key: perf.TagStatus, Value: status},
			perf.Tag{Key: perf.TagModel, Value: delta.ModelName},
		}
	})
	// 业务数据先落盘。Pipeline 只用于减少往返，不提供跨 key/跨分片原子性；
	// 因而这里的 HSET/SADD/SREM/DEL 都必须允许整批重复执行。
	pipeline := s.commands.Pipeline()
	// 构造失败时必须丢弃 pipeline，避免连接上残留未执行的命令。
	if err := s.queueData(pipeline, delta); err != nil {
		_ = pipeline.Discard()
		return err
	}
	if _, err := pipeline.Exec(); err != nil {
		return err
	}
	// 空节点回收也是业务状态的一部分，必须在 cursor 之前完成。
	if err := s.reclaimEmptyNodes(delta); err != nil {
		return err
	}
	// cursor 是完成标记，只能在全部业务写入明确成功之后单独推进。
	// 若 SET 实际成功但响应 timeout，外层会重放整批幂等写，最终状态不变。
	if delta.CursorState != "" {
		member, err := workerMember(delta.Worker)
		if err != nil {
			return err
		}
		expiresAt := time.Now().Add(s.cfg.CursorTTL).Unix()
		if err := s.commands.Set(s.keys.cursor(delta.ModelName, delta.Worker), encodeCursor(delta.CursorState, delta.SeqHi), s.cfg.CursorTTL).Err(); err != nil {
			return err
		}
		if err := s.commands.ZAdd(s.keys.cursorWorkers(delta.ModelName), &redis.Z{Score: float64(expiresAt), Member: member}).Err(); err != nil {
			return err
		}
		// 注册表成员没有独立 TTL，通过 score 顺手回收；失败则重试整批幂等写。
		return s.commands.ZRemRangeByScore(s.keys.cursorWorkers(delta.ModelName), "-inf", strconv.FormatInt(time.Now().Unix(), 10)).Err()
	}
	return nil
}

// queueData 把一个 delta 的业务变更转换成可重试命令并放入 pipeline。
// cursor 不在这里入队，它必须等本函数产生的全部命令成功后再单独写入。
func (s *Sink) queueData(pipeline pipeliner, delta kvcache.StagedDelta) error {
	worker := delta.Worker
	workerKey := s.keys.worker(delta.ModelName, worker)

	member, err := workerMember(worker)
	if err != nil {
		return err
	}
	pipeline.SAdd(s.keys.models(), delta.ModelName)

	// 净差分中 Drop 与 Put 的 placement 互不重叠。先 Drop 再 Put，使得同一
	// hash 上的 medium 替换最终以 Put 的 SADD 恢复 worker 反向索引。
	for _, drop := range delta.Drops {
		nodeKey := s.keys.node(delta.ModelName, drop.Hash)
		fields := make([]string, 0, len(drop.Media))
		for _, medium := range drop.Media {
			field, err := placementField(worker, medium)
			if err != nil {
				return err
			}
			fields = append(fields, field)
		}
		if len(fields) > 0 {
			pipeline.HDel(nodeKey, fields...)
		}
		// 先移除该 worker/hash 的反向索引。若净差分同时在此 hash
		// Put 了另一 medium，后面的 SADD 会恢复该索引。
		pipeline.SRem(workerKey, strconv.FormatInt(int64(drop.Hash), 10))
		// NodeRemoved 表示内存里该节点已无任何 placement。Redis 侧
		// 可以直接删除，无需回查 HLEN。
		if drop.NodeRemoved {
			pipeline.Del(nodeKey)
		}
	}

	for _, put := range delta.Puts {
		field, err := placementField(worker, put.Medium)
		if err != nil {
			return err
		}
		nodeKey := s.keys.node(delta.ModelName, put.Hash)
		// __parent 与 placement 一起写：节点首次创建时需要 parent，
		// 后续重复写入的值必然相同（Layer D 已校验 parent 一致性），
		// 因此无需 NX 之类的条件写。
		pipeline.HSet(nodeKey, parentField, encodeParent(put.ParentHash),
			field, encodeTimestamp(put.UpdatedAt.Unix()))
		pipeline.SAdd(workerKey, strconv.FormatInt(int64(put.Hash), 10))
		pipeline.SAdd(s.keys.workers(delta.ModelName), member)
	}

	if delta.Cleared {
		// 反向索引整体删除，并从注册表移除该 worker。
		pipeline.Del(workerKey)
		pipeline.SRem(s.keys.workers(delta.ModelName), member)
	}

	s.metrics.observeBatch(len(delta.Puts) + len(delta.Drops))
	return nil
}

// reclaimEmptyNodes 删除只剩元数据字段的节点。
//
// 处理的是 NodeRemoved=false 但 Redis 侧实际已空的情形：内存中其他 worker
// 仍持有 placement，但那些 placement 可能因为历史原因从未写入 Redis。
// 这是一条自愈路径，正常情况下不会命中。
func (s *Sink) reclaimEmptyNodes(delta kvcache.StagedDelta) error {
	for _, drop := range delta.Drops {
		if drop.NodeRemoved {
			continue
		}
		nodeKey := s.keys.node(delta.ModelName, drop.Hash)
		length, err := s.commands.HLen(nodeKey).Result()
		if err != nil {
			return err
		}
		if length > 0 && length <= metaFieldCount {
			if err := s.commands.Del(nodeKey).Err(); err != nil {
				return err
			}
			s.metrics.orphanNodeReclaimed.Add(1)
		}
	}
	return nil
}

// sampleWorkerSet 周期性采样反向索引大小，为 Big Set 拆分决策提供数据。
func (s *Sink) sampleWorkerSet(modelName string, worker kvcache.WorkerKey) {
	if s.cfg.WorkerSetSampleRate <= 0 {
		return
	}
	s.countMu.Lock()
	s.flushCount++
	shouldSample := s.flushCount%uint64(s.cfg.WorkerSetSampleRate) == 0
	s.countMu.Unlock()
	if !shouldSample {
		return
	}
	size, err := s.commands.SCard(s.keys.worker(modelName, worker)).Result()
	if err != nil {
		return
	}
	s.metrics.recordWorkerSetSize(size)
}

// CheckLeaderEpoch 比对本地缓存的 epoch 与 Redis 中的值，不一致则上报指标。
//
// 首版不做 fencing（见 layer-e 文档 Q4）：这里只做非原子观测，不阻塞写入。
// 裂脑窗口有 Kafka consumer group rebalance 兜底——老 leader 拿不到新消息，
// 最多刷完内存里已有的 delta，而这些 delta 对应的事件新 leader 也会重放确认。
func (s *Sink) CheckLeaderEpoch(expected string) {
	if expected == "" {
		return
	}
	actual, err := s.commands.Get(s.keys.leaderEpoch()).Result()
	if err != nil {
		return
	}
	if actual != expected {
		s.metrics.staleLeaderWriteSuspected.Add(1)
		slog.Warn("redis leader epoch mismatch; possible stale leader write",
			"expected", expected, "actual", actual)
	}
}

// pipeliner 是 Sink 用到的 pipeline 子集，便于单测替换。
type pipeliner interface {
	HSet(key string, values ...interface{}) *redis.IntCmd
	HDel(key string, fields ...string) *redis.IntCmd
	SAdd(key string, members ...interface{}) *redis.IntCmd
	SRem(key string, members ...interface{}) *redis.IntCmd
	Del(keys ...string) *redis.IntCmd
}
