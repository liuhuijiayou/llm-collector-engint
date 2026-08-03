// Package kvrecover implements Layer F: 进程启动时从 Redis 加载 snapshot 重建
// 内存账本与 Layer C 游标，随后靠 Kafka 重放补齐差距。
//
// 与设计文档的两处关键差异（见讨论决策 D1 / D5）：
//
//  1. 不使用 SCAN。kedis 的 Scan 是永远返回 ErrKedisNotSupport 的桩函数
//     （commands.go:192），替代品 KccScan 需要显式分片下标且并非所有 KCC 资源
//     都支持。改用模型注册表与模型级 workers 注册表作为枚举入口。
//
//  2. 游标恢复 state 而非只恢复序号。只有序号无法区分「healthy，可接下一条」
//     与「stale，须等 Clear Barrier」，误判为 healthy 会把不可信事件应用进索引。
//
// 恢复仅在本实例获得 leader lease 后、Consumer 启动前执行。Standby 不消费，
// 接任 leader 时重新读取最新 snapshot，再用稳定 consumer group 从已提交 offset
// 继续重放。
package kvrecover

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvsink"
	"github.com/go-redis/redis/v7"
)

// Commands 是 Layer F 需要的最小 Redis 能力集。
//
// 与 kvsink.Commands 同理，刻意不依赖 pkg/redis：后者传递引入
// kedis → internal/kess，而 kess 的 init() 在缺少 kess-agent 配置时会 Fatalf，
// 使本包无法在本地单测。
//
// 注意这里没有 Scan：全局 SCAN 在 kedis 中不可用，枚举依赖精确注册表。
type Commands interface {
	SMembers(key string) *redis.StringSliceCmd
	SScan(key string, cursor uint64, match string, count int64) *redis.ScanCmd
	HGetAll(key string) *redis.StringStringMapCmd
	Get(key string) *redis.StringCmd
	SCard(key string) *redis.IntCmd
	Pipeline() redis.Pipeliner
	ZRangeByScore(key string, opt *redis.ZRangeBy) *redis.StringSliceCmd
	ZRemRangeByScore(key, min, max string) *redis.IntCmd
}

// Config 控制加载行为。
type Config struct {
	// Prefix 必须与 Layer E 的 RedisSink.Prefix 完全一致。
	Prefix string
	// ScanBatchSize 是 SSCAN 的 COUNT，默认 500。
	ScanBatchSize int64
	// LoadConcurrency 是并行加载 worker 的协程数，默认 4。
	LoadConcurrency int
	// PipelineDepth 是一次 pipeline 批量读取的节点数，默认 500。
	//
	// 若单节点 field 数很大（触发 Big Key 告警），应下调此值以避免单次
	// 响应过大。
	PipelineDepth int
	// MaxRetry 是单个 key 读取失败的重试次数，默认 3。
	MaxRetry int
}

func (c Config) withDefaults() Config {
	if c.ScanBatchSize <= 0 {
		c.ScanBatchSize = 500
	}
	if c.LoadConcurrency <= 0 {
		c.LoadConcurrency = 4
	}
	if c.PipelineDepth <= 0 {
		c.PipelineDepth = 500
	}
	if c.MaxRetry <= 0 {
		c.MaxRetry = 3
	}
	return c
}

// LoadResult 是一次 snapshot 加载的产物。
type LoadResult struct {
	Models  map[string]ModelLoadResult
	Cursors map[cursor.Key]cursor.Snapshot
	Stats   Stats
}

type ModelLoadResult struct {
	Nodes        map[kvcache.PrefixHash]*kvcache.PrefixNode
	WorkerHashes map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}
}

// Stats 汇总加载过程的观测数据。
type Stats struct {
	Workers         int
	NodesLoaded     int
	PlacementsTotal int
	WorkerSetMax    int64
	Duration        time.Duration
	Inconsistencies map[string]int
}

// Loader 从 Redis 读取 snapshot。
type Loader struct {
	commands Commands
	keys     kvsink.Keys
	cfg      Config
}

func NewLoader(commands Commands, cfg Config) (*Loader, error) {
	if commands == nil {
		return nil, errors.New("kvrecover: commands is required")
	}
	cfg = cfg.withDefaults()
	return &Loader{commands: commands, keys: kvsink.NewKeys(cfg.Prefix), cfg: cfg}, nil
}

// Load 执行三层精确查询重建 snapshot：
//
//	SMEMBERS kv:models                    → 模型全集
//	SMEMBERS kv:model:{m}:workers         → 模型内 worker 全集
//	SSCAN    kv:model:{m}:worker:{i}:{r}  → 每个 worker 的 hash 集合
//	HGETALL  kv:model:{m}:node:{hash}     → 节点的 parent 与 placements
//	GET      kv:model:{m}:cursor:{i}:{r}  → Layer C 游标
//
// 之所以能用反向索引替代全库扫描：cache.go:203 保证「无 placement 的 node 立即
// 回收」，因此「所有 worker Set 的并集」恒等于「所有 node」。
func (l *Loader) Load(ctx context.Context) (LoadResult, error) {
	start := time.Now()
	models, err := l.loadModels(ctx)
	if err != nil {
		return LoadResult{}, err
	}
	result := LoadResult{
		Models:  make(map[string]ModelLoadResult, len(models)),
		Cursors: make(map[cursor.Key]cursor.Snapshot),
		Stats:   Stats{Inconsistencies: make(map[string]int)},
	}
	for _, modelName := range models {
		report := newReport()
		placementWorkers, err := l.loadWorkers(ctx, modelName)
		if err != nil {
			return LoadResult{}, err
		}
		cursorWorkers, err := l.loadCursorWorkers(ctx, modelName)
		if err != nil {
			return LoadResult{}, err
		}
		workers := unionWorkers(placementWorkers, cursorWorkers)
		workerHashes, maxSetSize, err := l.loadWorkerHashes(ctx, modelName, placementWorkers, report)
		if err != nil {
			return LoadResult{}, err
		}
		nodes, err := l.loadNodes(ctx, modelName, collectHashes(workerHashes), report)
		if err != nil {
			return LoadResult{}, err
		}
		cursors, err := l.loadCursors(ctx, modelName, workers, report)
		if err != nil {
			return LoadResult{}, err
		}
		reconcile(nodes, workerHashes, report)
		result.Models[modelName] = ModelLoadResult{Nodes: nodes, WorkerHashes: workerHashes}
		for key, snapshot := range cursors {
			result.Cursors[key] = snapshot
		}
		result.Stats.Workers += len(workers)
		result.Stats.NodesLoaded += len(nodes)
		result.Stats.PlacementsTotal += countPlacements(nodes)
		if maxSetSize > result.Stats.WorkerSetMax {
			result.Stats.WorkerSetMax = maxSetSize
		}
		for kind, count := range report.counts() {
			result.Stats.Inconsistencies[kind] += count
		}
	}
	result.Stats.Duration = time.Since(start)
	return result, nil
}

func (l *Loader) loadModels(ctx context.Context) ([]string, error) {
	models, err := l.stringSliceWithRetry(ctx, func() *redis.StringSliceCmd {
		return l.commands.SMembers(l.keys.Models())
	})
	if err != nil {
		return nil, fmt.Errorf("kvrecover: read model registry: %w", err)
	}
	return models, nil
}

// loadWorkers 读取 worker 注册表。
//
// 注册表缺失（首次部署、或 Redis 被清空）不是错误：返回空集合，
// 后续完全依赖 Kafka 重放建立状态。
func (l *Loader) loadWorkers(ctx context.Context, modelName string) ([]kvcache.WorkerKey, error) {
	members, err := l.stringSliceWithRetry(ctx, func() *redis.StringSliceCmd {
		return l.commands.SMembers(l.keys.Workers(modelName))
	})
	if err != nil {
		return nil, fmt.Errorf("kvrecover: read worker registry: %w", err)
	}

	workers := make([]kvcache.WorkerKey, 0, len(members))
	for _, member := range members {
		worker, err := kvsink.ParseWorkerMember(member)
		if err != nil {
			// 单条脏数据不应阻断整体恢复：跳过并计数。
			slog.Error("skip malformed worker registry member", "member", member, "err", err)
			continue
		}
		workers = append(workers, worker)
	}
	return workers, nil
}

// loadCursorWorkers 从独立的过期注册表读取仍可恢复的 cursor。
// Clear 会移除 placement worker，但 cursor 在 TTL 内仍需作为可信序号基线恢复。
func (l *Loader) loadCursorWorkers(ctx context.Context, modelName string) ([]kvcache.WorkerKey, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	if err := l.commands.ZRemRangeByScore(l.keys.CursorWorkers(modelName), "-inf", strconv.FormatInt(now, 10)).Err(); err != nil {
		return nil, fmt.Errorf("kvrecover: prune cursor worker registry: %w", err)
	}
	members, err := l.commands.ZRangeByScore(l.keys.CursorWorkers(modelName), &redis.ZRangeBy{
		Min: strconv.FormatInt(now+1, 10), Max: "+inf",
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("kvrecover: read cursor worker registry: %w", err)
	}
	workers := make([]kvcache.WorkerKey, 0, len(members))
	for _, member := range members {
		worker, err := kvsink.ParseWorkerMember(member)
		if err != nil {
			slog.Error("skip malformed cursor worker registry member", "member", member, "err", err)
			continue
		}
		workers = append(workers, worker)
	}
	return workers, nil
}

func unionWorkers(groups ...[]kvcache.WorkerKey) []kvcache.WorkerKey {
	unique := make(map[kvcache.WorkerKey]struct{})
	for _, workers := range groups {
		for _, worker := range workers {
			unique[worker] = struct{}{}
		}
	}
	result := make([]kvcache.WorkerKey, 0, len(unique))
	for worker := range unique {
		result = append(result, worker)
	}
	return result
}

// loadWorkerHashes 并发读取每个 worker 的反向索引。
func (l *Loader) loadWorkerHashes(ctx context.Context, modelName string, workers []kvcache.WorkerKey, report *report) (map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}, int64, error) {
	var (
		mu         sync.Mutex
		result     = make(map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}, len(workers))
		maxSetSize int64
		firstErr   error
		wg         sync.WaitGroup
	)
	limit := make(chan struct{}, l.cfg.LoadConcurrency)

	for _, worker := range workers {
		wg.Add(1)
		go func(worker kvcache.WorkerKey) {
			defer wg.Done()
			limit <- struct{}{}
			defer func() { <-limit }()

			hashes, size, err := l.scanWorkerSet(ctx, modelName, worker, report)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			if size > maxSetSize {
				maxSetSize = size
			}
			// 空 Set 说明注册表残留了一个已被 Clear 的 worker：
			// 记为不一致并跳过，避免 Cache.Restore 因空集合校验失败。
			if len(hashes) == 0 {
				report.add(KindEmptyWorkerSet)
				return
			}
			result[worker] = hashes
		}(worker)
	}
	wg.Wait()

	if firstErr != nil {
		return nil, 0, firstErr
	}
	return result, maxSetSize, nil
}

// scanWorkerSet 用 SSCAN 游标遍历单个 worker 的 hash 集合。
//
// SSCAN 在 kedis 中是可用的（commands.go:201），只有全局 Scan 被禁。
func (l *Loader) scanWorkerSet(ctx context.Context, modelName string, worker kvcache.WorkerKey, report *report) (map[kvcache.PrefixHash]struct{}, int64, error) {
	key := l.keys.Worker(modelName, worker)
	hashes := make(map[kvcache.PrefixHash]struct{})
	var cursorValue uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		members, next, err := l.scanWithRetry(ctx, key, cursorValue)
		if err != nil {
			return nil, 0, fmt.Errorf("kvrecover: scan worker set %q: %w", key, err)
		}
		for _, member := range members {
			hash, err := parseHash(member)
			if err != nil {
				slog.Error("skip malformed worker set member", "key", key, "member", member, "err", err)
				report.add(KindReadError)
				continue
			}
			hashes[hash] = struct{}{}
		}
		if next == 0 {
			break
		}
		cursorValue = next
	}

	// 采样 Set 规模，为 Big Set 拆分决策提供数据（软 100k / 硬 500k）。
	size, err := l.commands.SCard(key).Result()
	if err != nil {
		size = int64(len(hashes))
	}
	return hashes, size, nil
}

// loadNodes 用 pipeline 分批 HGETALL 读取节点。
func (l *Loader) loadNodes(ctx context.Context, modelName string, hashes []kvcache.PrefixHash, report *report) (map[kvcache.PrefixHash]*kvcache.PrefixNode, error) {
	nodes := make(map[kvcache.PrefixHash]*kvcache.PrefixNode, len(hashes))
	for start := 0; start < len(hashes); start += l.cfg.PipelineDepth {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+l.cfg.PipelineDepth, len(hashes))
		batch := hashes[start:end]

		pipeline := l.commands.Pipeline()
		cmds := make([]*redis.StringStringMapCmd, len(batch))
		for index, hash := range batch {
			cmds[index] = pipeline.HGetAll(l.keys.Node(modelName, hash))
		}
		// pipeline.Exec 在任一命令报错时返回错误，但已成功的命令结果仍可读；
		// 因此这里不直接返回，而是逐条检查。redis.Nil 表示 key 不存在。
		if _, err := pipeline.Exec(); err != nil && !errors.Is(err, redis.Nil) {
			return nil, fmt.Errorf("kvrecover: pipeline HGETALL: %w", err)
		}

		for index, cmd := range cmds {
			fields, err := cmd.Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				slog.Error("skip node after read error", "hash", batch[index], "err", err)
				report.add(KindReadError)
				continue
			}
			node, placements := l.decodeNode(batch[index], fields, report)
			if node == nil {
				continue
			}
			_ = placements
			nodes[batch[index]] = node
		}
	}
	return nodes, nil
}

// decodeNode 把一个 Redis Hash 解码成 PrefixNode。
//
// 返回 nil 表示该节点不应加载：可能是 key 已不存在，或只剩元数据字段
// （与 Layer D §5.4 语义对齐——无 placement 的节点应被回收）。
func (l *Loader) decodeNode(hash kvcache.PrefixHash, fields map[string]string, report *report) (*kvcache.PrefixNode, int) {
	if len(fields) == 0 {
		// 反向索引指向了一个不存在的节点。
		report.add(KindDanglingReverse)
		return nil, 0
	}

	parent, err := kvsink.DecodeParent(fields[kvsink.ParentField()])
	if err != nil {
		slog.Error("treat node as root after malformed parent", "hash", hash, "err", err)
		report.add(KindReadError)
		parent = nil
	}

	placements := make(map[kvcache.PlacementKey]kvcache.Placement, len(fields))
	for field, value := range fields {
		if kvsink.IsMetaField(field) {
			continue
		}
		worker, medium, err := kvsink.ParsePlacementField(field)
		if err != nil {
			slog.Error("skip malformed placement field", "hash", hash, "field", field, "err", err)
			report.add(KindReadError)
			continue
		}
		key := kvcache.PlacementKey{Worker: worker, Medium: medium}
		placements[key] = kvcache.Placement{
			Key:       key,
			UpdatedAt: time.Unix(kvsink.DecodeTimestamp(value), 0),
		}
	}

	if len(placements) == 0 {
		report.add(KindOrphanNode)
		return nil, 0
	}
	return &kvcache.PrefixNode{Hash: hash, ParentHash: parent, Placements: placements}, len(placements)
}

// loadCursors 读取每个 worker 的 Layer C 游标。
//
// 游标缺失时**不填充该 worker**：Tracker 会把它当作 StateUninitialized，
// 从而要求一个 Clear Barrier 才能建立可信基线。这比猜一个 healthy 状态安全。
func (l *Loader) loadCursors(ctx context.Context, modelName string, workers []kvcache.WorkerKey, report *report) (map[cursor.Key]cursor.Snapshot, error) {
	cursors := make(map[cursor.Key]cursor.Snapshot, len(workers))
	for _, worker := range workers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value, err := l.commands.Get(l.keys.Cursor(modelName, worker)).Result()
		if errors.Is(err, redis.Nil) {
			report.add(KindMissingCursor)
			continue
		}
		if err != nil {
			slog.Error("skip cursor after read error", "worker", worker, "err", err)
			report.add(KindReadError)
			continue
		}
		state, sequence, err := kvsink.DecodeCursor(value)
		if err != nil {
			slog.Error("skip malformed cursor", "worker", worker, "value", value, "err", err)
			report.add(KindReadError)
			continue
		}
		cursors[cursor.Key{ModelName: modelName, InstanceName: worker.InstanceName, AttnDPRank: worker.AttnDPRank}] = cursor.Snapshot{
			State:        cursor.ParseState(state),
			LastSequence: sequence,
		}
	}
	return cursors, nil
}

func (l *Loader) stringSliceWithRetry(ctx context.Context, call func() *redis.StringSliceCmd) ([]string, error) {
	var lastErr error
	for attempt := 0; attempt < l.cfg.MaxRetry; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		values, err := call().Result()
		if err == nil || errors.Is(err, redis.Nil) {
			return values, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

func (l *Loader) scanWithRetry(ctx context.Context, key string, cursorValue uint64) ([]string, uint64, error) {
	var lastErr error
	for attempt := 0; attempt < l.cfg.MaxRetry; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		members, next, err := l.commands.SScan(key, cursorValue, "", l.cfg.ScanBatchSize).Result()
		if err == nil {
			return members, next, nil
		}
		lastErr = err
	}
	return nil, 0, lastErr
}

func collectHashes(workerHashes map[kvcache.WorkerKey]map[kvcache.PrefixHash]struct{}) []kvcache.PrefixHash {
	unique := make(map[kvcache.PrefixHash]struct{})
	for _, hashes := range workerHashes {
		for hash := range hashes {
			unique[hash] = struct{}{}
		}
	}
	result := make([]kvcache.PrefixHash, 0, len(unique))
	for hash := range unique {
		result = append(result, hash)
	}
	return result
}

func countPlacements(nodes map[kvcache.PrefixHash]*kvcache.PrefixNode) int {
	total := 0
	for _, node := range nodes {
		total += len(node.Placements)
	}
	return total
}
