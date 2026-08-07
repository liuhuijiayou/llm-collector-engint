// Package kvsnapshot persists periodic, versioned checkpoints of the in-memory
// KV placement index. It is deliberately absent from the Kafka event hot path.
package kvsnapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/go-redis/redis/v7"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	manifestVersion      uint32 = 1
	defaultChunkSize            = 1024 * 1024
	defaultGenerationTTL        = 7 * 24 * time.Hour
)

const publishScript = `
local current = redis.call("GET", KEYS[1]) or ""
if current ~= ARGV[1] then return 0 end
if current ~= "" then
  redis.call("SET", KEYS[2], current)
else
  redis.call("DEL", KEYS[2])
end
redis.call("SET", KEYS[1], ARGV[2])
return 1
`

var ErrSnapshotPublishConflict = errors.New("kvsnapshot: active generation changed during save")

type Commands interface {
	Get(key string) *redis.StringCmd
	Set(key string, value interface{}, expiration time.Duration) *redis.StatusCmd
	Del(keys ...string) *redis.IntCmd
	Eval(script string, keys []string, args ...interface{}) *redis.Cmd
}

type Config struct {
	Prefix        string
	ChunkSize     int
	GenerationTTL time.Duration
}

type Store struct {
	commands      Commands
	prefix        string
	chunkSize     int
	generationTTL time.Duration
	now           func() time.Time
}

type RecoverySource string

const (
	RecoverySourceEmpty    RecoverySource = "empty"
	RecoverySourceActive   RecoverySource = "active"
	RecoverySourcePrevious RecoverySource = "previous"
)

// RecoveryResult describes a best-effort Layer F restore. Err is retained for
// observability only: callers must not use it to block Kafka startup.
type RecoveryResult struct {
	Source     RecoverySource
	Generation string
	Duration   time.Duration
	Err        error
}

type manifest struct {
	Version         uint32
	Generation      string
	CreatedAtUnixMs int64
	ChunkCount      int
	PayloadBytes    int
	SHA256          string
}

func New(commands Commands, cfg Config) (*Store, error) {
	if commands == nil {
		return nil, errors.New("kvsnapshot: commands is required")
	}
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = defaultChunkSize
	}
	if cfg.GenerationTTL <= 0 {
		cfg.GenerationTTL = defaultGenerationTTL
	}
	return &Store{
		commands:      commands,
		prefix:        cfg.Prefix + "kv:full-snapshot:",
		chunkSize:     cfg.ChunkSize,
		generationTTL: cfg.GenerationTTL,
		now:           time.Now,
	}, nil
}

// Save exports and publishes one complete generation. The active pointer is
// switched only after every chunk and the manifest have been written.
func (s *Store) Save(ctx context.Context, cache *kvcache.Cache) error {
	if cache == nil {
		return errors.New("kvsnapshot: cache is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	now := s.now()
	snapshot := cache.ExportFullSnapshot(now.UnixMilli())
	payload, err := msgpack.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("kvsnapshot: encode snapshot: %w", err)
	}
	generation, err := newGeneration(now)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	chunkCount := (len(payload) + s.chunkSize - 1) / s.chunkSize
	if chunkCount == 0 {
		chunkCount = 1
	}
	for index := 0; index < chunkCount; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := index * s.chunkSize
		end := start + s.chunkSize
		if start > len(payload) {
			start = len(payload)
		}
		if end > len(payload) {
			end = len(payload)
		}
		if err := s.commands.Set(s.chunkKey(generation, index), payload[start:end], s.generationTTL).Err(); err != nil {
			return fmt.Errorf("kvsnapshot: write chunk %d: %w", index, err)
		}
	}
	sum := sha256.Sum256(payload)
	encodedManifest, err := msgpack.Marshal(manifest{
		Version:         manifestVersion,
		Generation:      generation,
		CreatedAtUnixMs: now.UnixMilli(),
		ChunkCount:      chunkCount,
		PayloadBytes:    len(payload),
		SHA256:          hex.EncodeToString(sum[:]),
	})
	if err != nil {
		return fmt.Errorf("kvsnapshot: encode manifest: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.commands.Set(s.manifestKey(generation), encodedManifest, s.generationTTL).Err(); err != nil {
		return fmt.Errorf("kvsnapshot: write manifest: %w", err)
	}

	oldActive, err := s.optionalString(s.activeKey())
	if err != nil {
		return err
	}
	oldPrevious, err := s.optionalString(s.previousKey())
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	published, err := s.commands.Eval(publishScript,
		[]string{s.activeKey(), s.previousKey()}, oldActive, generation).Int64()
	if err != nil {
		return fmt.Errorf("kvsnapshot: atomically activate generation: %w", err)
	}
	if published != 1 {
		if err := s.deleteGeneration(generation); err != nil {
			slog.Warn("delete unpublished KV snapshot generation", "generation", generation, "err", err)
		}
		return ErrSnapshotPublishConflict
	}
	if oldPrevious != "" && oldPrevious != oldActive && oldPrevious != generation {
		if err := s.deleteGeneration(oldPrevious); err != nil {
			slog.Warn("delete old KV snapshot generation", "generation", oldPrevious, "err", err)
		}
	}
	models, nodes, placements := snapshotSize(snapshot)
	slog.Info("KV snapshot generation published",
		"generation", generation,
		"models", models, "nodes", nodes, "placements", placements,
		"payload_bytes", len(payload), "chunks", chunkCount,
		"generation_ttl", s.generationTTL)
	return nil
}

func snapshotSize(snapshot kvcache.FullSnapshot) (models, nodes, placements int) {
	models = len(snapshot.Models)
	for _, model := range snapshot.Models {
		if len(model.Workers) != 0 {
			for _, worker := range model.Workers {
				nodes += len(worker.Prefixes)
				for _, prefix := range worker.Prefixes {
					placements += len(prefix.Media)
				}
			}
			continue
		}
		nodes += len(model.Nodes)
		for _, node := range model.Nodes {
			placements += len(node.Placements)
		}
	}
	return models, nodes, placements
}

// RecoverApproximate performs Layer F recovery. Snapshot age is deliberately
// not compared with the Kafka committed offset: a valid but stale generation is
// useful as an approximate baseline. Redis errors and corrupt generations are
// reported in the result while Source remains empty, so startup can continue.
func (s *Store) RecoverApproximate(ctx context.Context, cache *kvcache.Cache) RecoveryResult {
	started := time.Now()
	source, generation, err := s.load(ctx, cache)
	result := RecoveryResult{
		Source: source, Generation: generation,
		Duration: time.Since(started), Err: err,
	}
	if err != nil {
		slog.Warn("approximate KV recovery unavailable; starting with empty cache",
			"error", err, "duration", result.Duration)
		return result
	}
	slog.Info("approximate KV recovery complete",
		"source", source, "generation", generation, "duration", result.Duration)
	return result
}

// Load is the strict storage primitive used by tests and tooling. Production
// startup uses RecoverApproximate so an unavailable checkpoint is non-fatal.
func (s *Store) Load(ctx context.Context, cache *kvcache.Cache) (found bool, err error) {
	source, _, err := s.load(ctx, cache)
	return source != RecoverySourceEmpty, err
}

func (s *Store) load(ctx context.Context, cache *kvcache.Cache) (RecoverySource, string, error) {
	if cache == nil {
		return RecoverySourceEmpty, "", errors.New("kvsnapshot: cache is required")
	}
	if err := ctx.Err(); err != nil {
		return RecoverySourceEmpty, "", err
	}
	active, err := s.optionalString(s.activeKey())
	if err != nil {
		return RecoverySourceEmpty, "", err
	}
	if err := ctx.Err(); err != nil {
		return RecoverySourceEmpty, "", err
	}
	previous, err := s.optionalString(s.previousKey())
	if err != nil {
		return RecoverySourceEmpty, "", err
	}
	var lastErr error
	candidates := []struct {
		source     RecoverySource
		generation string
	}{
		{source: RecoverySourceActive, generation: active},
		{source: RecoverySourcePrevious, generation: previous},
	}
	for _, candidate := range candidates {
		generation := candidate.generation
		if generation == "" {
			continue
		}
		snapshot, loadErr := s.loadGeneration(ctx, generation)
		if loadErr != nil {
			lastErr = loadErr
			slog.Warn("load KV snapshot generation failed", "generation", generation, "err", loadErr)
			continue
		}
		if restoreErr := cache.RestoreFullSnapshot(snapshot); restoreErr != nil {
			lastErr = fmt.Errorf("restore generation %s: %w", generation, restoreErr)
			slog.Warn("restore KV snapshot generation failed", "generation", generation, "err", restoreErr)
			if !cache.Empty() {
				return RecoverySourceEmpty, "", fmt.Errorf("kvsnapshot: %w", lastErr)
			}
			continue
		}
		return candidate.source, generation, nil
	}
	if active == "" && previous == "" {
		return RecoverySourceEmpty, "", nil
	}
	return RecoverySourceEmpty, "", fmt.Errorf("kvsnapshot: no usable generation: %w", lastErr)
}

func (s *Store) loadGeneration(ctx context.Context, generation string) (kvcache.FullSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return kvcache.FullSnapshot{}, err
	}
	rawManifest, err := s.commands.Get(s.manifestKey(generation)).Bytes()
	if err != nil {
		return kvcache.FullSnapshot{}, fmt.Errorf("read manifest: %w", err)
	}
	var metadata manifest
	if err := msgpack.Unmarshal(rawManifest, &metadata); err != nil {
		return kvcache.FullSnapshot{}, fmt.Errorf("decode manifest: %w", err)
	}
	if metadata.Version != manifestVersion || metadata.Generation != generation ||
		metadata.ChunkCount <= 0 || metadata.ChunkCount > 1_000_000 ||
		metadata.PayloadBytes < 0 || metadata.PayloadBytes > 1<<40 {
		return kvcache.FullSnapshot{}, fmt.Errorf("invalid manifest metadata")
	}
	payload := make([]byte, 0, metadata.PayloadBytes)
	for index := 0; index < metadata.ChunkCount; index++ {
		if err := ctx.Err(); err != nil {
			return kvcache.FullSnapshot{}, err
		}
		chunk, err := s.commands.Get(s.chunkKey(generation, index)).Bytes()
		if err != nil {
			return kvcache.FullSnapshot{}, fmt.Errorf("read chunk %d: %w", index, err)
		}
		payload = append(payload, chunk...)
	}
	if len(payload) != metadata.PayloadBytes {
		return kvcache.FullSnapshot{}, fmt.Errorf("payload size %d, want %d", len(payload), metadata.PayloadBytes)
	}
	sum := sha256.Sum256(payload)
	if hex.EncodeToString(sum[:]) != metadata.SHA256 {
		return kvcache.FullSnapshot{}, errors.New("payload checksum mismatch")
	}
	var snapshot kvcache.FullSnapshot
	if err := msgpack.Unmarshal(payload, &snapshot); err != nil {
		return kvcache.FullSnapshot{}, fmt.Errorf("decode payload: %w", err)
	}
	return snapshot, nil
}

func (s *Store) deleteGeneration(generation string) error {
	rawManifest, err := s.commands.Get(s.manifestKey(generation)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil
	}
	if err != nil {
		return err
	}
	var metadata manifest
	if err := msgpack.Unmarshal(rawManifest, &metadata); err != nil {
		return err
	}
	keys := make([]string, 0, metadata.ChunkCount+1)
	keys = append(keys, s.manifestKey(generation))
	for index := 0; index < metadata.ChunkCount; index++ {
		keys = append(keys, s.chunkKey(generation, index))
	}
	return s.commands.Del(keys...).Err()
}

func (s *Store) optionalString(key string) (string, error) {
	value, err := s.commands.Get(key).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("kvsnapshot: read %s: %w", key, err)
	}
	return value, nil
}

func newGeneration(now time.Time) (string, error) {
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("kvsnapshot: generate id: %w", err)
	}
	return fmt.Sprintf("%d-%x", now.UnixNano(), suffix[:]), nil
}

func (s *Store) activeKey() string   { return s.prefix + "active" }
func (s *Store) previousKey() string { return s.prefix + "previous" }
func (s *Store) manifestKey(generation string) string {
	return s.prefix + "gen:" + generation + ":manifest"
}
func (s *Store) chunkKey(generation string, index int) string {
	return fmt.Sprintf("%sgen:%s:chunk:%d", s.prefix, generation, index)
}
