package kvsnapshot

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
)

var ErrSnapshotInProgress = errors.New("kvsnapshot: snapshot already in progress")

type Runner struct {
	store             *Store
	cache             *kvcache.Cache
	interval          time.Duration
	running           atomic.Bool
	attempts          atomic.Uint64
	succeeded         atomic.Uint64
	failed            atomic.Uint64
	skipped           atomic.Uint64
	lastDurationNanos atomic.Int64
}

type Stats struct {
	Attempts     uint64
	Succeeded    uint64
	Failed       uint64
	Skipped      uint64
	LastDuration time.Duration
}

func NewRunner(store *Store, cache *kvcache.Cache, interval time.Duration) (*Runner, error) {
	if store == nil || cache == nil {
		return nil, errors.New("kvsnapshot: store and cache are required")
	}
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return &Runner{store: store, cache: cache, interval: interval}, nil
}

// Run saves one generation per interval. If a manual or previous save is still
// running, the tick is skipped instead of starting overlapping full snapshots.
func (r *Runner) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.SaveNow(ctx); err != nil && !errors.Is(err, ErrSnapshotInProgress) && ctx.Err() == nil {
				slog.Error("periodic KV snapshot failed", "err", err)
			}
		}
	}
}

func (r *Runner) SaveNow(ctx context.Context) error {
	if !r.running.CompareAndSwap(false, true) {
		r.skipped.Add(1)
		return ErrSnapshotInProgress
	}
	defer r.running.Store(false)
	r.attempts.Add(1)
	started := time.Now()
	if err := r.store.Save(ctx, r.cache); err != nil {
		r.failed.Add(1)
		r.lastDurationNanos.Store(time.Since(started).Nanoseconds())
		return err
	}
	duration := time.Since(started)
	r.succeeded.Add(1)
	r.lastDurationNanos.Store(duration.Nanoseconds())
	slog.Info("KV snapshot saved", "elapsed", duration)
	return nil
}

func (r *Runner) Stats() Stats {
	return Stats{
		Attempts: r.attempts.Load(), Succeeded: r.succeeded.Load(),
		Failed: r.failed.Load(), Skipped: r.skipped.Load(),
		LastDuration: time.Duration(r.lastDurationNanos.Load()),
	}
}
