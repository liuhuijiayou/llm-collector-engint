// Package leader provides a Redis lease for Lucario's single active replica.
package leader

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
)

const renewScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE", KEYS[1], ARGV[2]) else return 0 end`
const releaseScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`

const RedisKey = "lucario:leader"

type Elector struct {
	redis *redis.Client
	key   string
	lease time.Duration
	renew time.Duration
}

func New(redis *redis.Client, key string, lease, renew time.Duration) (*Elector, error) {
	if key == "" || lease <= renew || renew <= 0 {
		return nil, fmt.Errorf("invalid leader lease configuration")
	}
	return &Elector{redis: redis, key: key, lease: lease, renew: renew}, nil
}

// Run invokes run only while this process holds the Redis lease.
// It returns when the leader epoch ends so the caller can fail closed.
func (e *Elector) Run(ctx context.Context, run func(context.Context) error, onLeaseLost func()) error {
	for ctx.Err() == nil {
		token, err := newToken()
		if err != nil {
			slog.Error("generate leader token", "error", err)
			if !wait(ctx, time.Second) {
				break
			}
			continue
		}
		acquired, err := e.redis.Commands().SetNX(e.key, token, e.lease).Result()
		if err != nil {
			slog.Error("acquire leader lease", "error", err)
		} else if acquired {
			return e.runEpoch(ctx, token, run, onLeaseLost)
		}
		if !wait(ctx, time.Second) {
			break
		}
	}
	return nil
}

func (e *Elector) runEpoch(ctx context.Context, token string, run func(context.Context) error, onLeaseLost func()) error {
	slog.Info("leader lease acquired", "key", e.key)
	epochCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(epochCtx) }()
	ticker := time.NewTicker(e.renew)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			cancel()
			e.release(token)
			return err
		case <-ctx.Done():
			cancel()
			for {
				select {
				case <-done:
					e.release(token)
					return nil
				case <-ticker.C:
					_, _ = e.redis.Commands().Eval(renewScript, []string{e.key}, token, e.lease.Milliseconds()).Int64()
				}
			}
		case <-ticker.C:
			ok, err := e.redis.Commands().Eval(renewScript, []string{e.key}, token, e.lease.Milliseconds()).Int64()
			if err == nil && ok == 1 {
				continue
			}
			if err == nil {
				err = fmt.Errorf("leader lease no longer owned")
			}
			onLeaseLost()
			cancel()
			<-done
			return err
		}
	}
}

func (e *Elector) release(token string) {
	if _, err := e.redis.Commands().Eval(releaseScript, []string{e.key}, token).Int64(); err != nil {
		slog.Error("release leader lease", "error", err)
	}
}

func newToken() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
