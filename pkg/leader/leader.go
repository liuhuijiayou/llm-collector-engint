// Package leader provides a Redis lease for Lucario's event leader.
package leader

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
)

const renewScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE", KEYS[1], ARGV[2]) else return 0 end`
const releaseScript = `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`

const RedisKey = "lucario:leader"

var errLeaseLost = errors.New("leader lease lost")

type renewResult struct {
	ok  bool
	err error
}

type Elector struct {
	backend leaseBackend
	key     string
	lease   time.Duration
	renew   time.Duration
}

type leaseBackend interface {
	acquire(key, token string, lease time.Duration) (bool, error)
	renew(key, token string, lease time.Duration) (bool, error)
	release(key, token string) error
}

type redisLeaseBackend struct {
	client *redis.Client
}

func (b redisLeaseBackend) acquire(key, token string, lease time.Duration) (bool, error) {
	return b.client.GetClient().SetNX(key, token, lease).Result()
}

func (b redisLeaseBackend) renew(key, token string, lease time.Duration) (bool, error) {
	result, err := b.client.GetClient().Eval(renewScript, []string{key}, token, lease.Milliseconds()).Int64()
	return result == 1, err
}

func (b redisLeaseBackend) release(key, token string) error {
	_, err := b.client.GetClient().Eval(releaseScript, []string{key}, token).Int64()
	return err
}

func New(redis *redis.Client, key string, lease, renew time.Duration) (*Elector, error) {
	if key == "" || lease <= renew || renew <= 0 {
		return nil, fmt.Errorf("invalid leader lease configuration")
	}
	return &Elector{backend: redisLeaseBackend{client: redis}, key: key, lease: lease, renew: renew}, nil
}

// Run publishes each conservative local lease deadline. Lease loss clears the
// deadline and starts a new election.
func (e *Elector) Run(ctx context.Context, onLease func(time.Time), onLeaseLost func()) error {
	for ctx.Err() == nil {
		token, err := newToken()
		if err != nil {
			slog.Error("generate leader token", "error", err)
			if !wait(ctx, time.Second) {
				break
			}
			continue
		}
		acquireStarted := time.Now()
		acquired, err := e.backend.acquire(e.key, token, e.lease)
		if ctx.Err() != nil {
			if err == nil && acquired {
				e.release(token)
			}
			break
		}
		if err != nil {
			slog.Error("acquire leader lease", "error", err)
		} else if acquired {
			deadline := acquireStarted.Add(e.lease)
			if !time.Now().Before(deadline) {
				e.release(token)
				slog.Error("acquired leader lease after local deadline", "key", e.key)
			} else {
				err = e.runEpoch(ctx, token, deadline, onLease, onLeaseLost)
				if !errors.Is(err, errLeaseLost) {
					return err
				}
				slog.Error("leader epoch lost", "error", err)
			}
		}
		if !wait(ctx, time.Second) {
			break
		}
	}
	return nil
}

func (e *Elector) runEpoch(ctx context.Context, token string, deadline time.Time, onLease func(time.Time), onLeaseLost func()) error {
	slog.Info("leader lease acquired", "key", e.key)
	onLease(deadline)
	ticker := time.NewTicker(e.renew)
	defer ticker.Stop()
	deadlineTimer := time.NewTimer(time.Until(deadline))
	defer deadlineTimer.Stop()
	lose := func(err error) error {
		onLeaseLost()
		e.release(token)
		return fmt.Errorf("%w: %v", errLeaseLost, err)
	}
	for {
		select {
		case <-ctx.Done():
			e.release(token)
			return nil
		case <-deadlineTimer.C:
			return lose(fmt.Errorf("local leader lease deadline exceeded"))
		case <-ticker.C:
			renewStarted := time.Now()
			result := make(chan renewResult, 1)
			go func() {
				ok, err := e.backend.renew(e.key, token, e.lease)
				result <- renewResult{ok: ok, err: err}
			}()
			select {
			case <-ctx.Done():
				e.release(token)
				return nil
			case <-deadlineTimer.C:
				return lose(fmt.Errorf("local leader lease deadline exceeded"))
			case renewed := <-result:
				if renewed.err != nil {
					return lose(renewed.err)
				}
				if !renewed.ok {
					return lose(fmt.Errorf("leader lease no longer owned"))
				}
				deadline = renewStarted.Add(e.lease)
				if !time.Now().Before(deadline) {
					return lose(fmt.Errorf("renewed leader lease after local deadline"))
				}
				onLease(deadline)
				resetTimer(deadlineTimer, time.Until(deadline))
			}
		}
	}
}

func (e *Elector) release(token string) {
	if err := e.backend.release(e.key, token); err != nil {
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

func resetTimer(timer *time.Timer, delay time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(delay)
}
