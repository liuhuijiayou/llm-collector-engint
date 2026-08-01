package leader

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeLeaseBackend struct {
	mu        sync.Mutex
	acquired  bool
	renewed   bool
	releases  int
	onRelease func()
}

type blockingAcquireBackend struct {
	started  chan struct{}
	proceed  chan struct{}
	releases atomic.Int32
}

type blockingRenewBackend struct {
	renewStarted chan struct{}
	renewProceed chan struct{}
	releases     atomic.Int32
}

func (*blockingRenewBackend) acquire(string, string, time.Duration) (bool, error) {
	return true, nil
}

func (b *blockingRenewBackend) renew(string, string, time.Duration) (bool, error) {
	close(b.renewStarted)
	<-b.renewProceed
	return true, nil
}

func (b *blockingRenewBackend) release(string, string) error {
	b.releases.Add(1)
	return nil
}

func (b *blockingAcquireBackend) acquire(string, string, time.Duration) (bool, error) {
	close(b.started)
	<-b.proceed
	return true, nil
}

func (*blockingAcquireBackend) renew(string, string, time.Duration) (bool, error) {
	return true, nil
}

func (b *blockingAcquireBackend) release(string, string) error {
	b.releases.Add(1)
	return nil
}

func (b *fakeLeaseBackend) acquire(string, string, time.Duration) (bool, error) {
	return b.acquired, nil
}

func (b *fakeLeaseBackend) renew(string, string, time.Duration) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.renewed, nil
}

func (b *fakeLeaseBackend) setRenewed(renewed bool) {
	b.mu.Lock()
	b.renewed = renewed
	b.mu.Unlock()
}

func (b *fakeLeaseBackend) release(string, string) error {
	b.mu.Lock()
	b.releases++
	onRelease := b.onRelease
	b.mu.Unlock()
	if onRelease != nil {
		onRelease()
	}
	return nil
}

func (b *fakeLeaseBackend) releaseCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.releases
}

func TestElectorShutdownReleasesLease(t *testing.T) {
	backend := &fakeLeaseBackend{acquired: true, renewed: true}
	elector := &Elector{backend: backend, key: RedisKey, lease: time.Second, renew: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- elector.Run(ctx, func(time.Time) {
			close(started)
		}, func() {})
	}()
	<-started
	cancel()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if backend.releaseCount() != 1 {
		t.Fatalf("releases = %d, want 1", backend.releaseCount())
	}
}

func TestElectorShutdownDuringAcquireDoesNotStartEpoch(t *testing.T) {
	backend := &blockingAcquireBackend{started: make(chan struct{}), proceed: make(chan struct{})}
	elector := &Elector{backend: backend, key: RedisKey, lease: time.Second, renew: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	var started atomic.Bool
	result := make(chan error, 1)
	go func() {
		result <- elector.Run(ctx, func(time.Time) {
			started.Store(true)
		}, func() {})
	}()
	<-backend.started
	cancel()
	close(backend.proceed)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if started.Load() {
		t.Fatal("leader epoch started after shutdown")
	}
	if got := backend.releases.Load(); got != 1 {
		t.Fatalf("releases = %d, want 1", got)
	}
}

func TestElectorDoesNotStartEpochAfterLocalAcquireDeadline(t *testing.T) {
	backend := &blockingAcquireBackend{started: make(chan struct{}), proceed: make(chan struct{})}
	elector := &Elector{backend: backend, key: RedisKey, lease: 20 * time.Millisecond, renew: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started atomic.Bool
	result := make(chan error, 1)
	go func() {
		result <- elector.Run(ctx, func(time.Time) {
			started.Store(true)
		}, func() {})
	}()
	<-backend.started
	time.Sleep(30 * time.Millisecond)
	close(backend.proceed)
	deadline := time.After(time.Second)
	for backend.releases.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("expired acquired lease was not released")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if started.Load() {
		t.Fatal("leader epoch started after local acquire deadline")
	}
}

func TestElectorReacquiresAfterLeaseLoss(t *testing.T) {
	backend := &fakeLeaseBackend{acquired: true, renewed: false}
	elector := &Elector{backend: backend, key: RedisKey, lease: time.Second, renew: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	var epochs atomic.Int32
	var losses atomic.Int32
	err := elector.Run(ctx, func(time.Time) {
		if epochs.Add(1) == 2 {
			cancel()
		}
	}, func() {
		losses.Add(1)
		backend.setRenewed(true)
	})
	if err != nil {
		t.Fatal(err)
	}
	if epochs.Load() != 2 || losses.Load() != 1 {
		t.Fatalf("epochs = %d, losses = %d", epochs.Load(), losses.Load())
	}
	if backend.releaseCount() != 2 {
		t.Fatalf("releases = %d, want 2", backend.releaseCount())
	}
}

func TestElectorSuccessfulRenewExtendsLocalDeadline(t *testing.T) {
	backend := &fakeLeaseBackend{acquired: true, renewed: true}
	elector := &Elector{backend: backend, key: RedisKey, lease: 100 * time.Millisecond, renew: 10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	var startOnce sync.Once
	var losses atomic.Int32
	result := make(chan error, 1)
	go func() {
		result <- elector.Run(ctx, func(time.Time) {
			startOnce.Do(func() { close(started) })
		}, func() { losses.Add(1) })
	}()
	<-started
	time.Sleep(250 * time.Millisecond)
	cancel()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if losses.Load() != 0 {
		t.Fatalf("lease losses = %d, want 0", losses.Load())
	}
}

func TestElectorLosesLeaseWhileRenewIsBlocked(t *testing.T) {
	backend := &blockingRenewBackend{renewStarted: make(chan struct{}), renewProceed: make(chan struct{})}
	elector := &Elector{backend: backend, key: RedisKey, lease: 50 * time.Millisecond, renew: 5 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	lost := make(chan struct{})
	var deadline atomic.Int64
	result := make(chan error, 1)
	go func() {
		result <- elector.Run(ctx, func(value time.Time) {
			deadline.Store(value.UnixNano())
			close(started)
		}, func() {
			deadline.Store(0)
			close(lost)
			cancel()
		})
	}()
	<-started
	<-backend.renewStarted
	select {
	case <-lost:
	case <-time.After(time.Second):
		t.Fatal("leader lease did not expire while renew was blocked")
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	close(backend.renewProceed)
	if got := backend.releases.Load(); got != 1 {
		t.Fatalf("releases = %d, want 1", got)
	}
	if deadline.Load() != 0 {
		t.Fatal("leader deadline remained active after lease loss")
	}
}
