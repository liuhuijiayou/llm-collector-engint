package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
)

const (
	defaultActorQueueCapacity = 64
	defaultActorMaxAttempts   = 5
	defaultActorIdleTimeout   = 5 * time.Minute
)

var errActorManagerClosed = errors.New("consumer: instance actor manager is closed")

// actorConfig keeps the asynchronous KV execution policy explicit and makes
// retry/lifecycle behavior independently testable.
type actorConfig struct {
	queueCapacity int
	maxAttempts   int
	retryInitial  time.Duration
	retryMax      time.Duration
	idleTimeout   time.Duration
}

func defaultActorConfig() actorConfig {
	return actorConfig{
		queueCapacity: defaultActorQueueCapacity,
		maxAttempts:   defaultActorMaxAttempts,
		retryInitial:  retryInitialDelay,
		retryMax:      retryMaxDelay,
		idleTimeout:   defaultActorIdleTimeout,
	}
}

func (c actorConfig) withDefaults() actorConfig {
	defaults := defaultActorConfig()
	if c.queueCapacity <= 0 {
		c.queueCapacity = defaults.queueCapacity
	}
	if c.maxAttempts <= 0 {
		c.maxAttempts = defaults.maxAttempts
	}
	if c.retryInitial <= 0 {
		c.retryInitial = defaults.retryInitial
	}
	if c.retryMax <= 0 {
		c.retryMax = defaults.retryMax
	}
	if c.idleTimeout <= 0 {
		c.idleTimeout = defaults.idleTimeout
	}
	return c
}

type actorCommand struct {
	event preparedEvent
	stop  bool
}

// instanceActor serializes every KV message belonging to one InstanceName.
// AttnDPRanks under the same instance deliberately share the same mailbox.
type instanceActor struct {
	name      string
	manager   *instanceActorManager
	commands  chan actorCommand
	sendMu    sync.Mutex
	accepting bool
}

// instanceActorManager transfers KV ownership from the Kafka callback to a
// bounded per-instance mailbox. Once Submit succeeds the callback may return
// and Kafka may mark the record before the actor applies it; this is an
// intentional best-effort delivery boundary.
type instanceActorManager struct {
	mu        sync.Mutex
	actors    map[string]*instanceActor
	accepting bool
	config    actorConfig
	handle    func(preparedEvent) events.Result
	isLeader  func() bool

	submitStopped chan struct{}
	abort         chan struct{}
	stopSubmit    sync.Once
	abortOnce     sync.Once
	wg            sync.WaitGroup
}

func newInstanceActorManager(config actorConfig, handle func(preparedEvent) events.Result, isLeader func() bool) *instanceActorManager {
	return &instanceActorManager{
		actors:        make(map[string]*instanceActor),
		accepting:     true,
		config:        config.withDefaults(),
		handle:        handle,
		isLeader:      isLeader,
		submitStopped: make(chan struct{}),
		abort:         make(chan struct{}),
	}
}

func (m *instanceActorManager) Submit(event preparedEvent) error {
	if event.instanceName == "" {
		return fmt.Errorf("consumer: KV event has no instance actor key")
	}

	// Lock coupling prevents an idle actor from retiring between lookup and
	// mailbox send. sendMu is held only for this actor, so a full hot mailbox
	// does not block submissions to unrelated instances.
	m.mu.Lock()
	if !m.accepting {
		m.mu.Unlock()
		return errActorManagerClosed
	}
	actor := m.actors[event.instanceName]
	if actor == nil {
		actor = &instanceActor{
			name:      event.instanceName,
			manager:   m,
			commands:  make(chan actorCommand, m.config.queueCapacity),
			accepting: true,
		}
		m.actors[event.instanceName] = actor
		m.wg.Add(1)
		go actor.run()
	}
	actor.sendMu.Lock()
	m.mu.Unlock()
	defer actor.sendMu.Unlock()
	if !actor.accepting {
		return errActorManagerClosed
	}
	select {
	case actor.commands <- actorCommand{event: event}:
		return nil
	case <-m.submitStopped:
		return errActorManagerClosed
	}
}

func (a *instanceActor) run() {
	defer a.manager.wg.Done()
	timer := time.NewTimer(a.manager.config.idleTimeout)
	defer timer.Stop()

	for {
		select {
		case command := <-a.commands:
			if command.stop {
				return
			}
			a.process(command.event)
			resetTimer(timer, a.manager.config.idleTimeout)
		case <-timer.C:
			if a.manager.retire(a) {
				return
			}
			timer.Reset(a.manager.config.idleTimeout)
		case <-a.manager.abort:
			return
		}
	}
}

func (a *instanceActor) process(event preparedEvent) {
	delay := a.manager.config.retryInitial
	for attempt := 1; attempt <= a.manager.config.maxAttempts; attempt++ {
		if a.manager.isLeader != nil && !a.manager.isLeader() {
			slog.Warn("drop queued KV event after leader lease loss",
				"instance", a.name, "attempt", attempt)
			return
		}

		result := a.manager.handle(event)
		switch result.Disposition {
		case events.Ack:
			return
		case events.Drop:
			slog.Error("drop queued KV event",
				"instance", a.name, "error", result.Err)
			return
		case events.Retry:
			// Retry below unless the configured attempt budget is exhausted.
		default:
			result.Err = fmt.Errorf("invalid Kafka event disposition %d", result.Disposition)
		}

		if attempt == a.manager.config.maxAttempts {
			slog.Error("drop queued KV event after retry budget exhausted",
				"instance", a.name, "attempts", attempt, "error", result.Err)
			return
		}
		slog.Warn("retry queued KV event",
			"instance", a.name, "error", result.Err,
			"attempt", attempt, "retry_after", delay)
		if !a.wait(delay) {
			return
		}
		delay = min(delay*2, a.manager.config.retryMax)
	}
}

func (a *instanceActor) wait(delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-a.manager.abort:
		return false
	}
}

func (m *instanceActorManager) retire(actor *instanceActor) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	actor.sendMu.Lock()
	defer actor.sendMu.Unlock()

	if !m.accepting || m.actors[actor.name] != actor || len(actor.commands) != 0 {
		return false
	}
	actor.accepting = false
	delete(m.actors, actor.name)
	return true
}

func (m *instanceActorManager) Close(ctx context.Context) error {
	m.mu.Lock()
	if !m.accepting {
		m.mu.Unlock()
		return nil
	}
	m.accepting = false
	m.stopSubmit.Do(func() { close(m.submitStopped) })
	actors := make([]*instanceActor, 0, len(m.actors))
	for _, actor := range m.actors {
		actor.sendMu.Lock()
		actor.accepting = false
		actor.sendMu.Unlock()
		actors = append(actors, actor)
	}
	m.mu.Unlock()

	// No successful Submit can occur after accepting becomes false. A stop
	// command therefore sits behind every accepted task and makes shutdown drain
	// each mailbox in FIFO order.
	for _, actor := range actors {
		select {
		case actor.commands <- actorCommand{stop: true}:
		case <-ctx.Done():
			m.abortOnce.Do(func() { close(m.abort) })
			return ctx.Err()
		}
	}

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		m.abortOnce.Do(func() { close(m.abort) })
		return ctx.Err()
	}
}

func resetTimer(timer *time.Timer, duration time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(duration)
}
