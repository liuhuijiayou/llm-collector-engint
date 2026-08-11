package consumer

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
)

const (
	defaultActorQueueCapacity = 64
	defaultActorMaxAttempts   = 5
	defaultActorIdleTimeout   = 5 * time.Minute
)

var errActorManagerClosed = errors.New("consumer: event actor manager is closed")

// actorConfig keeps retry and lifecycle policy explicit and independently testable.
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

type actorKey struct {
	eventType  string
	routingKey string
}

func kvActorKey(instanceName string) actorKey {
	return actorKey{eventType: events.TypeKV, routingKey: instanceName}
}

func engineMetricsActorKey(clusterName, podUID string, shards uint32) actorKey {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(clusterName))
	_, _ = hasher.Write([]byte{0})
	_, _ = hasher.Write([]byte(podUID))
	return actorKey{
		eventType:  events.TypeEngineMetrics,
		routingKey: strconv.FormatUint(uint64(hasher.Sum32()%shards), 10),
	}
}

// eventActor serializes events with the same actor key.
type eventActor struct {
	key       actorKey
	manager   *eventActorManager
	commands  chan actorCommand
	sendMu    sync.Mutex
	accepting bool
}

// eventActorManager transfers event ownership from the Kafka callback to a
// bounded mailbox. Once Submit succeeds, Kafka may mark the record before the
// actor handles it; this is an intentional best-effort delivery boundary.
type eventActorManager struct {
	mu        sync.Mutex
	actors    map[actorKey]*eventActor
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

func newEventActorManager(config actorConfig, handle func(preparedEvent) events.Result, isLeader func() bool) *eventActorManager {
	return &eventActorManager{
		actors:        make(map[actorKey]*eventActor),
		accepting:     true,
		config:        config.withDefaults(),
		handle:        handle,
		isLeader:      isLeader,
		submitStopped: make(chan struct{}),
		abort:         make(chan struct{}),
	}
}

func (m *eventActorManager) Submit(event preparedEvent) error {
	if event.actorKey.eventType == "" || event.actorKey.routingKey == "" {
		return fmt.Errorf("consumer: event has no actor key")
	}

	// Lock coupling prevents an idle actor from retiring between lookup and
	// mailbox send. sendMu is held only for this actor, so a full hot mailbox
	// does not block concurrent submissions to unrelated keys.
	m.mu.Lock()
	if !m.accepting {
		m.mu.Unlock()
		return errActorManagerClosed
	}
	actor := m.actors[event.actorKey]
	if actor == nil {
		actor = &eventActor{
			key:       event.actorKey,
			manager:   m,
			commands:  make(chan actorCommand, m.config.queueCapacity),
			accepting: true,
		}
		m.actors[event.actorKey] = actor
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

func (a *eventActor) run() {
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

func (a *eventActor) process(event preparedEvent) {
	delay := a.manager.config.retryInitial
	for attempt := 1; attempt <= a.manager.config.maxAttempts; attempt++ {
		if a.manager.isLeader != nil && !a.manager.isLeader() {
			slog.Warn("drop queued event after leader lease loss",
				"event_type", event.actorKey.eventType, "actor_key", a.key.routingKey, "attempt", attempt)
			return
		}

		result := a.manager.handle(event)
		switch result.Disposition {
		case events.Ack:
			return
		case events.Drop:
			slog.Error("drop queued event",
				"event_type", event.actorKey.eventType, "actor_key", a.key.routingKey, "error", result.Err)
			return
		case events.Retry:
			// Handled below according to this event's retry policy.
		default:
			result.Err = fmt.Errorf("invalid Kafka event disposition %d", result.Disposition)
		}

		if attempt == a.manager.config.maxAttempts {
			slog.Error("drop queued event after retry budget exhausted",
				"event_type", event.actorKey.eventType, "actor_key", a.key.routingKey, "attempts", attempt, "error", result.Err)
			return
		}
		slog.Warn("retry queued event",
			"event_type", event.actorKey.eventType, "actor_key", a.key.routingKey, "error", result.Err,
			"attempt", attempt, "retry_after", delay)
		if !a.wait(delay) {
			return
		}
		delay = min(delay*2, a.manager.config.retryMax)
	}
}

func (a *eventActor) wait(delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-a.manager.abort:
		return false
	}
}

func (m *eventActorManager) retire(actor *eventActor) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	actor.sendMu.Lock()
	defer actor.sendMu.Unlock()

	if !m.accepting || m.actors[actor.key] != actor || len(actor.commands) != 0 {
		return false
	}
	actor.accepting = false
	delete(m.actors, actor.key)
	return true
}

func (m *eventActorManager) Close(ctx context.Context) error {
	m.mu.Lock()
	if !m.accepting {
		m.mu.Unlock()
		return nil
	}
	m.accepting = false
	m.stopSubmit.Do(func() { close(m.submitStopped) })
	actors := make([]*eventActor, 0, len(m.actors))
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
