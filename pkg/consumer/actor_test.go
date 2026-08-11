package consumer

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
)

func fastActorConfig() actorConfig {
	return actorConfig{
		queueCapacity: 4,
		maxAttempts:   3,
		retryInitial:  time.Millisecond,
		retryMax:      time.Millisecond,
		idleTimeout:   time.Minute,
	}
}

func actorEvent(instanceName string, handle func() events.Result) preparedEvent {
	return preparedEvent{
		actorKey: kvActorKey(instanceName),
		handle:   handle,
	}
}

func closeActorManager(t *testing.T, manager *eventActorManager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := manager.Close(ctx); err != nil {
		t.Fatalf("close actor manager: %v", err)
	}
}

func TestEngineMetricsActorKeyUsesFixedShard(t *testing.T) {
	key := engineMetricsActorKey("cluster-a", "uid-a", engineMetricsActorShards)
	if key != engineMetricsActorKey("cluster-a", "uid-a", engineMetricsActorShards) {
		t.Fatal("engine metrics actor key is not stable")
	}
	shard, err := strconv.Atoi(key.routingKey)
	if err != nil || shard < 0 || shard >= engineMetricsActorShards {
		t.Fatalf("metrics shard = %q", key.routingKey)
	}
}

func TestEventActorSerializesSameKey(t *testing.T) {
	manager := newEventActorManager(fastActorConfig(), handlePrepared, func() bool { return true })
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})

	if err := manager.Submit(actorEvent("instance-a", func() events.Result {
		close(firstStarted)
		<-releaseFirst
		return events.Result{Disposition: events.Ack}
	})); err != nil {
		t.Fatal(err)
	}
	if err := manager.Submit(actorEvent("instance-a", func() events.Result {
		close(secondStarted)
		return events.Result{Disposition: events.Ack}
	})); err != nil {
		t.Fatal(err)
	}

	<-firstStarted
	select {
	case <-secondStarted:
		t.Fatal("second task for the same instance started concurrently")
	default:
	}
	close(releaseFirst)
	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("second task did not start after the first completed")
	}
	closeActorManager(t, manager)
}

func TestEventActorsRunDifferentKeysConcurrently(t *testing.T) {
	manager := newEventActorManager(fastActorConfig(), handlePrepared, func() bool { return true })
	started := make(chan string, 2)
	release := make(chan struct{})
	handle := func(instance string) func() events.Result {
		return func() events.Result {
			started <- instance
			<-release
			return events.Result{Disposition: events.Ack}
		}
	}
	if err := manager.Submit(actorEvent("instance-a", handle("instance-a"))); err != nil {
		t.Fatal(err)
	}
	if err := manager.Submit(actorEvent("instance-b", handle("instance-b"))); err != nil {
		t.Fatal(err)
	}

	seen := map[string]bool{}
	for range 2 {
		select {
		case instance := <-started:
			seen[instance] = true
		case <-time.After(time.Second):
			t.Fatalf("actors did not run concurrently; started=%v", seen)
		}
	}
	close(release)
	closeActorManager(t, manager)
}

func TestEventActorDropsAfterRetryBudgetAndContinues(t *testing.T) {
	manager := newEventActorManager(fastActorConfig(), handlePrepared, func() bool { return true })
	var attempts atomic.Int32
	nextHandled := make(chan struct{})
	if err := manager.Submit(actorEvent("instance-a", func() events.Result {
		attempts.Add(1)
		return events.Result{Disposition: events.Retry, Err: errors.New("transient")}
	})); err != nil {
		t.Fatal(err)
	}
	if err := manager.Submit(actorEvent("instance-a", func() events.Result {
		close(nextHandled)
		return events.Result{Disposition: events.Ack}
	})); err != nil {
		t.Fatal(err)
	}

	select {
	case <-nextHandled:
	case <-time.After(time.Second):
		t.Fatal("actor remained blocked after retry budget was exhausted")
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("retry attempts=%d, want 3", got)
	}
	closeActorManager(t, manager)
}

func TestEventActorDropsMetricsPanicWithoutRetry(t *testing.T) {
	manager := newEventActorManager(fastActorConfig(), handlePrepared, func() bool { return true })
	attempts := 0
	key := engineMetricsActorKey("cluster-a", "uid-a", engineMetricsActorShards)
	if err := manager.Submit(preparedEvent{
		actorKey: key,
		handle:   func() events.Result { attempts++; panic("boom") },
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	if err := manager.Submit(preparedEvent{
		actorKey: key,
		handle:   func() events.Result { close(done); return events.Result{Disposition: events.Ack} },
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("metrics panic stranded its mailbox")
	}
	if attempts != 1 {
		t.Fatalf("metrics panic attempts = %d, want 1", attempts)
	}
	closeActorManager(t, manager)
}

func TestEventActorKeepsMetricsIndependentFromKV(t *testing.T) {
	manager := newEventActorManager(fastActorConfig(), handlePrepared, func() bool { return true })
	kvStarted := make(chan struct{})
	releaseKV := make(chan struct{})
	if err := manager.Submit(actorEvent("instance-a", func() events.Result {
		close(kvStarted)
		<-releaseKV
		return events.Result{Disposition: events.Ack}
	})); err != nil {
		t.Fatal(err)
	}
	<-kvStarted

	metricsHandled := make(chan struct{})
	if err := manager.Submit(preparedEvent{
		actorKey: engineMetricsActorKey("cluster-a", "uid-a", engineMetricsActorShards),
		handle:   func() events.Result { close(metricsHandled); return events.Result{Disposition: events.Ack} },
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-metricsHandled:
	case <-time.After(time.Second):
		t.Fatal("metrics waited for unrelated KV handler")
	}
	close(releaseKV)
	closeActorManager(t, manager)
}

func TestAsyncDispatchReturnsAfterActorAcceptsTask(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	c := &Consumer{
		isLeader: func() bool { return true },
		handleKV: func(events.KafkaKVEventMessage, bool) events.Result {
			close(started)
			<-release
			return events.Result{Disposition: events.Ack}
		},
	}
	c.actors = newEventActorManager(fastActorConfig(), handlePrepared, c.leaderActive)

	value := mustEncodeKV(t, events.KafkaKVEventMessage{InstanceName: "instance-a", Payload: []byte("batch")})
	result := make(chan struct {
		mark bool
		err  error
	}, 1)
	go func() {
		mark, err := c.dispatchAsync(value)
		result <- struct {
			mark bool
			err  error
		}{mark: mark, err: err}
	}()

	select {
	case got := <-result:
		if got.err != nil || !got.mark {
			t.Fatalf("dispatchAsync() = mark=%v err=%v", got.mark, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("dispatchAsync waited for actor processing")
	}
	<-started
	close(release)
	closeActorManager(t, c.actors)
}

func TestAsyncDispatchMetricsReturnsAfterActorAcceptsTask(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	c := &Consumer{
		isLeader: func() bool { return true },
		handleMetrics: func(events.KafkaEngineMetricsEventMessage, bool) events.Result {
			close(started)
			<-release
			return events.Result{Disposition: events.Ack}
		},
	}
	c.actors = newEventActorManager(fastActorConfig(), handlePrepared, c.leaderActive)

	value := mustEncodeMetrics(t, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: "2026-08-11T00:00:00Z",
	})
	result := make(chan struct {
		mark bool
		err  error
	}, 1)
	go func() {
		mark, err := c.dispatchAsync(value)
		result <- struct {
			mark bool
			err  error
		}{mark: mark, err: err}
	}()
	select {
	case got := <-result:
		if got.err != nil || !got.mark {
			t.Fatalf("dispatchAsync() = mark=%v err=%v", got.mark, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("dispatchAsync waited for metrics processing")
	}
	<-started
	close(release)
	closeActorManager(t, c.actors)
}

func TestAsyncDispatchMetricsRejectsInactiveLeader(t *testing.T) {
	c := &Consumer{
		isLeader: func() bool { return false },
		handleMetrics: func(events.KafkaEngineMetricsEventMessage, bool) events.Result {
			return events.Result{Disposition: events.Ack}
		},
	}
	c.actors = newEventActorManager(fastActorConfig(), handlePrepared, c.leaderActive)
	value := mustEncodeMetrics(t, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: "2026-08-11T00:00:00Z",
	})
	mark, err := c.dispatchAsync(value)
	if mark || !errors.Is(err, kvcache.ErrLeaderLeaseLost) {
		t.Fatalf("dispatchAsync() = mark=%v err=%v", mark, err)
	}
	closeActorManager(t, c.actors)
}

func TestActorManagerCloseDrainsAcceptedTasks(t *testing.T) {
	manager := newEventActorManager(fastActorConfig(), handlePrepared, func() bool { return true })
	var mu sync.Mutex
	var handled []int
	for index := range 3 {
		index := index
		if err := manager.Submit(actorEvent("instance-a", func() events.Result {
			mu.Lock()
			handled = append(handled, index)
			mu.Unlock()
			return events.Result{Disposition: events.Ack}
		})); err != nil {
			t.Fatal(err)
		}
	}
	closeActorManager(t, manager)
	mu.Lock()
	defer mu.Unlock()
	if len(handled) != 3 || handled[0] != 0 || handled[1] != 1 || handled[2] != 2 {
		t.Fatalf("drained tasks=%v, want [0 1 2]", handled)
	}
}

func TestEventActorRetiresAfterIdleTimeout(t *testing.T) {
	config := fastActorConfig()
	config.idleTimeout = 5 * time.Millisecond
	manager := newEventActorManager(config, handlePrepared, func() bool { return true })
	handled := make(chan struct{})
	if err := manager.Submit(actorEvent("instance-a", func() events.Result {
		close(handled)
		return events.Result{Disposition: events.Ack}
	})); err != nil {
		t.Fatal(err)
	}
	<-handled

	deadline := time.Now().Add(time.Second)
	for {
		manager.mu.Lock()
		count := len(manager.actors)
		manager.mu.Unlock()
		if count == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("idle instance actor was not retired")
		}
		time.Sleep(time.Millisecond)
	}
	closeActorManager(t, manager)
}
