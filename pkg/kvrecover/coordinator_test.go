package kvrecover

import (
	"context"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvevent"
)

// fakeProgress 模拟 Kafka 消费进度。
type fakeProgress struct {
	expected   int
	partitions map[int32]PartitionProgress
}

func (p fakeProgress) ProgressSnapshot() ProgressSnapshot {
	return ProgressSnapshot{ExpectedPartitions: p.expected, Partitions: p.partitions}
}

func completedProgress(expected int, states ...PartitionProgress) fakeProgress {
	partitions := make(map[int32]PartitionProgress, len(states))
	for index, state := range states {
		partitions[int32(index)] = state
	}
	return fakeProgress{expected: expected, partitions: partitions}
}

func newTestCoordinator(t *testing.T, h *harness, now time.Time) (*Coordinator, *kvcache.Cache, *cursor.Tracker) {
	t.Helper()
	cache := kvcache.NewCache()
	tracker := cursor.NewTracker()
	coordinator, err := NewCoordinator(h.loader, cache, tracker,
		CatchUpConfig{Freshness: 5 * time.Second, IdleTimeout: 3 * time.Second, PollInterval: time.Millisecond},
		func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	return coordinator, cache, tracker
}

func TestCoordinatorPhaseProgression(t *testing.T) {
	h := newHarness(t)
	now := time.Unix(1700000000, 0)
	coordinator, cache, tracker := newTestCoordinator(t, h, now)

	if coordinator.Phase() != PhaseIdle || coordinator.Ready() {
		t.Fatalf("initial phase=%v", coordinator.Phase())
	}

	source := kvcache.NewCache()
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	h.apply(t, source, worker, 11, stored([]int64{101}, nil, "GPU"))

	if err := coordinator.LoadSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	// 加载完成后进入 CatchUp，此时还不能对外服务。
	if coordinator.Phase() != PhaseCatchUp {
		t.Fatalf("phase=%v, want catchup", coordinator.Phase())
	}
	if coordinator.Ready() {
		t.Fatal("must not be ready before catch-up")
	}
	// 账本与游标都必须回填。
	if matches := cache.MatchPrefix(testModelName, []kvcache.PrefixHash{101}).Matches; len(matches) != 1 {
		t.Fatalf("cache was not restored: %+v", matches)
	}
	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-1", AttnDPRank: 0}
	if snapshot := tracker.Snapshot(key); snapshot.State != cursor.StateHealthy || snapshot.LastSequence != 11 {
		t.Fatalf("cursor=%+v, want healthy|11", snapshot)
	}

	// 最近消息足够新 → 判定追平。
	progress := completedProgress(1, PartitionProgress{
		Seen: true, MessageTime: now.Add(-time.Second), CompletedAt: now.Add(-time.Second),
	})
	if err := coordinator.WaitForCatchUp(context.Background(), progress); err != nil {
		t.Fatal(err)
	}
	if !coordinator.Ready() || coordinator.Phase() != PhaseReady {
		t.Fatalf("phase=%v, want ready", coordinator.Phase())
	}
}

func TestCoordinatorCaughtUpConditions(t *testing.T) {
	h := newHarness(t)
	now := time.Unix(1700000000, 0)
	coordinator, _, _ := newTestCoordinator(t, h, now)
	startedAt := now.Add(-10 * time.Second)

	for _, tc := range []struct {
		name     string
		progress fakeProgress
		want     bool
	}{
		{
			name:     "fresh message means live traffic",
			progress: completedProgress(1, PartitionProgress{Seen: true, MessageTime: now.Add(-2 * time.Second), CompletedAt: now}),
			want:     true,
		},
		{
			name:     "stale message but still arriving means replaying backlog",
			progress: completedProgress(1, PartitionProgress{Seen: true, MessageTime: now.Add(-time.Hour), CompletedAt: now}),
			want:     false,
		},
		{
			name:     "no new message for a while means partition drained",
			progress: completedProgress(1, PartitionProgress{Seen: true, MessageTime: now.Add(-time.Hour), CompletedAt: now.Add(-5 * time.Second)}),
			want:     true,
		},
		{
			name:     "never received anything and idle window elapsed",
			progress: fakeProgress{expected: 1},
			want:     true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := coordinator.caughtUp(tc.progress, startedAt); got != tc.want {
				t.Fatalf("caughtUp=%v, want %v", got, tc.want)
			}
		})
	}
}

func TestCoordinatorRequiresEveryPartitionToCatchUp(t *testing.T) {
	h := newHarness(t)
	now := time.Unix(1700000000, 0)
	coordinator, _, _ := newTestCoordinator(t, h, now)
	startedAt := now.Add(-10 * time.Second)

	progress := completedProgress(4,
		PartitionProgress{Seen: true, MessageTime: now.Add(-time.Second), CompletedAt: now},
		PartitionProgress{Seen: true, InFlight: true},
		PartitionProgress{Seen: true, MessageTime: now.Add(-time.Hour), CompletedAt: now},
		PartitionProgress{Seen: true, MessageTime: now.Add(-time.Second), CompletedAt: now},
	)
	if coordinator.caughtUp(progress, startedAt) {
		t.Fatal("fresh partitions hid an in-flight/backlogged partition")
	}

	progress.partitions[1] = PartitionProgress{Seen: true, MessageTime: now.Add(-time.Second), CompletedAt: now}
	progress.partitions[2] = PartitionProgress{Seen: true, MessageTime: now.Add(-time.Second), CompletedAt: now}
	if !coordinator.caughtUp(progress, startedAt) {
		t.Fatal("all four completed partitions should be caught up")
	}
}

// 从未收到消息且尚在 idle 窗口内时不能判为追平，
// 否则刚启动就 ready，snapshot 之后的积压还没重放。
func TestCoordinatorWaitsOutIdleWindowOnEmptyTopic(t *testing.T) {
	h := newHarness(t)
	now := time.Unix(1700000000, 0)
	coordinator, _, _ := newTestCoordinator(t, h, now)

	if coordinator.caughtUp(fakeProgress{expected: 1}, now.Add(-time.Second)) {
		t.Fatal("must not be caught up before the idle window elapses")
	}
	if !coordinator.caughtUp(fakeProgress{expected: 1}, now.Add(-4*time.Second)) {
		t.Fatal("must be caught up once the idle window elapses")
	}
}

func TestCoordinatorWaitForCatchUpHonorsContext(t *testing.T) {
	h := newHarness(t)
	now := time.Unix(1700000000, 0)
	coordinator, _, _ := newTestCoordinator(t, h, now)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// 处于「有积压」状态，永远不会自然追平。
	progress := completedProgress(1, PartitionProgress{Seen: true, MessageTime: now.Add(-time.Hour), CompletedAt: now})
	if err := coordinator.WaitForCatchUp(ctx, progress); err == nil {
		t.Fatal("expected context cancellation")
	}
	if coordinator.Ready() {
		t.Fatal("must not be ready after cancellation")
	}
}

// LoadSnapshot 必须在 consumer 启动前调用：Cache 非空时应报错而非静默覆盖。
func TestLoadSnapshotRejectsNonEmptyCache(t *testing.T) {
	h := newHarness(t)
	now := time.Unix(1700000000, 0)
	coordinator, cache, _ := newTestCoordinator(t, h, now)

	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}
	if _, err := cache.ApplyBatch(testModelName, worker, kvevent.KVEventBatch{
		Events: []kvevent.KVEvent{stored([]int64{101}, nil, "GPU")},
	}); err != nil {
		t.Fatal(err)
	}

	if err := coordinator.LoadSnapshot(context.Background()); err == nil {
		t.Fatal("expected LoadSnapshot to reject a populated cache")
	}
}

func TestMarkReadySkipsRecovery(t *testing.T) {
	h := newHarness(t)
	coordinator, _, _ := newTestCoordinator(t, h, time.Unix(1700000000, 0))
	coordinator.MarkReady()
	if !coordinator.Ready() {
		t.Fatal("MarkReady must make the coordinator ready")
	}
}

func TestPhaseString(t *testing.T) {
	for phase, want := range map[Phase]string{
		PhaseIdle:     "idle",
		PhaseSnapshot: "snapshot",
		PhaseCatchUp:  "catchup",
		PhaseReady:    "ready",
	} {
		if got := phase.String(); got != want {
			t.Errorf("Phase(%d)=%q, want %q", phase, got, want)
		}
	}
}

func TestNewCoordinatorValidatesDependencies(t *testing.T) {
	h := newHarness(t)
	if _, err := NewCoordinator(nil, kvcache.NewCache(), cursor.NewTracker(), CatchUpConfig{}, nil); err == nil {
		t.Fatal("expected loader validation")
	}
	if _, err := NewCoordinator(h.loader, nil, cursor.NewTracker(), CatchUpConfig{}, nil); err == nil {
		t.Fatal("expected cache validation")
	}
	if _, err := NewCoordinator(h.loader, kvcache.NewCache(), nil, CatchUpConfig{}, nil); err == nil {
		t.Fatal("expected cursors validation")
	}
}
