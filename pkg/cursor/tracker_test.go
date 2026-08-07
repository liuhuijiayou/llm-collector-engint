package cursor

import "testing"

func TestTrackerUsesFirstEventAsBestEffortBaseline(t *testing.T) {
	tracker := NewTracker()
	key := Key{PodIP: "engine-a", RankID: 0}

	got := tracker.Evaluate(key, 1, false)
	if got.Decision != DecisionBaseline {
		t.Fatalf("decision=%v, want baseline", got.Decision)
	}
	if snapshot := tracker.Snapshot(key); snapshot.State != StateUninitialized || snapshot.LastSequence != 0 {
		t.Fatalf("snapshot=%+v, want uninitialized before commit", snapshot)
	}
	if err := tracker.CommitApply(got); err != nil {
		t.Fatal(err)
	}
	if snapshot := tracker.Snapshot(key); snapshot.State != StateHealthy || snapshot.LastSequence != 1 {
		t.Fatalf("snapshot=%+v, want healthy at one", snapshot)
	}
	if got = tracker.Evaluate(key, 2, false); got.Decision != DecisionApply {
		t.Fatalf("decision=%v, want apply", got.Decision)
	}
}

func TestTrackerAppliesContinuousSequencesAfterClearBarrier(t *testing.T) {
	tracker := NewTracker()
	key := Key{PodIP: "engine-a", RankID: 0}

	clearBarrier := tracker.Evaluate(key, 10, true)
	if clearBarrier.Decision != DecisionClearBarrier {
		t.Fatalf("decision=%v, want clear barrier", clearBarrier.Decision)
	}
	if err := tracker.CommitClearBarrier(clearBarrier); err != nil {
		t.Fatal(err)
	}

	apply := tracker.Evaluate(key, 11, false)
	if apply.Decision != DecisionApply {
		t.Fatalf("decision=%v, want apply", apply.Decision)
	}
	// Evaluate must not advance the committed cursor before Layer D succeeds.
	if snapshot := tracker.Snapshot(key); snapshot.LastSequence != 10 {
		t.Fatalf("last=%d, want 10 before commit", snapshot.LastSequence)
	}
	if err := tracker.CommitApply(apply); err != nil {
		t.Fatal(err)
	}
	if snapshot := tracker.Snapshot(key); snapshot.State != StateHealthy || snapshot.LastSequence != 11 {
		t.Fatalf("snapshot=%+v, want healthy at 11", snapshot)
	}
}

func TestTrackerSkipsDuplicate(t *testing.T) {
	tracker := healthyTracker(t, Key{PodIP: "engine-a", RankID: 0}, 10)
	got := tracker.Evaluate(Key{PodIP: "engine-a", RankID: 0}, 10, false)
	if got.Decision != DecisionDuplicate {
		t.Fatalf("decision=%v, want duplicate", got.Decision)
	}
}

func TestTrackerGapAdvancesOnlyAfterCommit(t *testing.T) {
	tracker := NewTracker()
	rank0 := Key{PodIP: "engine-a", RankID: 0}
	rank1 := Key{PodIP: "engine-a", RankID: 1}
	commitClearBarrier(t, tracker, rank0, 10)
	commitClearBarrier(t, tracker, rank1, 20)

	gap := tracker.Evaluate(rank0, 13, false)
	if gap.Decision != DecisionGap || gap.MissingStart != 11 || gap.MissingEnd != 12 {
		t.Fatalf("gap=%+v", gap)
	}
	if snapshot := tracker.Snapshot(rank0); snapshot.State != StateHealthy || snapshot.LastSequence != 10 {
		t.Fatalf("rank0 snapshot=%+v", snapshot)
	}
	if err := tracker.CommitApply(gap); err != nil {
		t.Fatal(err)
	}
	if snapshot := tracker.Snapshot(rank0); snapshot.State != StateHealthy || snapshot.LastSequence != 13 {
		t.Fatalf("rank0 snapshot=%+v, want healthy at 13", snapshot)
	}
	if got := tracker.Evaluate(rank0, 14, false); got.Decision != DecisionApply {
		t.Fatalf("rank0 decision=%v, want apply", got.Decision)
	}
	if got := tracker.Evaluate(rank1, 21, false); got.Decision != DecisionApply {
		t.Fatalf("rank1 decision=%v, want apply", got.Decision)
	}
}

func TestClearBarrierAllowsSequenceResetAfterGap(t *testing.T) {
	tracker := NewTracker()
	key := Key{PodIP: "engine-a", RankID: 0}
	commitClearBarrier(t, tracker, key, 100)
	gap := tracker.Evaluate(key, 103, false)
	if gap.Decision != DecisionGap {
		t.Fatalf("decision=%v, want gap", gap.Decision)
	}
	if err := tracker.CommitApply(gap); err != nil {
		t.Fatal(err)
	}

	// A restart clear barrier is recognized before duplicate/sequence rollback checks.
	clearBarrier := tracker.Evaluate(key, 1, true)
	if clearBarrier.Decision != DecisionClearBarrier {
		t.Fatalf("decision=%v, want clear barrier", clearBarrier.Decision)
	}
	if err := tracker.CommitClearBarrier(clearBarrier); err != nil {
		t.Fatal(err)
	}
	if snapshot := tracker.Snapshot(key); snapshot.State != StateHealthy || snapshot.LastSequence != 1 {
		t.Fatalf("snapshot=%+v, want healthy at 1", snapshot)
	}
	if got := tracker.Evaluate(key, 2, false); got.Decision != DecisionApply {
		t.Fatalf("decision=%v, want apply", got.Decision)
	}
}

func TestSyntheticDoesNotRequireOrAdvanceCursor(t *testing.T) {
	tracker := NewTracker()
	key := Key{PodIP: "engine-a", RankID: 0}
	if got := tracker.Evaluate(key, 0, false); got.Decision != DecisionSynthetic {
		t.Fatalf("decision=%v, want synthetic", got.Decision)
	}
	if snapshot := tracker.Snapshot(key); snapshot.State != StateUninitialized {
		t.Fatalf("snapshot=%+v, want uninitialized", snapshot)
	}
}

func TestCommitApplyRejectsStaleCommit(t *testing.T) {
	tracker := NewTracker()
	key := Key{PodIP: "engine-a", RankID: 0}
	commitClearBarrier(t, tracker, key, 10)
	apply := tracker.Evaluate(key, 11, false)
	tracker.MarkStale(key)
	if err := tracker.CommitApply(apply); err == nil {
		t.Fatal("expected stale commit to fail")
	}
}

func TestCommitGapRejectsObsoleteEvaluation(t *testing.T) {
	tracker := healthyTracker(t, Key{PodIP: "engine-a", RankID: 0}, 10)
	key := Key{PodIP: "engine-a", RankID: 0}
	gap := tracker.Evaluate(key, 13, false)

	apply := tracker.Evaluate(key, 11, false)
	if err := tracker.CommitApply(apply); err != nil {
		t.Fatal(err)
	}
	if err := tracker.CommitApply(gap); err == nil {
		t.Fatal("expected obsolete gap evaluation to fail")
	}
}

func healthyTracker(t *testing.T, key Key, sequence uint64) *Tracker {
	t.Helper()
	tracker := NewTracker()
	commitClearBarrier(t, tracker, key, sequence)
	return tracker
}

func commitClearBarrier(t *testing.T, tracker *Tracker, key Key, sequence uint64) {
	t.Helper()
	clearBarrier := tracker.Evaluate(key, sequence, true)
	if err := tracker.CommitClearBarrier(clearBarrier); err != nil {
		t.Fatal(err)
	}
}
