package kvcache

import (
	"errors"
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"github.com/vmihailenco/msgpack/v5"
)

func TestHandleSequenceCursorLifecycle(t *testing.T) {
	svc := New(nil)
	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}

	// A new stream must start from an isolated AllBlocksCleared clear barrier.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 10)

	// A continuous event is applied and committed.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 11)
	assertServiceMatch(t, svc, WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}, 1)

	// Duplicate delivery is acknowledged without advancing.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 11)

	// Missing 12 marks only this stream stale and does not advance the cursor.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 13, 0,
		[]interface{}{storedEvent(103, int64Ptr(102))})), events.Ack)
	assertCursor(t, svc, key, cursor.StateStale, 11)

	// Ordinary events remain ignored while stale.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 14, 0,
		[]interface{}{storedEvent(104, int64Ptr(103))})), events.Ack)
	assertCursor(t, svc, key, cursor.StateStale, 11)

	// A restart clear barrier is evaluated before sequence rollback and recovers the stream.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 1)
	if matches := svc.MatchPrefix(testModelName, []PrefixHash{101}).Matches; len(matches) != 0 {
		t.Fatalf("clear barrier left cache placements: %+v", matches)
	}
}

func TestHandleParentConflictMarksStreamStale(t *testing.T) {
	svc := New(nil)
	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, int64Ptr(100))})), events.Ack)

	result := handle(svc, testMessage(t, "engine-a", 12, 0,
		[]interface{}{storedEvent(101, int64Ptr(999))}))
	if result.Disposition != events.Drop || !errors.Is(result.Err, ErrParentConflict) {
		t.Fatalf("conflict result=%+v, want parent-conflict Drop", result)
	}
	assertCursor(t, svc, key, cursor.StateStale, 11)
	assertServiceMatch(t, svc, worker, 1)
}

func TestHandleMaintainsIndependentRankCursors(t *testing.T) {
	svc := New(nil)
	for rank, sequence := range map[int]uint64{0: 10, 1: 20} {
		assertDisposition(t, handle(svc, testMessage(t, "engine-a", sequence, rank,
			[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	}

	// rank 0 becomes stale, rank 1 remains healthy and can advance.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 13, 0,
		[]interface{}{storedEvent(103, int64Ptr(102))})), events.Ack)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 21, 1,
		[]interface{}{storedEvent(201, nil)})), events.Ack)
	assertCursor(t, svc, cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}, cursor.StateStale, 10)
	assertCursor(t, svc, cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 1}, cursor.StateHealthy, 21)
}

func TestHandleRejectsMixedClearBarrierAndMarksStale(t *testing.T) {
	svc := New(nil)
	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)

	result := handle(svc, testMessage(t, "engine-a", 11, 0, []interface{}{
		[]interface{}{"AllBlocksCleared"},
		storedEvent(101, nil),
	}))
	if result.Disposition != events.Drop || result.Err == nil {
		t.Fatalf("mixed clear barrier result=%+v, want drop with error", result)
	}
	assertCursor(t, svc, key, cursor.StateStale, 10)
}

// handle 以 leader 身份调用 Service.Handle。isLeader 目前不改变 Layer C/D 行为
// （二者只操作本地内存状态），待 Layer E Redis Sink 落地后再补非 leader 用例。
func handle(svc *Service, msg events.KafkaKVEventMessage) events.Result {
	return svc.Handle(msg, true)
}

func testMessage(t *testing.T, instance string, sequence uint64, rank int, batchEvents []interface{}) events.KafkaKVEventMessage {
	t.Helper()
	payload, err := msgpack.Marshal([]interface{}{1.0, batchEvents, rank})
	if err != nil {
		t.Fatal(err)
	}
	return events.KafkaKVEventMessage{ModelName: testModelName, InstanceName: instance, Sequence: sequence, Payload: payload}
}

func storedEvent(hash int64, parent *int64) []interface{} {
	var rawParent interface{}
	if parent != nil {
		rawParent = *parent
	}
	return []interface{}{"BlockStored", []int64{hash}, rawParent, []uint32{1}, 16, nil, "GPU"}
}

func removedEvent(hash int64) []interface{} {
	return []interface{}{"BlockRemoved", []int64{hash}, "GPU"}
}

func int64Ptr(value int64) *int64 { return &value }

func assertServiceMatch(t *testing.T, svc *Service, worker WorkerKey, blocks int) {
	t.Helper()
	matches := svc.MatchPrefix(testModelName, []PrefixHash{101}).Matches
	if len(matches) != 1 || matches[0].Worker != worker || matches[0].MatchedBlocks != blocks {
		t.Fatalf("matches=%+v, want worker=%+v blocks=%d", matches, worker, blocks)
	}
}

func assertDisposition(t *testing.T, result events.Result, want events.Disposition) {
	t.Helper()
	if result.Disposition != want {
		t.Fatalf("result=%+v, want disposition %v", result, want)
	}
}

func assertCursor(t *testing.T, svc *Service, key cursor.Key, state cursor.State, sequence uint64) {
	t.Helper()
	got := svc.cursors.Snapshot(key)
	if got.State != state || got.LastSequence != sequence {
		t.Fatalf("cursor[%+v]=%+v, want state=%v sequence=%d", key, got, state, sequence)
	}
}
