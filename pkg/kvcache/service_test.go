package kvcache

import (
	"errors"
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"github.com/vmihailenco/msgpack/v5"
)

func TestHandleSequenceCursorLifecycle(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}

	// A new stream must start from an isolated AllBlocksCleared clear barrier.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 10)

	// A continuous event is applied and committed.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 11)
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
	assertServicePlacements(t, svc, worker, 101)

	// Duplicate delivery is acknowledged without advancing.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 11)

	// Missing 12 is reported, but the independently useful placement is applied
	// and the cursor advances only after the batch succeeds.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 13, 0,
		[]interface{}{storedEvent(103, int64Ptr(102))})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 13)

	// Later ordinary events continue from the new best-effort baseline.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 14, 0,
		[]interface{}{storedEvent(104, int64Ptr(103))})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 14)
	assertServicePlacements(t, svc, worker, 103, 104)

	// A restart clear barrier is evaluated before sequence rollback and recovers the stream.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 1)
	assertServiceNoPlacements(t, svc, worker)
}

func TestHandleParentConflictMarksStreamStale(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}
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
	assertServicePlacements(t, svc, worker, 101)
}

func TestHandleMaintainsIndependentRankCursors(t *testing.T) {
	svc := newTestService()
	for rank, sequence := range map[int]uint64{0: 10, 1: 20} {
		assertDisposition(t, handle(svc, testMessage(t, "engine-a", sequence, rank,
			[]interface{}{[]interface{}{"AllBlocksCleared"}})), events.Ack)
	}

	// rank 0 jumps over a gap while rank 1 advances continuously.
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 13, 0,
		[]interface{}{storedEvent(103, int64Ptr(102))})), events.Ack)
	assertDisposition(t, handle(svc, testMessage(t, "engine-a", 21, 1,
		[]interface{}{storedEvent(201, nil)})), events.Ack)
	assertCursor(t, svc, cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}, cursor.StateHealthy, 13)
	assertCursor(t, svc, cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 1}, cursor.StateHealthy, 21)
}

func TestHandleRejectsMixedClearBarrierAndMarksStale(t *testing.T) {
	svc := newTestService()
	key := cursor.Key{ModelName: testModelName, PodIP: "engine-a", RankID: 0}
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

func TestHandleAppliesBatchEventsInOriginalOrder(t *testing.T) {
	worker := WorkerKey{PodIP: "engine-a", RankID: 0}

	t.Run("store then remove", func(t *testing.T) {
		svc := newTestService()
		assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0, []interface{}{
			storedEvent(101, nil),
			removedEvent(101),
		})), events.Ack)
		assertServiceNoPlacements(t, svc, worker)
	})

	t.Run("remove then store", func(t *testing.T) {
		svc := newTestService()
		assertDisposition(t, handle(svc, testMessage(t, "engine-a", 1, 0, []interface{}{
			removedEvent(101),
			storedEvent(101, nil),
		})), events.Ack)
		assertServicePlacements(t, svc, worker, 101)
	})
}

// TestHandleKeysWorkerByRealPodIP verifies that WorkerKey.PodIP comes from
// discovery's real Pod IP (RPC CacheCandidate.pod_ip), not the Kafka
// InstanceName (v2.cluster.pod_uid format). Uses distinct values so a
// regression that falls back to InstanceName fails loudly.
func TestHandleKeysWorkerByRealPodIP(t *testing.T) {
	svc := &Service{
		discovery: &stubDiscovery{
			instances: map[discovery.InstanceKey]discovery.Instance{
				{ClusterName: "cluster-a", PodUID: "pod-a"}: {
					ModelName:   testModelName,
					ClusterName: "cluster-a",
					PodUID:      "pod-a",
					Address:     "1.0.1.1:9000",
					PodIP:       "1.0.1.1",
					Role:        discovery.ScheduleRoleUnspecified,
				},
			},
		},
		cursors: cursor.NewTracker(),
		cache:   NewCache(),
	}
	msg := events.KafkaKVEventMessage{
		ClusterName:  "cluster-a",
		PodUID:       "pod-a",
		InstanceName: "v2.Y2x1c3Rlci1h.cG9kLWE",
		Sequence:     1,
		Payload: func() []byte {
			payload, err := msgpack.Marshal([]interface{}{1.0, []interface{}{storedEvent(101, nil)}, 0})
			if err != nil {
				t.Fatal(err)
			}
			return payload
		}(),
	}
	assertDisposition(t, svc.Handle(msg, true), events.Ack)

	wantKey := cursor.Key{ModelName: testModelName, PodIP: "1.0.1.1", RankID: 0}
	assertCursor(t, svc, wantKey, cursor.StateHealthy, 1)
	assertServicePlacements(t, svc, WorkerKey{PodIP: "1.0.1.1", RankID: 0}, 101)

	// The v2-format InstanceName must NOT appear as a worker key in the cache.
	for _, model := range []*ModelCache{svc.cache.getOrCreateModel(ModelKey{ModelName: testModelName, Role: ScheduleRoleUnspecified})} {
		if _, ok := model.findWorker(WorkerKey{PodIP: "v2.Y2x1c3Rlci1h.cG9kLWE", RankID: 0}); ok {
			t.Fatal("cursor/worker keyed by InstanceName instead of real PodIP")
		}
	}
}

// handle 以 leader 身份调用 Service.Handle。
func handle(svc *Service, msg events.KafkaKVEventMessage) events.Result {
	return svc.Handle(msg, true)
}

// stubDiscovery 实现 instanceLookup 接口，按 (ClusterName, PodUID) 返回预置的实例。
type stubDiscovery struct {
	instances map[discovery.InstanceKey]discovery.Instance
}

func (s *stubDiscovery) GetInstance(clusterName, podUID string) (discovery.Instance, bool) {
	instance, ok := s.instances[discovery.InstanceKey{ClusterName: clusterName, PodUID: podUID}]
	return instance, ok
}

// newTestService 返回一个带 stub discovery 的 Service，stub 把 (cluster-a, pod-*) 映射到 testModelName。
func newTestService() *Service {
	return &Service{
		discovery: &stubDiscovery{
			instances: map[discovery.InstanceKey]discovery.Instance{
				{ClusterName: "cluster-a", PodUID: "pod-a"}: {
					ModelName:   testModelName,
					ClusterName: "cluster-a",
					PodUID:      "pod-a",
					Address:     "engine-a:9000",
					PodIP:       "engine-a",
					Role:        discovery.ScheduleRoleUnspecified,
				},
			},
		},
		cursors: cursor.NewTracker(),
		cache:   NewCache(),
	}
}

func testMessage(t *testing.T, instance string, sequence uint64, rank int, batchEvents []interface{}) events.KafkaKVEventMessage {
	t.Helper()
	payload, err := msgpack.Marshal([]interface{}{1.0, batchEvents, rank})
	if err != nil {
		t.Fatal(err)
	}
	return events.KafkaKVEventMessage{ClusterName: "cluster-a", PodUID: "pod-a", InstanceName: instance, Sequence: sequence, Payload: payload}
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

func assertServicePlacements(t *testing.T, svc *Service, worker WorkerKey, hashes ...PrefixHash) {
	t.Helper()
	nodes, workerHashes := svc.Cache().Snapshot(testModelName)
	for _, hash := range hashes {
		node := nodes[hash]
		if node == nil || !nodeHasWorker(node, worker) {
			t.Fatalf("node %d has no placement for worker %+v: %+v", hash, worker, node)
		}
		if _, exists := workerHashes[worker][hash]; !exists {
			t.Fatalf("reverse index for worker %+v misses hash %d", worker, hash)
		}
	}
}

func assertServiceNoPlacements(t *testing.T, svc *Service, worker WorkerKey) {
	t.Helper()
	nodes, workerHashes := svc.Cache().Snapshot(testModelName)
	if len(workerHashes[worker]) != 0 {
		t.Fatalf("worker %+v still has reverse-index placements: %+v", worker, workerHashes[worker])
	}
	for hash, node := range nodes {
		if nodeHasWorker(node, worker) {
			t.Fatalf("node %d still has placement for worker %+v", hash, worker)
		}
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
