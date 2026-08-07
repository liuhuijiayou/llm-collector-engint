package kvcache

const testModelName = "model-a"

var testModelKey = ModelKey{ModelName: testModelName, Role: ScheduleRoleUnspecified}

type testState struct {
	nodes        map[PrefixHash]*PrefixNode
	workerHashes map[WorkerKey]map[PrefixHash]struct{}
}

func testModelState(cache *Cache) *testState {
	nodes, workerHashes := cache.Snapshot(testModelName)
	return &testState{nodes: nodes, workerHashes: workerHashes}
}
