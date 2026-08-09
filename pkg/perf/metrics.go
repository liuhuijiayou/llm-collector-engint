package perf

// Tag keys。pod_ip / pod_uid / prefix_hash 等高基数字段禁止作为 tag。
const (
	TagModel     = "model"
	TagRole      = "role"
	TagEventType = "event_type"
	TagRPC       = "rpc"
	TagStatus    = "status"
)

const (
	// MetricKafkaMsgCount 每条完成传输信封解码的 Kafka record +1。tags: event_type。
	MetricKafkaMsgCount = "kafka.msg.count"
	// MetricKVEventCount 单 batch 内 KV Event 数。tags: model, role。
	MetricKVEventCount = "kv.event.count"

	// 内存规模：由 StartStatsLogger 的周期 tick 采样，不在事件热路径上计算。
	MetricCacheModelWorkers    = "cache.model.workers"     // tags: model, role
	MetricCacheModelHashes     = "cache.model.hashes"      // tags: model, role
	MetricCacheWorkerHashesMax = "cache.worker.hashes.max" // tags: model, role
	MetricCacheHashesTotal     = "cache.hashes.total"      // 无 tag
	MetricCacheWorkersTotal    = "cache.workers.total"     // 无 tag

	// WorkerPrefix TTL mark-sweep：由 StartTTLSweeper 的周期 tick 上报。
	//
	// MetricCacheTTLEvicted 正常应恒为 0；持续非零说明 BlockRemoved 事件在丢失，
	// 是「幽灵 PrefixHash 泄漏」的直接证据，可用于反推 TTL 是否合理。
	MetricCacheTTLEvicted     = "cache.ttl.evicted"       // tags: model, role
	MetricCacheTTLProtected   = "cache.ttl.protected"     // tags: model, role
	MetricCacheTTLSweepCostUS = "cache.ttl.sweep_cost_us" // 无 tag

	// Worker 级 LRU 淘汰：由 StartLRUEvictor 的周期 tick 上报。
	//
	// MetricCacheLRUEvictedWorkers / MetricCacheLRUEvictedHashes 正常应恒为 0；
	// 持续非零说明全局 hash 块数反复越过 max_hashes 高水位，可用于反推水位
	// 与滞回带配置是否合理。
	MetricCacheLRUEvictedWorkers = "cache.lru.evicted_workers" // 无 tag
	MetricCacheLRUEvictedHashes  = "cache.lru.evicted_hashes"  // 无 tag
	MetricCacheLRUCheckCostUS    = "cache.lru.check_cost_us"   // 无 tag

	// gRPC 查询耗时（微秒）与请求数。tags: rpc, status, model。
	MetricRPCCostUS = "rpc.cost_us"
	MetricRPCCount  = "rpc.count"
)
