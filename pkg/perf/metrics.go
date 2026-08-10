package perf

// Tag keys。pod_ip / pod_uid / prefix_hash 等高基数字段禁止作为 tag。
const (
	TagModel     = "model"
	TagRole      = "role"
	TagEventType = "event_type"
	TagRPC       = "rpc"
	TagEndpoint  = "endpoint"
	TagStatus    = "status"
	TagOp        = "op"
	TagCaller    = "caller"
)

// RedisOp 是 TagOp 的枚举值，每个值对应一次完整的 Redis 逻辑操作（非单条命令）。
const (
	RedisOpEngineMetricsStore   = "engine_metrics_store"   // enginemetrics.store()：Pipeline(SET+ZADD+ZREMRANGEBYSCORE+EXPIRE)
	RedisOpEngineMetricsHistory = "engine_metrics_history" // enginemetrics.History()：ZRangeByScore + MGet + ZCount
	RedisOpKVFlush              = "kv_flush"               // kvsink.flushOnce()：KV cache 快照 Pipeline 写入
)

const (
	// Kafka record 消费耗时（微秒）。tags: event_type, status(ack/drop/retry)。
	MetricKafkaConsumeCostUS = "kafka.consume.cost_us"
	// MetricKafkaKVBatchSize 单条 KV Kafka 消息内的领域事件数（batch size 分布）。tags: model, role。
	MetricKafkaKVBatchSize = "kafka.kv.batch_size"
	// gRPC 查询耗时（微秒）。tags: rpc, status, model。
	MetricRPCCostUS = "rpc.cost_us"
	// HTTP 请求耗时（微秒）。tags: endpoint, status, model。
	MetricHTTPCostUS = "http.cost_us"
	// Redis 逻辑操作耗时（微秒）。tags: op(RedisOp*), status, model。
	MetricRedisCostUS = "redis.cost_us"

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

	// Engine Metrics 事件的传输延迟与相邻观测间隔（毫秒）。tags: model。
	MetricEngineMetricsObserveDelayMS    = "engine_metrics.observe.delay_ms"
	MetricEngineMetricsObserveIntervalMS = "engine_metrics.observe.interval_ms"

	// Engine Metrics 当前查询中 fresh/stale 快照的最大年龄。tags: model, caller。
	MetricEngineMetricsQueryMaxAgeMS = "engine_metrics.query.max_age_ms"
	// Engine Metrics 当前查询的新鲜度计数。tags: model, state, caller。
	MetricEngineMetricsQueryFreshness = "engine_metrics.query.freshness"
)
