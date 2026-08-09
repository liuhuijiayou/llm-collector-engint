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

	// gRPC 查询耗时（微秒）与请求数。tags: rpc, status, model。
	MetricRPCCostUS = "rpc.cost_us"
	MetricRPCCount  = "rpc.count"
)
