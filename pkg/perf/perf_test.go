package perf

import "testing"

// Record 是 fire-and-forget；验证正常路径与超 6 个 tag 的截断路径都不 panic。
func TestRecordDoesNotPanic(t *testing.T) {
	Record(MetricKafkaMsgCount, 1, Tag{Key: TagEventType, Value: "kv"})
	many := make([]Tag, 8)
	for i := range many {
		many[i] = Tag{Key: "k", Value: "v"}
	}
	Record(MetricRPCCount, 1, many...)
}
