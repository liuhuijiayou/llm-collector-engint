package perf

import (
	"testing"
	"time"
)

// Record 是 fire-and-forget；验证正常路径与超 6 个 tag 的截断路径都不 panic。
func TestRecordDoesNotPanic(t *testing.T) {
	Record(MetricKafkaConsumeCostUS, 100, Tag{Key: TagEventType, Value: "kv"})
	many := make([]Tag, 8)
	for i := range many {
		many[i] = Tag{Key: "k", Value: "v"}
	}
	Record(MetricRedisCostUS, 50, many...)
}

func TestRecordCostUSPreservesPanic(t *testing.T) {
	panicked := false
	func() {
		defer func() {
			if recovered := recover(); recovered != "boom" {
				t.Fatalf("recover() = %v", recovered)
			}
		}()
		defer RecordCostUS(MetricRedisCostUS, time.Now(), func(got bool) []Tag {
			panicked = got
			return nil
		})
		panic("boom")
	}()
	if !panicked {
		t.Fatal("tag callback did not observe panic")
	}
}
