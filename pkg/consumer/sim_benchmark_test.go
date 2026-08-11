// sim_benchmark_test.go 为 KV Event 热路径提供「完整 record → 内存」同步基准。
//
// 与 pkg/kvevent 的纯 DecodeBatch 基准的区别：本基准从 typed MsgPack envelope
// record bytes 开始，经过 Consumer.prepare（envelope 解码 → typed KV 消息解码 →
// 身份规范化 → 传输层校验）再进入 Service.Handle（DecodeBatch → Validate →
// 内存 Apply → Cursor Commit），覆盖完整热路径，但不经过 Instance Actor 排队。
//
// 计时外完成的工作：
//   - 预编码 4000-event 的 typed envelope record bytes
//   - 构造 Service 与同步 Consumer（不启动 Kafka、不启动 Actor）
//   - AllBlocksCleared 预热以建立 cursor 基线
//
// 计时内每轮只做：
//   - Consumer.prepare(record) → preparedEvent
//   - preparedEvent.handle()（即 Service.Handle，同步直发，不经 Actor mailbox）
package consumer

import (
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	simBenchModel    = "sim-bench-model"
	simBenchCluster  = "sim-bench-cluster"
	simBenchPodUID   = "sim-bench-pod-uid"
	simBenchPodIP    = "sim-bench-engine"
	simBenchInstance = "sim-bench-engine"
)

// simBenchLookup 是 InstanceLookup 的固定桩，把基准测试的 (cluster, pod) 映射到
// simBenchModel，并填好 PodIP，避免 Service.Handle 因 PodIP 为空而 Drop。
// Role 保持 Unspecified，与 test/perf 的 benchmarkLookup 同口径，便于用
// Cache.Snapshot 校验节点数。
type simBenchLookup struct{}

func (simBenchLookup) GetInstance(string, string) (discovery.Instance, bool) {
	return discovery.Instance{
		ModelName:   simBenchModel,
		ClusterName: simBenchCluster,
		PodUID:      simBenchPodUID,
		PodIP:       simBenchPodIP,
	}, true
}

// simBenchClearPayload 构造 AllBlocksCleared 的 typed envelope record bytes。
func simBenchClearPayload(b *testing.B) []byte {
	b.Helper()
	batch, err := msgpack.Marshal([]interface{}{
		float64(1), []interface{}{[]interface{}{"AllBlocksCleared"}}, 0,
	})
	if err != nil {
		b.Fatal(err)
	}
	return simBenchWrapEnvelope(b, simBenchInstance, 1, batch)
}

// simBench4000RootPayload 构造 4000 个独立根块的 typed envelope record bytes。
// hashBase 决定 hash 起始值，避免跨轮 parent 冲突。
func simBench4000RootPayload(b *testing.B, hashBase int64) []byte {
	b.Helper()
	wireEvents := make([]interface{}, 4000)
	for i := range 4000 {
		hash := hashBase + int64(i)
		wireEvents[i] = []interface{}{"BlockStored", []int64{hash}, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	batch, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatal(err)
	}
	return simBenchWrapEnvelope(b, simBenchInstance, 2, batch)
}

// simBenchWrapEnvelope 把 KV payload 包进真实 typed KV 信封并编码为 record bytes。
// 与 sim.go 的 wrapEnvelope 同语义，但独立于 sim.go 的实例身份，避免耦合。
func simBenchWrapEnvelope(b *testing.B, instanceName string, seq uint64, payload []byte) []byte {
	b.Helper()
	msg := events.KafkaKVEventMessage{
		ClusterName:  simBenchCluster,
		PodUID:       simBenchPodUID,
		InstanceName: instanceName,
		Topic:        []byte("lucario-kv-events"),
		Sequence:     seq,
		Payload:      payload,
	}
	eventBytes, err := msgpack.Marshal(msg)
	if err != nil {
		b.Fatal(err)
	}
	rec, err := msgpack.Marshal(events.KafkaEventEnvelope{Type: events.TypeKV, Event: eventBytes})
	if err != nil {
		b.Fatal(err)
	}
	return rec
}

// newSimBenchConsumer 构造一个同步 Consumer：不启动 Kafka、不启动 Actor，
// handleKV 直接指向真实 Service.Handle，isLeader 恒为 true。
// 调用方通过 c.prepare(rec) + handlePrepared(p) 走同步路径，不经 Actor 排队。
func newSimBenchConsumer(svc *kvcache.Service) *Consumer {
	c := &Consumer{
		isLeader: func() bool { return true },
		started:  make(chan struct{}),
		done:     make(chan struct{}),
	}
	c.handleKV = svc.Handle
	// 不设置 c.actors：基准只走 c.prepare + handlePrepared 同步路径，绝不 Submit。
	return c
}

// BenchmarkKVRecordToMemory4000 测量「完整 record bytes → 内存 Apply + Cursor Commit」
// 的同步耗时。每轮迭代处理一条 4000-event 新增根块消息，覆盖 envelope 解码、
// typed KV 消息解码、DecodeBatch、Validate、内存 Apply、Cursor Commit 全路径，
// 但不包含 Instance Actor 排队。
//
// 每轮使用独立 Service 和独立 hash 空间，避免 cursor 重复与 parent 冲突，
// 并在计时外完成 AllBlocksCleared 预热。
func BenchmarkKVRecordToMemory4000(b *testing.B) {
	// 计时外：预编码若干 4000-root record，轮换使用以避免跨轮 cursor 重复。
	const poolSize = 64
	const hashBaseStep = int64(4000)
	records := make([][]byte, poolSize)
	for i := range poolSize {
		records[i] = simBench4000RootPayload(b, int64(i+1)*hashBaseStep)
	}
	clearRecord := simBenchClearPayload(b)

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		b.StopTimer()
		svc := kvcache.NewWithLookup(simBenchLookup{})
		c := newSimBenchConsumer(svc)
		// AllBlocksCleared 预热：建立 cursor 基线。
		clearP := c.prepare(clearRecord)
		if clearP.dropErr != nil {
			b.Fatalf("prepare clear: %v", clearP.dropErr)
		}
		if r := handlePrepared(clearP); r.Disposition != events.Ack {
			b.Fatalf("clear disposition=%v err=%v", r.Disposition, r.Err)
		}
		rec := records[i%poolSize]
		b.StartTimer()

		// 计时内：完整 record → 内存路径，同步直发。
		p := c.prepare(rec)
		if p.dropErr != nil {
			b.Fatalf("prepare: %v", p.dropErr)
		}
		if r := handlePrepared(p); r.Disposition != events.Ack || r.Err != nil {
			b.Fatalf("handle disposition=%v err=%v", r.Disposition, r.Err)
		}

		b.StopTimer()
		// 校验本轮状态：节点数 4000（每轮独立 Service，故每轮都是首写 4000）。
		nodes, _ := svc.Cache().Snapshot(simBenchModel)
		if got := len(nodes); got != 4000 {
			b.Fatalf("cache nodes=%d, want 4000", got)
		}
	}

	b.StopTimer()
	b.ReportMetric(4000, "events/op")
	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "messages/s")
	}
}
