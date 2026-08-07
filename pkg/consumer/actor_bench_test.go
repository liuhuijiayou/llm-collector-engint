// actor_bench_test.go 测量多 Instance 并发写入场景下 instanceActorManager 的调度开销。
//
// 测量维度：
//   - ns/op       : 一次"全员一轮"的墙钟时间（N 个 Handle 全部完成）
//   - events/op   : 本轮处理的业务事件总数（N × 4000）
//   - instances   : 并发 Instance 数
//   - messages/s  : 折合吞吐（N × 1000 / ns/op）
//
// 与 test/perf/BenchmarkHandleMessage4000/RootBlocks（~8.3 ms 单核）对比：
//   Instances_1 的 ns/op 差值 ≈ actor channel dispatch 固定开销
//   Instances_N 的 ns/op 斜率 ≈ sync.Map / RWMutex 锁竞争代价
package consumer

import (
	"context"
	"flag"
	"fmt"
	"sync"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/vmihailenco/msgpack/v5"
)

// benchInstances 允许通过 -bench.instances=2000 覆盖默认的子测试列表。
// 当值 > 0 时，BenchmarkActorManagerConcurrent 只跑这一个规模。
var benchInstances = flag.Int("bench.instances", 0, "if > 0, run BenchmarkActorManagerConcurrent with exactly this many instances")

// ── 基准入口 ──────────────────────────────────────────────────────────────────

// BenchmarkActorManagerConcurrent 测量多 Instance 并发下 actor 调度 + Handle 的端到端延迟。
// 每次迭代向 N 个不同 Instance 各提交一条 4000-event 消息，并等待全部 Handle() 完成。
//
// 调用链路：
//
//	Submit → channel mailbox → actor.run → actor.process → manager.handle → preparedEvent.handle
//	                                                                         └─ service.Handle（4000 events）
func BenchmarkActorManagerConcurrent(b *testing.B) {
	if *benchInstances > 0 {
		n := *benchInstances
		b.Run(fmt.Sprintf("Instances_%d", n), func(b *testing.B) {
			benchmarkActorManagerN(b, n)
		})
		return
	}
	for _, n := range []int{1, 4, 8, 12} {
		n := n
		b.Run(fmt.Sprintf("Instances_%d", n), func(b *testing.B) {
			benchmarkActorManagerN(b, n)
		})
	}
}

// ── 核心实现 ──────────────────────────────────────────────────────────────────

func benchmarkActorManagerN(b *testing.B, n int) {
	b.Helper()
	b.StopTimer()

	// 构造共享 kvcache.Service（含 benchmarkLookup 桩）。
	// 所有 Instance 共享同一个 Service，对应生产中多个引擎写入同一个 Lucario 进程。
	svc := kvcache.NewWithLookup(actorBenchLookup{})

	// 构造 actorConfig：关闭重试（maxAttempts=1）和空闲退出（idleTimeout=1h），
	// 确保 actor goroutine 在整个基准期间不退出，消除 goroutine 创建/销毁噪声。
	cfg := actorConfig{
		queueCapacity: 256, // 足够深，避免 Submit 在 b.Loop() 内阻塞
		maxAttempts:   1,
		retryInitial:  time.Millisecond,
		retryMax:      time.Millisecond,
		idleTimeout:   time.Hour,
	}

	manager := newInstanceActorManager(
		cfg,
		func(e preparedEvent) events.Result { return e.handle() },
		func() bool { return true },
	)

	// 为每个 Instance 预构建：名称、4000-event payload、初始 sequence。
	type instanceState struct {
		name    string
		payload []byte
		seq     uint64
	}
	states := make([]instanceState, n)
	for i := range n {
		name := fmt.Sprintf("bench-actor-instance-%d", i)
		// 每个 instance 使用不同 hashBase，避免 cache key 冲突（ErrParentConflict）
		payload := actorBench4000RootPayload(b, int64(i*4000+1))
		states[i] = instanceState{name: name, payload: payload, seq: 0}

		// 初始化 Cursor：发送 AllBlocksCleared，在计时器外阻塞等待完成。
		clearPayload := actorBenchClearPayload(b)
		done := make(chan struct{})
		if err := manager.Submit(preparedEvent{
			typeName:     events.TypeKV,
			instanceName: name,
			handle: func() events.Result {
				msg := events.KafkaKVEventMessage{
					ClusterName:  actorBenchCluster,
					PodUID:       actorBenchPodUID,
					InstanceName: name,
					Sequence:     1,
					Payload:      clearPayload,
				}
				r := svc.Handle(msg, true)
				close(done)
				return r
			},
		}); err != nil {
			b.Fatalf("submit clear for instance %s: %v", name, err)
		}
		<-done
		states[i].seq = 1

		// Warmup：发送第一条 4000-event 消息，建立 cursor 基线并预热 cache map。
		warmupDone := make(chan struct{})
		warmupPayload := payload // 闭包捕获当前 instance 的 payload
		if err := manager.Submit(preparedEvent{
			typeName:     events.TypeKV,
			instanceName: name,
			handle: func() events.Result {
				msg := events.KafkaKVEventMessage{
					ClusterName:  actorBenchCluster,
					PodUID:       actorBenchPodUID,
					InstanceName: name,
					Sequence:     2,
					Payload:      warmupPayload,
				}
				r := svc.Handle(msg, true)
				close(warmupDone)
				return r
			},
		}); err != nil {
			b.Fatalf("submit warmup for instance %s: %v", name, err)
		}
		<-warmupDone
		states[i].seq = 2
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()

	for b.Loop() {
		var wg sync.WaitGroup
		wg.Add(n)

		for i := range n {
			states[i].seq++
			seq := states[i].seq
			name := states[i].name
			payload := states[i].payload

			if err := manager.Submit(preparedEvent{
				typeName:     events.TypeKV,
				instanceName: name,
				handle: func() events.Result {
					msg := events.KafkaKVEventMessage{
						ClusterName:  actorBenchCluster,
						PodUID:       actorBenchPodUID,
						InstanceName: name,
						Sequence:     seq,
						Payload:      payload,
					}
					r := svc.Handle(msg, true)
					wg.Done()
					return r
				},
			}); err != nil {
				b.Fatalf("submit instance %s seq %d: %v", name, seq, err)
			}
		}

		wg.Wait()
	}

	b.StopTimer()
	elapsed := b.Elapsed()
	b.ReportMetric(float64(n), "instances")
	b.ReportMetric(float64(n*4000), "events/op")
	if elapsed > 0 {
		// messages/s：每次迭代提交 N 条消息
		b.ReportMetric(float64(b.N)*float64(n)/elapsed.Seconds(), "messages/s")
	}

	// 收尾：优雅关闭所有 actor goroutine
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := manager.Close(ctx); err != nil {
		b.Fatalf("close actor manager: %v", err)
	}
}

// ── 测试专用 helpers ──────────────────────────────────────────────────────────

const (
	actorBenchModel   = "bench-actor-model"
	actorBenchCluster = "bench-actor-cluster"
	actorBenchPodUID  = "bench-actor-pod-uid"
)

// actorBenchLookup 是 InstanceLookup 的固定桩，把所有 (cluster, pod) 映射到 actorBenchModel。
type actorBenchLookup struct{}

func (actorBenchLookup) GetInstance(string, string) (discovery.Instance, bool) {
	return discovery.Instance{
		ModelName:   actorBenchModel,
		ClusterName: actorBenchCluster,
		PodUID:      actorBenchPodUID,
		Labels:      map[string]string{kvcache.InstanceLabel: kvcache.DecodeInstance},
	}, true
}

// actorBenchClearPayload 构造 AllBlocksCleared 的 msgpack payload。
func actorBenchClearPayload(b *testing.B) []byte {
	b.Helper()
	p, err := msgpack.Marshal([]interface{}{
		float64(1),
		[]interface{}{[]interface{}{"AllBlocksCleared"}},
		0,
	})
	if err != nil {
		b.Fatalf("encode clear payload: %v", err)
	}
	return p
}

// actorBench4000RootPayload 构造 4000 个独立根块的 msgpack payload。
// hashBase 决定 hash 起始值，不同 Instance 使用不同 hashBase 避免 ErrParentConflict。
func actorBench4000RootPayload(b *testing.B, hashBase int64) []byte {
	b.Helper()
	wireEvents := make([]interface{}, 4000)
	for i := range 4000 {
		hash := hashBase + int64(i)
		wireEvents[i] = []interface{}{
			"BlockStored", []int64{hash}, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU",
		}
	}
	p, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		b.Fatalf("encode 4000-root payload: %v", err)
	}
	return p
}
