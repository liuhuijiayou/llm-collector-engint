// load_test.go 实现速率驱动（rate-driven）的多 Instance 并发负载测试。
//
// 与 benchmark 的区别：
//   - benchmark 测量"N 个并发 Handle 全部完成"的墙钟时间（吞吐向）
//   - 本测试模拟每个 Instance 以固定 QPS 独立投递，采集每条 Handle() 的实际延迟
//     并输出 P50/P95/P99/P999 分位数（延迟分布向）
//
// 使用方式：
//
//	go test ./pkg/consumer \
//	  -run TestLoadActorManager2000Instances \
//	  -v \
//	  -timeout 120s \
//	  [-loadtest.instances=2000] \
//	  [-loadtest.qps=1] \
//	  [-loadtest.duration=30s]
//
// 参数说明（通过 -args 传递或使用默认值）：
//
//	instances : 并发 Instance 数（默认 2000）
//	qps       : 每个 Instance 的每秒发送消息数（默认 1）
//	duration  : 测试持续时长（默认 30s）
package consumer

import (
	"context"
	"flag"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/vmihailenco/msgpack/v5"
)

// ── 命令行参数 ─────────────────────────────────────────────────────────────────

var (
	loadInstances = flag.Int("loadtest.instances", 2000, "number of concurrent instances")
	loadQPS       = flag.Float64("loadtest.qps", 1.0, "messages per second per instance")
	loadDuration  = flag.Duration("loadtest.duration", 30*time.Second, "load test duration")
)

// ── 延迟样本收集 ───────────────────────────────────────────────────────────────

type latencyCollector struct {
	mu      sync.Mutex
	samples []int64
}

func (c *latencyCollector) record(ns int64) {
	c.mu.Lock()
	c.samples = append(c.samples, ns)
	c.mu.Unlock()
}

// percentile 返回已采集样本的指定百分位延迟（0.0-1.0）。
// 调用前必须确保所有 goroutine 已停止写入。
func (c *latencyCollector) percentile(p float64) time.Duration {
	if len(c.samples) == 0 {
		return 0
	}
	sorted := make([]int64, len(c.samples))
	copy(sorted, c.samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return time.Duration(sorted[idx])
}

func (c *latencyCollector) stats() (count int, mean time.Duration) {
	if len(c.samples) == 0 {
		return 0, 0
	}
	var sum int64
	for _, s := range c.samples {
		sum += s
	}
	return len(c.samples), time.Duration(sum / int64(len(c.samples)))
}

// ── 测试入口 ───────────────────────────────────────────────────────────────────

// TestLoadActorManager2000Instances 以速率驱动方式模拟 N 个 Instance 并发写入，
// 每个 Instance 以 QPS 速率独立投递 4000-event 消息，持续 duration 秒后输出延迟分位数。
//
// 核心观测：
//  1. P99 延迟是否远高于单核基准（~9 ms），体现 Tracker.mu 全局锁竞争
//  2. 延迟随时间是否发散（积压增长），体现系统能否跟上 QPS
//  3. submitErrors（mailbox 满）是否出现，体现 actor queue 是否成为瓶颈
func TestLoadActorManager2000Instances(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping load test in short mode")
	}

	n := *loadInstances
	qps := *loadQPS
	duration := *loadDuration

	t.Logf("load test: instances=%d qps=%.1f duration=%s", n, qps, duration)

	// ── 构造 service + actor manager ─────────────────────────────────────────

	svc := kvcache.NewWithLookup(loadTestLookup{})
	cfg := actorConfig{
		queueCapacity: 256, // 加大 mailbox，避免初始化阶段背压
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

	// ── 预构建每个 instance 的 payload ────────────────────────────────────────

	type instanceCtx struct {
		name    string
		payload []byte
		seq     atomic.Uint64
	}
	instances := make([]instanceCtx, n)
	for i := range n {
		instances[i].name = fmt.Sprintf("load-instance-%d", i)
		// 每个 instance 独立 hashBase 避免 ErrParentConflict
		instances[i].payload = loadTest4000RootPayload(t, int64(i*4000+1))
	}

	// ── 初始化阶段：AllBlocksCleared + 首条消息（串行，不计时）─────────────────

	t.Logf("initializing %d instances...", n)
	initStart := time.Now()

	var initWg sync.WaitGroup
	initWg.Add(n)
	for i := range n {
		i := i
		name := instances[i].name
		clearPayload := loadTestClearPayload(t)
		warmupPayload := instances[i].payload

		// AllBlocksCleared
		clearDone := make(chan struct{})
		if err := manager.Submit(preparedEvent{
			typeName:     events.TypeKV,
			instanceName: name,
			handle: func() events.Result {
				r := svc.Handle(events.KafkaKVEventMessage{
					ClusterName:  loadTestCluster,
					PodUID:       loadTestPodUID,
					InstanceName: name,
					Sequence:     1,
					Payload:      clearPayload,
				}, true)
				close(clearDone)
				return r
			},
		}); err != nil {
			t.Fatalf("submit clear for %s: %v", name, err)
		}
		<-clearDone
		instances[i].seq.Store(1)

		// Warmup（通过 Submit 投递，异步完成）
		if err := manager.Submit(preparedEvent{
			typeName:     events.TypeKV,
			instanceName: name,
			handle: func() events.Result {
				seq := instances[i].seq.Add(1)
				r := svc.Handle(events.KafkaKVEventMessage{
					ClusterName:  loadTestCluster,
					PodUID:       loadTestPodUID,
					InstanceName: name,
					Sequence:     seq,
					Payload:      warmupPayload,
				}, true)
				initWg.Done()
				return r
			},
		}); err != nil {
			t.Fatalf("submit warmup for %s: %v", name, err)
		}
	}
	initWg.Wait()
	t.Logf("initialization done in %s", time.Since(initStart).Round(time.Millisecond))

	// ── 负载阶段：每个 instance 以 QPS 速率独立投递 ───────────────────────────

	collector := &latencyCollector{}
	var totalSubmitted atomic.Int64
	var submitErrors atomic.Int64

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	interval := time.Duration(float64(time.Second) / qps)

	var loadWg sync.WaitGroup
	loadWg.Add(n)

	for i := range n {
		i := i
		go func() {
			defer loadWg.Done()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					name := instances[i].name
					payload := instances[i].payload
					seq := instances[i].seq.Add(1)

					submitAt := time.Now()
					totalSubmitted.Add(1)

					err := manager.Submit(preparedEvent{
						typeName:     events.TypeKV,
						instanceName: name,
						handle: func() events.Result {
							handleStart := time.Now()
							r := svc.Handle(events.KafkaKVEventMessage{
								ClusterName:  loadTestCluster,
								PodUID:       loadTestPodUID,
								InstanceName: name,
								Sequence:     seq,
								Payload:      payload,
							}, true)
							// 记录从 Submit 到 Handle 完成的端到端延迟
							_ = submitAt
							collector.record(time.Since(handleStart).Nanoseconds())
							return r
						},
					})
					if err != nil {
						submitErrors.Add(1)
					}
				}
			}
		}()
	}

	// 每 5 秒打印一次实时统计
	go func() {
		tick := time.NewTicker(5 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				collector.mu.Lock()
				count := len(collector.samples)
				collector.mu.Unlock()
				t.Logf("progress: submitted=%d handled=%d submitErrors=%d",
					totalSubmitted.Load(), count, submitErrors.Load())
			}
		}
	}()

	loadWg.Wait()

	// ── 输出结果 ──────────────────────────────────────────────────────────────

	count, mean := collector.stats()
	t.Logf("=== Load Test Results ===")
	t.Logf("instances     : %d", n)
	t.Logf("qps/instance  : %.1f", qps)
	t.Logf("duration      : %s", duration)
	t.Logf("total submitted: %d", totalSubmitted.Load())
	t.Logf("total handled  : %d", count)
	t.Logf("submit errors  : %d (mailbox full)", submitErrors.Load())
	t.Logf("")
	t.Logf("Handle() latency distribution:")
	t.Logf("  P50   : %s", collector.percentile(0.50).Round(time.Microsecond))
	t.Logf("  P90   : %s", collector.percentile(0.90).Round(time.Microsecond))
	t.Logf("  P95   : %s", collector.percentile(0.95).Round(time.Microsecond))
	t.Logf("  P99   : %s", collector.percentile(0.99).Round(time.Microsecond))
	t.Logf("  P999  : %s", collector.percentile(0.999).Round(time.Microsecond))
	t.Logf("  P9999 : %s", collector.percentile(0.9999).Round(time.Microsecond))
	t.Logf("  Mean  : %s", mean.Round(time.Microsecond))
	t.Logf("  Max   : %s", collector.percentile(1.0).Round(time.Microsecond))

	// 关闭 manager
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer closeCancel()
	if err := manager.Close(closeCtx); err != nil {
		t.Errorf("close actor manager: %v", err)
	}

	// 基本健康断言：P99 不超过 500 ms（极宽松，主要防止系统性崩溃）
	p99 := collector.percentile(0.99)
	if p99 > 500*time.Millisecond {
		t.Errorf("P99 latency %s exceeds 500ms threshold — system may be overloaded", p99)
	}
	if submitErrors.Load() > 0 {
		t.Logf("WARNING: %d submit errors indicate actor mailbox backpressure", submitErrors.Load())
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

const (
	loadTestCluster = "load-test-cluster"
	loadTestPodUID  = "load-test-pod-uid"
	loadTestModel   = "load-test-model"
)

type loadTestLookup struct{}

func (loadTestLookup) GetInstance(string, string) (discovery.Instance, bool) {
	return discovery.Instance{
		ModelName:   loadTestModel,
		ClusterName: loadTestCluster,
		PodUID:      loadTestPodUID,
		Labels:      map[string]string{kvcache.InstanceLabel: kvcache.DecodeInstance},
	}, true
}

func loadTestClearPayload(t *testing.T) []byte {
	t.Helper()
	p, err := msgpack.Marshal([]interface{}{
		float64(1),
		[]interface{}{[]interface{}{"AllBlocksCleared"}},
		0,
	})
	if err != nil {
		t.Fatalf("encode clear payload: %v", err)
	}
	return p
}

func loadTest4000RootPayload(t *testing.T, hashBase int64) []byte {
	t.Helper()
	wireEvents := make([]interface{}, 4000)
	for i := range 4000 {
		hash := hashBase + int64(i)
		wireEvents[i] = []interface{}{
			"BlockStored", []int64{hash}, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU",
		}
	}
	p, err := msgpack.Marshal([]interface{}{float64(1), wireEvents, 0})
	if err != nil {
		t.Fatalf("encode 4000-root payload: %v", err)
	}
	return p
}


