// sim.go 实现 KV Event 线上流量仿真压测引擎。
//
// 覆盖范围：从 Kafka record bytes 到达（typed MsgPack 信封）开始，走真实
// Consumer.prepare → dispatchAsync → Instance Actor mailbox → Service.Handle →
// kvevent.DecodeBatch → Cache applyBatch + Cursor commit 的完整链路。
//
// 不启动 Kafka / Redis：Consumer 的 Kafka 客户端被替换为直接调用 dispatchAsync
// 的本地投递；实例身份通过 per-cluster InstanceLookup 桩注入，避免依赖 K8s。
//
// 调度模型：open-loop 集中调度 + 随机初相位。所有实例共享一个时间轮/优先队列
// 调度器，每条消息的投递时刻由 (实例独立 QPS × 抖动/突发) 预生成，实例间相位
// 打散交错。同实例默认按 sequence 有序；duplicate/gap/reorder 由注入器在调度
// 侧重排。
package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
	"github.com/vmihailenco/msgpack/v5"
)

// ── 配置 ──────────────────────────────────────────────────────────────────────

// SimConfig 是 KV Event 仿真压测的全部可调参数。
type SimConfig struct {
	// 必选三元组
	Instances    int     // 实例数（每个实例 = 唯一 cluster+podUID+podIP+独立 sequence）
	MsgPerSec    float64 // 每实例 msg QPS（open-loop offered rate）
	HashesPerMsg int     // 每 msg 携带的 Hash 块总数

	// 消息内部形状（HashesPerMsg 拆分方式）
	EventsPerMsg  int // 每 msg 的 KV Event 数；>0 时 HashesPerEvent = HashesPerMsg/EventsPerMsg
	HashesPerEvnt int // 每 event 的 hash 数；EventsPerMsg=0 时生效。默认 1。

	// 运行控制
	Duration time.Duration // 正式压测时长
	Warmup   time.Duration // 预热时长（此阶段数据不计入最终分位数）
	Seed     int64         // 随机种子，保证可复现

	// 工作负载混合比例（概率，总和应 <= 1；缺省全为 Add）
	AddRatio    float64 // BlockStored 占比
	RemoveRatio float64 // BlockRemoved 占比（命中现存 Hash）
	ClearRatio  float64 // AllBlocksCleared 占比（独占 batch）

	// 驻留规模控制：达到 TargetResident 后优先 Remove 以收敛内存，避免只增不减
	TargetResident int

	// 数据分布
	DPRank int // 每实例的 attn_dp_rank 数（>1 时实例内按 rank 拆 cursor 流）

	// 热点与突发
	HotInstances int     // 热点实例数（QPS × HotFactor）
	HotFactor    float64 // 热点倍率
	BurstRatio   float64 // 突发消息占比（以 burst 形式紧凑到达）
	BurstSize    int     // 单次突发消息数
	JitterRatio  float64 // 间隔抖动幅度（0~1，乘性抖动）

	// 乱序/异常注入（占每实例消息数的比例）
	DuplicateRatio float64 // 重复投递（同 sequence 再投一次）
	GapRatio       float64 // 跳过若干 sequence 造成 gap
	ReorderRatio   float64 // 实例内小窗口乱序

	// Actor 参数（0 = 用 default）
	ActorQueueCap  int
	ActorMaxAttemp int

	// GeneratorWorkers 是造流 generator worker 数。0 = 默认等于 Instances，
	// 保证每个实例独占一个 worker，无需 inst.index % N 取模分片。
	// 同一实例固定路由到同一 worker，保证同实例 seq/resident 推进顺序不变；
	// 不同实例在不同 worker 并行编码，避免单线程造流在高 msg/s 场景成为瓶颈。
	GeneratorWorkers int
}

// withDefaults 填充缺省值，保证零值可用。
func (c SimConfig) withDefaults() SimConfig {
	if c.Instances <= 0 {
		c.Instances = 2000
	}
	if c.MsgPerSec <= 0 {
		c.MsgPerSec = 1
	}
	if c.HashesPerMsg <= 0 {
		c.HashesPerMsg = 4000
	}
	if c.EventsPerMsg <= 0 && c.HashesPerEvnt <= 0 {
		c.HashesPerEvnt = 1
	}
	if c.EventsPerMsg > 0 {
		c.HashesPerEvnt = max(c.HashesPerMsg/c.EventsPerMsg, 1)
	} else {
		c.EventsPerMsg = max(c.HashesPerMsg/max(c.HashesPerEvnt, 1), 1)
	}
	if c.Duration <= 0 {
		c.Duration = 30 * time.Second
	}
	if c.Warmup < 0 {
		c.Warmup = 0
	}
	// AddRatio/RemoveRatio/ClearRatio 校验：每个在 [0,1]，总和 <= 1。
	// 全部为 0 时默认全 Add；否则归一化使总和恰好为 1（保证选择概率分布合法）。
	for _, r := range []*float64{&c.AddRatio, &c.RemoveRatio, &c.ClearRatio} {
		if *r < 0 {
			*r = 0
		}
		if *r > 1 {
			*r = 1
		}
	}
	if c.AddRatio == 0 && c.RemoveRatio == 0 && c.ClearRatio == 0 {
		c.AddRatio = 1
	}
	if sum := c.AddRatio + c.RemoveRatio + c.ClearRatio; sum > 1 {
		c.AddRatio /= sum
		c.RemoveRatio /= sum
		c.ClearRatio /= sum
	}
	if c.DPRank <= 0 {
		c.DPRank = 1
	}
	if c.HotFactor <= 0 {
		c.HotFactor = 5
	}
	if c.BurstSize <= 0 {
		c.BurstSize = 8
	}
	if c.JitterRatio < 0 {
		c.JitterRatio = 0
	}
	if c.JitterRatio > 1 {
		c.JitterRatio = 1
	}
	if c.TargetResident <= 0 {
		c.TargetResident = c.HashesPerMsg * 8 // 默认驻留 8 倍单 msg 规模
	}
	if c.ActorQueueCap <= 0 {
		c.ActorQueueCap = defaultActorQueueCapacity
	}
	if c.ActorMaxAttemp <= 0 {
		c.ActorMaxAttemp = 1 // 压测默认不重试，放大真实瓶颈
	}
	if c.GeneratorWorkers <= 0 {
		// 默认等于实例数：每个实例独占一个 generator worker，避免 inst.index % N
		// 取模分片带来的多实例共享 worker 编码瓶颈。
		c.GeneratorWorkers = c.Instances
	}
	return c
}

// ── 延迟/指标采集 ─────────────────────────────────────────────────────────────

type latencySamples struct {
	mu   sync.Mutex
	data []int64 // ns
}

func (s *latencySamples) add(ns int64) {
	s.mu.Lock()
	s.data = append(s.data, ns)
	s.mu.Unlock()
}

func (s *latencySamples) snapshot() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int64, len(s.data))
	copy(out, s.data)
	return out
}

// percentile 对已排序样本取 p ∈ (0,1] 分位。
func percentile(sorted []int64, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return time.Duration(sorted[idx])
}

// LatencySummary 输出 P50/P95/P99/Max。
type LatencySummary struct {
	Count int64 `json:"count"`
	P50   int64 `json:"p50_us"`
	P95   int64 `json:"p95_us"`
	P99   int64 `json:"p99_us"`
	Max   int64 `json:"max_us"`
}

func summarize(samples []int64) LatencySummary {
	if len(samples) == 0 {
		return LatencySummary{}
	}
	sorted := make([]int64, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return LatencySummary{
		Count: int64(len(sorted)),
		P50:   percentile(sorted, 0.50).Microseconds(),
		P95:   percentile(sorted, 0.95).Microseconds(),
		P99:   percentile(sorted, 0.99).Microseconds(),
		Max:   percentile(sorted, 1.0).Microseconds(),
	}
}

// ── 运行期指标 ────────────────────────────────────────────────────────────────

type simMetrics struct {
	// ── measurement-only 计数（warmup 不计入）────────────────────────────────
	// planned:  schedule 中 at >= warmupEnd 的条目数（运行前已知，不受运行影响）。
	// generated: 实际调用 genMsg 成功并准备投递的 measurement 消息数。
	//            generated = submitted + driverDropped。
	// submitted: 成功进入 dispatcher 分片队列的 measurement 消息数。
	// completedInWindow:    measurement 窗口内（<= measurementEnd）完成 disposition 的 measurement 消息数。
	// completedDuringDrain: measurement 窗口结束后完成 disposition 的 measurement 消息数。
	// driverDropped: dispatcher 分片队列满导致丢弃的 measurement 消息数。
	plannedMeasurement      atomic.Int64
	generatedMeasurement    atomic.Int64
	submittedMeasurement    atomic.Int64
	completedInWindow       atomic.Int64
	completedDuringDrain    atomic.Int64
	driverDropped           atomic.Int64
	backlogAtMeasurementEnd atomic.Int64
	// inFlight 是 measurement 消息中已进入 dispatcher 但尚未达到 disposition 的数量，
	// 在 measurementEnd 时刻快照为 backlog。仅对 measure=true 的消息增减，避免 warmup 干扰。
	inFlight atomic.Int64

	// 兼容字段：保持原 SimReport 字段名，但语义改为 measurement-only。
	// offered = generatedMeasurement；ack/drop/retry = measurement 内的处置计数。
	offered   atomic.Int64 // 调度器产生并尝试投递的 measurement msg（含 driverDropped）
	submitErr atomic.Int64 // mailbox 关闭等 submit 错误（measurement only）
	ack       atomic.Int64
	drop      atomic.Int64
	retry     atomic.Int64
	hashOps   atomic.Int64 // 成功 apply 的 hash 块数（按实际 hash 数计入，非 HashesPerMsg）

	// 延迟样本
	mailboxRecv latencySamples // record bytes 到达 → prepare 完成（consumer 接收侧）
	queueTime   latencySamples // submit 成功 → actor 开始处理
	writeDone   latencySamples // actor 开始处理 → apply+cursor commit 完成
	encodeTime  latencySamples // 造流编码开销（genMsg：构造 typed MsgPack record bytes）
	scheduleLag latencySamples // 计划投递时刻 at 与实际开始编码时刻的差值（>0 表示落后于计划）

	// 背压
	mailboxFull atomic.Int64

	// 运行状态
	startTime      time.Time
	measurementEnd time.Time
	endTime        time.Time
	drainDuration  time.Duration
	drainTimedOut  atomic.Bool
	valid          atomic.Bool
	sustainable    atomic.Bool
}

// markCompleted 把一条 measurement 消息标记为完成：递减 inFlight，并按当前时刻
// 归入 completedInWindow（<= measurementEnd）或 completedDuringDrain（> measurementEnd）。
// warmup 消息（measure=false）不计入任何 measurement 统计。
func (m *simMetrics) markCompleted(item simDispatchItem) {
	if !item.measure {
		return
	}
	m.inFlight.Add(-1)
	if time.Now().Before(m.measurementEnd) {
		m.completedInWindow.Add(1)
	} else {
		m.completedDuringDrain.Add(1)
	}
}

// sustainableThreshold 是判断 driver 是否达到计划速率、measurement 完成是否达标的
// 固定比例门槛。99% 容差用于窗口边界 in-flight 抖动；该门槛同时写入报告 JSON
// 并在报告脚本中打印，避免口头约定。
const sustainableThreshold = 0.99

// computeValidAndSustainable 根据运行期计数与一致性结果，权威地重算 valid/sustainable。
// valid 表示压测结果是否可信（driver 达到计划速率、无丢弃、drain 未超时、一致）。
// sustainable 表示业务链路是否达标（valid 且窗口内完成速率达到目标且无大量积压）。
// 此前在 submitOne / drain 阶段置的 valid=false 仅为早暴露，这里会基于全量计数重定。
func computeValidAndSustainable(metrics *simMetrics, cons ConsistencyResult, cfg SimConfig) {
	target := float64(cfg.Instances) * cfg.MsgPerSec * cfg.Duration.Seconds()
	planned := metrics.plannedMeasurement.Load()
	generated := metrics.generatedMeasurement.Load()
	driverDropped := metrics.driverDropped.Load()
	completedInWindow := metrics.completedInWindow.Load()
	backlog := metrics.backlogAtMeasurementEnd.Load()
	drainTimedOut := metrics.drainTimedOut.Load()

	valid := true
	if planned > 0 && float64(generated) < float64(planned)*sustainableThreshold {
		valid = false
	}
	if driverDropped > 0 {
		valid = false
	}
	if drainTimedOut {
		valid = false
	}
	if !cons.OK {
		valid = false
	}
	metrics.valid.Store(valid)

	sustainable := valid
	if target > 0 && float64(completedInWindow) < target*sustainableThreshold {
		sustainable = false
	}
	if target > 0 && float64(backlog) > target*(1-sustainableThreshold) {
		sustainable = false
	}
	metrics.sustainable.Store(sustainable)
}

// ── 实例身份 & 生成器 ─────────────────────────────────────────────────────────

type simInstance struct {
	index   int
	name    string // 由 NormalizeTypedKVIdentity 生成
	cluster string
	podUID  string
	podIP   string
	model   string
	dpRank  int
	seq     atomic.Uint64
	rng     *rand.Rand

	// 生成器状态（单 goroutine 持有，无需锁）
	resident map[int64]struct{} // 当前驻留 hash
	nextHash int64              // 本实例专属 hash 空间游标
	hot      bool
}

// simLookup 按 (cluster, podUID) 精确反查实例，实现 kvcache.InstanceLookup。
type simLookup struct {
	byKey map[discovery.InstanceKey]discovery.Instance
}

func (l *simLookup) GetInstance(clusterName, podUID string) (discovery.Instance, bool) {
	inst, ok := l.byKey[discovery.InstanceKey{ClusterName: clusterName, PodUID: podUID}]
	return inst, ok
}

// ── 消息构建（真实 typed MsgPack 信封）────────────────────────────────────────

// buildBatchPayload 用真实 wire format 编码一个 KVEventBatch = [ts, events, dpRank]。
func buildBatchPayload(evts []interface{}, dpRank int) ([]byte, error) {
	return msgpack.Marshal([]interface{}{float64(time.Now().UnixNano()) / 1e9, evts, dpRank})
}

// blockStored 构造 BlockStored tagged array（7 字段）。
// hashes 形成一条 parent 链：首个 parent 由调用方给出，后续串联。
func blockStoredEvent(hashes []int64, parent *int64, blockSize int) []interface{} {
	return []interface{}{
		string("BlockStored"), hashes, parent, []uint32{1, 2, 3, 4}, blockSize, nil, "GPU",
	}
}

func blockRemovedEvent(hashes []int64) []interface{} {
	return []interface{}{string("BlockRemoved"), hashes, "GPU"}
}

func allClearedEvent() []interface{} {
	return []interface{}{string("AllBlocksCleared")}
}

// wrapEnvelope 把 payload 包进真实 typed KV 信封并编码为 record bytes。
func wrapEnvelope(inst *simInstance, seq uint64, payload []byte) ([]byte, error) {
	msg := events.KafkaKVEventMessage{
		ClusterName: inst.cluster,
		PodUID:      inst.podUID,
		Topic:       []byte("lucario-kv-events"),
		Sequence:    seq,
		Payload:     payload,
	}
	eventBytes, err := msgpack.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return msgpack.Marshal(events.KafkaEventEnvelope{Type: events.TypeKV, Event: eventBytes})
}

// genMsg 为一个实例生成下一条消息的 (seq, record bytes, hashCount)。
// hashCount 是本条消息实际携带的 hash 块数（Clear=0；Remove=实际删除数；Add=EventsPerMsg×HashesPerEvnt），
// 供 HashOps 精确计数，避免统一按 HashesPerMsg 计算。
// 依据配置比例决定 Add/Remove/Clear，并维护 resident 集合。
// Clear 独占 batch；Remove 优先命中现存 hash；驻留达到 target 后收敛。
func genMsg(cfg SimConfig, inst *simInstance) (uint64, []byte, int, error) {
	seq := inst.seq.Add(1)
	r := inst.rng.Float64()

	var payload []byte
	var hashCount int
	var err error

	switch {
	case r < cfg.ClearRatio:
		// Clear 独占 batch，不含 hash 块。
		payload, err = buildBatchPayload([]interface{}{allClearedEvent()}, inst.dpRank)
		if err == nil {
			inst.resident = make(map[int64]struct{})
		}
	case r < cfg.ClearRatio+cfg.RemoveRatio && len(inst.resident) > 0:
		// Remove：从现存 hash 中取样，实际 hash 数可能 < HashesPerMsg。
		payload, hashCount, err = buildRemovePayload(cfg, inst)
	default:
		// Add：新 hash（受 target 驻留约束时先触发 remove 收敛）
		if cfg.TargetResident > 0 && len(inst.resident) >= cfg.TargetResident {
			payload, hashCount, err = buildRemovePayload(cfg, inst)
		} else {
			payload, hashCount, err = buildAddPayload(cfg, inst)
		}
	}
	if err != nil {
		return 0, nil, 0, err
	}
	rec, err := wrapEnvelope(inst, seq, payload)
	if err != nil {
		return 0, nil, 0, err
	}
	return seq, rec, hashCount, nil
}

// buildAddPayload 构造 Add 消息，保证总 hash 数严格等于 cfg.HashesPerMsg。
// 若 EventsPerMsg × HashesPerEvnt < HashesPerMsg（整除余数），把余数分摊到前几个 event。
// 返回 (payload, hashCount, error)。
func buildAddPayload(cfg SimConfig, inst *simInstance) ([]byte, int, error) {
	evts := make([]interface{}, 0, cfg.EventsPerMsg)
	var parent *int64
	totalHashes := 0
	// 余数分摊：前 remainder 个 event 多一个 hash。
	basePer := cfg.HashesPerMsg / cfg.EventsPerMsg
	remainder := cfg.HashesPerMsg % cfg.EventsPerMsg
	for e := 0; e < cfg.EventsPerMsg; e++ {
		per := basePer
		if e < remainder {
			per++
		}
		hashes := make([]int64, 0, per)
		for h := 0; h < per; h++ {
			hash := inst.nextHash
			inst.nextHash++
			hashes = append(hashes, hash)
			inst.resident[hash] = struct{}{}
		}
		evts = append(evts, blockStoredEvent(hashes, parent, 16))
		// 串联：下一 event 的 parent 是本 event 最后一个 hash
		last := hashes[len(hashes)-1]
		parent = &last
		totalHashes += len(hashes)
	}
	payload, err := buildBatchPayload(evts, inst.dpRank)
	if err != nil {
		return nil, 0, err
	}
	return payload, totalHashes, nil
}

// buildRemovePayload 构造 Remove 消息，从现存 resident 集合中采样 hash。
// 实际删除数可能 < HashesPerMsg（短 Remove）。返回 (payload, removedCount, error)。
func buildRemovePayload(cfg SimConfig, inst *simInstance) ([]byte, int, error) {
	// 收集 resident keys 并采样
	keys := make([]int64, 0, len(inst.resident))
	for h := range inst.resident {
		keys = append(keys, h)
	}
	if len(keys) == 0 {
		// resident 为空时回退到 Add，hashCount 由 Add 路径返回。
		return buildAddPayload(cfg, inst)
	}
	inst.rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	total := cfg.HashesPerMsg
	if total > len(keys) {
		total = len(keys)
	}
	picked := keys[:total]
	evts := make([]interface{}, 0, cfg.EventsPerMsg)
	per := total / cfg.EventsPerMsg
	if per < 1 {
		per = 1
	}
	idx := 0
	removed := 0
	for e := 0; e < cfg.EventsPerMsg && idx < len(picked); e++ {
		end := idx + per
		if e == cfg.EventsPerMsg-1 || end > len(picked) {
			end = len(picked)
		}
		chunk := picked[idx:end]
		evts = append(evts, blockRemovedEvent(chunk))
		for _, h := range chunk {
			delete(inst.resident, h)
		}
		removed += len(chunk)
		idx = end
	}
	payload, err := buildBatchPayload(evts, inst.dpRank)
	if err != nil {
		return nil, 0, err
	}
	return payload, removed, nil
}

// buildSimInstances 构造 cfg.Instances 个实例，每个实例有唯一 cluster/podUID/podIP
// 与独立 sequence（seq 从 0 开始，投递时自增）。实例名走真实 NormalizeTypedKVIdentity。
func buildSimInstances(cfg SimConfig, master *rand.Rand) ([]*simInstance, *simLookup, error) {
	lookup := &simLookup{byKey: make(map[discovery.InstanceKey]discovery.Instance, cfg.Instances)}
	instances := make([]*simInstance, 0, cfg.Instances)
	// 每实例专属 hash 空间，避免跨实例 ErrParentConflict
	const hashSpacePerInstance = int64(1) << 40
	for i := 0; i < cfg.Instances; i++ {
		seed := master.Int63()
		inst := &simInstance{
			index:    i,
			cluster:  fmt.Sprintf("sim-cluster-%d", i),
			podUID:   fmt.Sprintf("sim-pod-uid-%d", i),
			podIP:    fmt.Sprintf("10.%d.%d.%d", (i>>16)&0xff, (i>>8)&0xff, i&0xff),
			model:    "sim-model",
			dpRank:   i % max(cfg.DPRank, 1),
			rng:      rand.New(rand.NewSource(seed)),
			resident: make(map[int64]struct{}),
			nextHash: int64(i)*hashSpacePerInstance + 1,
			hot:      i < cfg.HotInstances,
		}
		tmp := events.KafkaKVEventMessage{ClusterName: inst.cluster, PodUID: inst.podUID}
		if err := events.NormalizeTypedKVIdentity(&tmp); err != nil {
			return nil, nil, fmt.Errorf("normalize identity: %w", err)
		}
		inst.name = tmp.InstanceName
		lookup.byKey[discovery.InstanceKey{ClusterName: inst.cluster, PodUID: inst.podUID}] = discovery.Instance{
			ModelName:   inst.model,
			ClusterName: inst.cluster,
			PodUID:      inst.podUID,
			PodIP:       inst.podIP,
			Role:        kvcache.ScheduleRolePD,
		}
		instances = append(instances, inst)
	}
	return instances, lookup, nil
}

// ── 调度器：open-loop 集中调度 + 随机初相位 ───────────────────────────────────

// scheduledMsg 表示调度器计划投递的一条消息。仅含时刻与实例，record bytes 由
// 调度线程在到点时即时生成，以保证内存可控与 seq/resident 推进顺序正确。
// duplicate/reorder 注入时 rec/seq 由注入逻辑填充。
type scheduledMsg struct {
	at   time.Time
	inst *simInstance
	seq  uint64
	rec  []byte
}

// RunKVEventSim 是仿真主入口（供 CLI 与测试调用）。返回最终报告与一致性校验结果。
func RunKVEventSim(ctx context.Context, cfg SimConfig) (*SimReport, error) {
	cfg = cfg.withDefaults()
	master := rand.New(rand.NewSource(cfg.Seed))

	// ── 构造实例与 lookup ────────────────────────────────────────────────────
	instances, lookup, err := buildSimInstances(cfg, master)
	if err != nil {
		return nil, err
	}

	svc := kvcache.NewWithLookup(lookup)

	// ── 构造真实 Consumer（不启动 Kafka），替换其 actor 配置 ─────────────────
	metrics := &simMetrics{}
	metrics.valid.Store(true)
	c := &Consumer{
		isLeader: func() bool { return true },
		started:  make(chan struct{}),
		done:     make(chan struct{}),
	}
	c.handleKV = svc.Handle // 与 New() 相同的真实 handler
	actorCfg := actorConfig{
		queueCapacity: cfg.ActorQueueCap,
		maxAttempts:   cfg.ActorMaxAttemp,
		retryInitial:  time.Millisecond,
		retryMax:      time.Millisecond,
		idleTimeout:   time.Hour,
	}
	c.actors = newEventActorManager(actorCfg, handlePrepared, c.leaderActive)

	// ── 统一起始时刻：schedule 与 warmup/measurement 判定使用同一时间戳 ─────
	metrics.startTime = time.Now()
	warmupEnd := metrics.startTime.Add(cfg.Warmup)
	measurementEnd := warmupEnd.Add(cfg.Duration)
	metrics.measurementEnd = measurementEnd

	// ── 调度时刻表（open-loop + 随机初相位 + 抖动/突发）──────────────────────
	// 时刻从 startTime 开始，覆盖 Warmup+Duration：Warmup 段产生真实流量但不计入统计。
	plan := buildSchedule(cfg, instances, master, metrics.startTime)

	// 统计 planned_measurement：schedule 中 at >= warmupEnd 的条目数。
	// 此值在运行前已知，作为 driver 是否达到计划速率的基准。
	for _, m := range plan {
		if !m.at.Before(warmupEnd) {
			metrics.plannedMeasurement.Add(1)
		}
	}

	// ── 运行资源采样 ─────────────────────────────────────────────────────────
	runtimeSamples := startRuntimeSampler(ctx)

	// ── 固定分片 FIFO dispatcher：同实例路由到同一分片，分片内 FIFO 处理 ──────
	// 同实例消息路由到同一分片（inst.index % shardCount），分片内 FIFO 处理，
	// 保证同实例投递顺序与 schedule 顺序一致，避免 goroutine 调度乱序。
	const simShardCount = 64
	const simShardQueueCap = 1024
	// simDrainTimeout 是 measurement 结束后排空 dispatcher + actor mailbox 的有限上限。
	// 超时则 drainTimedOut=true 并将本次结果标记为 valid=false。
	const simDrainTimeout = 30 * time.Second

	// dispatch 提交一条已生成 record 的消息到真实 consumer 接收路径。
	// hashCount 是本条消息实际携带的 hash 块数（Clear=0；Remove=实际删除数；
	// Duplicate=0），供 HashOps 精确计数，避免统一按 HashesPerMsg 计算。
	// 所有 measurement 计数（ack/drop/retry/hashOps/latency/inFlight）都由
	// item.measure 守卫，warmup 消息不计入正式统计。
	dispatch := func(item simDispatchItem) {
		recvStart := time.Now()
		p := c.prepare(item.rec)
		if item.measure {
			metrics.mailboxRecv.add(time.Since(recvStart).Nanoseconds())
		}
		if p.dropErr != nil {
			if item.measure {
				metrics.drop.Add(1)
				metrics.markCompleted(item)
			}
			return
		}
		if p.actorKey.eventType != events.TypeKV {
			// 非 KV 事件（如 EngineMetrics）走同步处理路径，直接 handle 并返回。
			// 仿真只产生 KV 事件，此分支正常不触发，保留只是为了与真实 Consumer 对齐。
			_ = handlePrepared(p)
			return
		}
		enqueuedAt := time.Now()
		origHandle := p.handle
		hc := item.hashCount
		p.handle = func() events.Result {
			if item.measure {
				metrics.queueTime.add(time.Since(enqueuedAt).Nanoseconds())
			}
			writeStart := time.Now()
			res := origHandle()
			if item.measure {
				metrics.writeDone.add(time.Since(writeStart).Nanoseconds())
				switch res.Disposition {
				case events.Ack:
					metrics.ack.Add(1)
					// HashOps 按实际 hash 数计入：Clear/短 Remove/Duplicate 不统一按 HashesPerMsg。
					metrics.hashOps.Add(int64(hc))
				case events.Drop:
					metrics.drop.Add(1)
				case events.Retry:
					metrics.retry.Add(1)
				}
				metrics.markCompleted(item)
			}
			return res
		}
		if err := c.actors.Submit(p); err != nil {
			if item.measure {
				// c.actors.Submit 仅在管理器/actor 关闭时返回错误（mailbox 满时是阻塞而非错误）。
				// 关闭期间丢失的消息需要递减 inFlight 以保持计数一致，但不计入 ack/drop。
				metrics.submitErr.Add(1)
				metrics.mailboxFull.Add(1)
				metrics.inFlight.Add(-1)
			}
		}
	}

	dispatcher := newSimDispatcher(simShardCount, simShardQueueCap, dispatch)

	// ── 切分 plan 到 generator worker ────────────────────────────────────────
	// 按 inst.index % genWorkers 切分：同一实例始终路由到同一 worker，保证 seq/resident
	// 推进顺序不变。全局 plan 已按 at 排序，取子序列后每 worker 本地队列仍按 at 升序，
	// 各 worker 独立 sleep-until-at 即可保持 open-loop 投递节奏。
	genWorkerCount := cfg.GeneratorWorkers
	perWorkerPlans := make([][]*scheduledMsg, genWorkerCount)
	for _, m := range plan {
		wid := m.inst.index % genWorkerCount
		perWorkerPlans[wid] = append(perWorkerPlans[wid], m)
	}

	// injectStates 按 inst.index 预分配，各 worker 只读写自己负责的下标（disjoint），
	// 无需加锁。reorder 注入用 pendingSwap 缓存前一条以交换投递。
	injectStates := make([]*injectState, cfg.Instances)

	var genWg sync.WaitGroup
	for wid := range perWorkerPlans {
		genWg.Add(1)
		go func(items []*scheduledMsg) {
			defer genWg.Done()
			runGenWorker(ctx, cfg, items, warmupEnd, measurementEnd, metrics, dispatcher, injectStates)
		}(perWorkerPlans[wid])
	}

	// ── measurement 结束时刻快照 in-flight 作为 backlog ──────────────────────
	backlogDone := make(chan struct{})
	go func() {
		defer close(backlogDone)
		d := time.Until(measurementEnd)
		if d < 0 {
			d = 0
		}
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			metrics.backlogAtMeasurementEnd.Store(metrics.inFlight.Load())
		}
	}()

	// 等待所有 generator worker 结束：它们会在 measurementEnd 后停止生成新消息。
	genWg.Wait()

	// ── 排空 dispatcher 分片队列（仍走真实 consumer 接收路径）────────────────
	dispatcher.close()

	// ── 排空 actor mailbox 并关闭（有限超时）──────────────────────────────────
	drainStart := time.Now()
	closeCtx, cancel := context.WithTimeout(context.Background(), simDrainTimeout)
	defer cancel()
	if err := c.actors.Close(closeCtx); err != nil {
		// drain 超时：本次结果不可信。
		metrics.drainTimedOut.Store(true)
		metrics.valid.Store(false)
	}
	metrics.endTime = time.Now()
	metrics.drainDuration = metrics.endTime.Sub(drainStart)

	// 确保 backlog 快照 goroutine 已退出（避免数据竞争）。
	select {
	case <-backlogDone:
	case <-ctx.Done():
	}

	rs := runtimeSamples.stop()

	// ── 最终状态一致性校验 ───────────────────────────────────────────────────
	consistency := verifyConsistency(svc, instances, cfg)

	// ── 权威重算 valid/sustainable ────────────────────────────────────────────
	computeValidAndSustainable(metrics, consistency, cfg)

	// ── 汇总报告 ─────────────────────────────────────────────────────────────
	report := buildReport(cfg, metrics, rs, consistency)
	return report, nil
}

// injectState 是 per-instance 的注入状态，目前仅 reorder 使用 pendingSwap 缓存前一条
// 消息以与当前交换投递。同一实例始终由同一 generator worker 持有，无需加锁。
type injectState struct {
	pendingSwap *simDispatchItem
}

// runGenWorker 是一个 generator worker 的主循环：按 at 升序处理本地计划子序列，
// 到点即调用 genMsg 编码并 submit 到 dispatcher。同一实例始终路由到同一 worker
// （inst.index % genWorkers），保证同实例 seq/resident 推进顺序不变。
// measurement 截止后立即停止生成新消息（不补发过期计划）。
func runGenWorker(ctx context.Context, cfg SimConfig, items []*scheduledMsg,
	warmupEnd, measurementEnd time.Time, metrics *simMetrics,
	dispatcher *simDispatcher, injectStates []*injectState) {

	for _, m := range items {
		// open-loop：到点即投，不因下游慢而压缩 offered rate。
		if d := time.Until(m.at); d > 0 {
			timer := time.NewTimer(d)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}

		measure := !m.at.Before(warmupEnd)

		// measurement 截止后不再生成过期消息：即使计划里还有剩余 measurement 条目，
		// 也直接跳过（generated_measurement < planned_measurement 即暴露 driver 落后）。
		if measure && time.Now().After(measurementEnd) {
			continue
		}

		inst := m.inst
		st := injectStates[inst.index]
		if st == nil {
			st = &injectState{}
			injectStates[inst.index] = st
		}

		// schedule_lag：实际开始编码时刻 - 计划投递时刻（>=0）。持续增长表示
		// generator 跟不上计划速率，driver 已成为瓶颈。
		lag := time.Since(m.at)
		if lag < 0 {
			lag = 0
		}
		metrics.scheduleLag.add(lag.Nanoseconds())

		// gap 注入：丢弃本条（引擎跳号），但仍推进 seq 以产生真实 gap。
		if cfg.GapRatio > 0 && inst.rng.Float64() < cfg.GapRatio {
			encodeStart := time.Now()
			if _, _, _, err := genMsg(cfg, inst); err != nil { // 推进 seq/resident，不投递
				return
			}
			metrics.encodeTime.add(time.Since(encodeStart).Nanoseconds())
			continue
		}

		encodeStart := time.Now()
		seq, rec, hashCount, err := genMsg(cfg, inst)
		metrics.encodeTime.add(time.Since(encodeStart).Nanoseconds())
		if err != nil {
			return
		}

		if measure {
			metrics.generatedMeasurement.Add(1)
			metrics.offered.Add(1)
		}

		// reorder 注入：缓存本条，与下一条交换投递顺序（小窗口乱序）。
		if cfg.ReorderRatio > 0 && st.pendingSwap == nil && inst.rng.Float64() < cfg.ReorderRatio {
			st.pendingSwap = &simDispatchItem{inst: inst, seq: seq, rec: rec, measure: measure, hashCount: hashCount}
			continue
		}
		if st.pendingSwap != nil {
			// 先投当前，再投缓存的前一条 → 乱序
			submitGenItem(dispatcher, metrics, inst.index, simDispatchItem{inst: inst, seq: seq, rec: rec, measure: measure, hashCount: hashCount})
			sw := st.pendingSwap
			st.pendingSwap = nil
			submitGenItem(dispatcher, metrics, sw.inst.index, *sw)
			continue
		}

		submitGenItem(dispatcher, metrics, inst.index, simDispatchItem{inst: inst, seq: seq, rec: rec, measure: measure, hashCount: hashCount})

		// duplicate 注入：同一条再投一次（复用 bytes，复用 seq）。
		// Duplicate 不产生新 hash 写入（cursor 会识别为重复并跳过），hashCount=0。
		if cfg.DuplicateRatio > 0 && inst.rng.Float64() < cfg.DuplicateRatio {
			submitGenItem(dispatcher, metrics, inst.index, simDispatchItem{inst: inst, seq: seq, rec: rec, measure: measure, hashCount: 0})
		}
	}
}

// submitGenItem 把一条 generator 产出的消息提交到 dispatcher。
// dispatcher 分片队列满时记 driver_dropped + valid=false，不计入 mailbox_full
// （mailbox_full 仅用于 actor mailbox 关闭等 submit 错误）。
// inFlight 在 submit 前递增，保证后续 markCompleted 的 -1 不会先于 +1 发生。
func submitGenItem(dispatcher *simDispatcher, metrics *simMetrics, instIndex int, item simDispatchItem) {
	if item.measure {
		metrics.inFlight.Add(1)
	}
	if !dispatcher.submit(instIndex, item) {
		if item.measure {
			metrics.inFlight.Add(-1)
			metrics.driverDropped.Add(1)
			metrics.valid.Store(false)
		}
		return
	}
	if item.measure {
		metrics.submittedMeasurement.Add(1)
	}
}

// simDispatchItem 是投递到分片 FIFO 的一条消息。
type simDispatchItem struct {
	inst      *simInstance
	seq       uint64
	rec       []byte
	measure   bool
	hashCount int // 实际 hash 块数（Clear=0；Duplicate=0；Add=EventsPerMsg×HashesPerEvnt）
}

// simDispatcher 是固定分片 FIFO dispatcher：N 个分片，每个分片一个 worker goroutine，
// 同实例消息路由到同一分片（inst.index % N），分片内 FIFO 处理，保证同实例有序。
type simDispatcher struct {
	shards []chan simDispatchItem
	wg     sync.WaitGroup
}

func newSimDispatcher(shards, queueCap int, work func(simDispatchItem)) *simDispatcher {
	d := &simDispatcher{shards: make([]chan simDispatchItem, shards)}
	for i := range d.shards {
		ch := make(chan simDispatchItem, queueCap)
		d.shards[i] = ch
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			for item := range ch {
				work(item)
			}
		}()
	}
	return d
}

// submit 把消息投递到 inst 对应的分片。返回 false 表示分片队列已满。
func (d *simDispatcher) submit(instIndex int, item simDispatchItem) bool {
	shard := instIndex % len(d.shards)
	select {
	case d.shards[shard] <- item:
		return true
	default:
		return false
	}
}

// close 排空所有分片队列并等待 worker 退出。
func (d *simDispatcher) close() {
	for _, ch := range d.shards {
		close(ch)
	}
	d.wg.Wait()
}

// ── 调度计划构建 ──────────────────────────────────────────────────────────────

// buildSchedule 为每实例按 QPS 生成到达时刻表（仅时刻+实例，不含 record bytes），
// 随机初相位打散，支持抖动/突发注入。duplicate/gap/reorder 在调度线程生成内容时
// 按序注入，以保证 resident/sequence 推进与真实投递顺序一致且内存可控。
// 时刻从 time.Now() 开始，覆盖 Warmup+Duration：Warmup 段产生真实流量但不计入统计。
func buildSchedule(cfg SimConfig, instances []*simInstance, master *rand.Rand, startTime time.Time) []*scheduledMsg {
	var plan []*scheduledMsg
	base := startTime
	// 总投递时长 = Warmup + Duration，保证 Warmup 段也有真实流量。
	totalDuration := cfg.Warmup + cfg.Duration

	for _, inst := range instances {
		qps := cfg.MsgPerSec
		if inst.hot {
			qps *= cfg.HotFactor
		}
		instInterval := time.Duration(float64(time.Second) / qps)
		n := int(qps * totalDuration.Seconds())

		// 随机初相位：首条消息在 [0, instInterval) 内随机
		t := base.Add(time.Duration(inst.rng.Float64() * float64(instInterval)))
		count := 0
		for count < n {
			if cfg.BurstRatio > 0 && inst.rng.Float64() < cfg.BurstRatio && cfg.BurstSize > 1 {
				for b := 0; b < cfg.BurstSize && count < n; b++ {
					plan = append(plan, &scheduledMsg{at: t, inst: inst})
					t = t.Add(time.Millisecond)
					count++
				}
				continue
			}
			plan = append(plan, &scheduledMsg{at: t, inst: inst})
			count++
			jitter := 1.0
			if cfg.JitterRatio > 0 {
				jitter += (inst.rng.Float64()*2 - 1) * cfg.JitterRatio
			}
			t = t.Add(time.Duration(float64(instInterval) * jitter))
		}
	}

	// 全局归并：按到达时刻排序（集中调度器单线程推进）
	sort.Slice(plan, func(i, j int) bool { return plan[i].at.Before(plan[j].at) })
	return plan
}

// ── 运行时采样 ────────────────────────────────────────────────────────────────

type runtimeSample struct {
	t          time.Time
	goroutines int
	heapAlloc  uint64
	heapSys    uint64
	numGC      uint32
	pauseTotal uint64
}

type runtimeSampler struct {
	samples []runtimeSample
	stopCh  chan struct{}
	done    chan struct{}
	// alloc rate
	allocSamples []uint64
}

func startRuntimeSampler(ctx context.Context) *runtimeSampler {
	rs := &runtimeSampler{stopCh: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(rs.done)
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		var m runtime.MemStats
		for {
			select {
			case <-ctx.Done():
				return
			case <-rs.stopCh:
				return
			case t := <-tick.C:
				runtime.ReadMemStats(&m)
				rs.samples = append(rs.samples, runtimeSample{
					t: t, goroutines: runtime.NumGoroutine(),
					heapAlloc: m.HeapAlloc, heapSys: m.HeapSys,
					numGC: m.NumGC, pauseTotal: m.PauseTotalNs,
				})
				rs.allocSamples = append(rs.allocSamples, m.TotalAlloc)
			}
		}
	}()
	return rs
}

type runtimeStats struct {
	GoroutinesMax int     `json:"goroutines_max"`
	HeapAllocMax  uint64  `json:"heap_alloc_max_bytes"`
	HeapSysMax    uint64  `json:"heap_sys_max_bytes"`
	NumGC         uint32  `json:"num_gc"`
	GCPauseTotal  uint64  `json:"gc_pause_total_ns"`
	AllocRateMBs  float64 `json:"alloc_rate_mb_per_s"`
}

func (rs *runtimeSampler) stop() runtimeStats {
	close(rs.stopCh)
	<-rs.done
	st := runtimeStats{}
	if len(rs.samples) == 0 {
		return st
	}
	var first, last runtimeSample
	for i, s := range rs.samples {
		if s.goroutines > st.GoroutinesMax {
			st.GoroutinesMax = s.goroutines
		}
		if s.heapAlloc > st.HeapAllocMax {
			st.HeapAllocMax = s.heapAlloc
		}
		if s.heapSys > st.HeapSysMax {
			st.HeapSysMax = s.heapSys
		}
		if i == 0 {
			first = s
		}
		last = s
	}
	st.NumGC = last.numGC - first.numGC
	st.GCPauseTotal = last.pauseTotal - first.pauseTotal
	if len(rs.allocSamples) >= 2 {
		delta := float64(last.t.Sub(first.t).Seconds())
		if delta > 0 {
			bytes := float64(rs.allocSamples[len(rs.allocSamples)-1] - rs.allocSamples[0])
			st.AllocRateMBs = bytes / delta / (1024 * 1024)
		}
	}
	return st
}

// ── 一致性校验 ────────────────────────────────────────────────────────────────

// ConsistencyResult 校验「生成器期望的驻留集合」与「Cache 实际状态」是否一致。
type ConsistencyResult struct {
	CheckedInstances int  `json:"checked_instances"`
	Mismatches       int  `json:"mismatches"`
	OK               bool `json:"ok"`
}

func verifyConsistency(svc *kvcache.Service, instances []*simInstance, cfg SimConfig) ConsistencyResult {
	res := ConsistencyResult{OK: true}
	for _, inst := range instances {
		// 若启用了乱序/丢消息注入，生成器期望集合与实际允许有偏差，跳过严格校验
		if cfg.GapRatio > 0 || cfg.ReorderRatio > 0 {
			res.CheckedInstances++
			continue
		}
		rank := inst.dpRank
		q := kvcache.BlockQuery{ModelName: inst.model, Role: kvcache.ScheduleRolePD, PodIP: inst.podIP, RankID: &rank}
		got, err := svc.ListBlocks(q)
		if err != nil {
			res.Mismatches++
			res.OK = false
			continue
		}
		actual := make(map[int64]struct{})
		for _, w := range got.Workers {
			for _, b := range w.Blocks {
				actual[int64(b.Hash)] = struct{}{}
			}
		}
		if len(actual) != len(inst.resident) {
			res.Mismatches++
			res.OK = false
			continue
		}
		for h := range inst.resident {
			if _, ok := actual[h]; !ok {
				res.Mismatches++
				res.OK = false
				break
			}
		}
		res.CheckedInstances++
	}
	return res
}

// ── 报告 ─────────────────────────────────────────────────────────────────────

type SimReport struct {
	Config SimConfig `json:"config"`

	// 吞吐（measurement-only）
	OfferedMsgs   int64   `json:"offered_msgs"`      // = generated_measurement
	HandledMsgs   int64   `json:"handled_msgs"`      // = ack + drop（含 drain 期完成）
	OfferedPerSec float64 `json:"offered_msg_per_s"` // generated / Duration
	HandledPerSec float64 `json:"handled_msg_per_s"` // completed_in_window / Duration（正式吞吐）
	HashOpsPerSec float64 `json:"hash_ops_per_s"`

	// measurement 口径细分
	PlannedMeasurement      int64   `json:"planned_measurement"`
	GeneratedMeasurement    int64   `json:"generated_measurement"`
	SubmittedMeasurement    int64   `json:"submitted_measurement"`
	CompletedInWindow       int64   `json:"completed_in_window"`
	CompletedDuringDrain    int64   `json:"completed_during_drain"`
	DriverDropped           int64   `json:"driver_dropped"`
	BacklogAtMeasurementEnd int64   `json:"backlog_at_measurement_end"`
	DrainDurationSec        float64 `json:"drain_duration_sec"`

	// 延迟（微秒）
	MailboxRecv LatencySummary `json:"mailbox_recv_latency"`
	QueueTime   LatencySummary `json:"queue_time"`
	WriteDone   LatencySummary `json:"write_done_latency"`
	// EncodeLatency 是造流编码开销（genMsg 构造 typed MsgPack record bytes）的延迟分布。
	// 单独归类，不计入 Consumer 热路径（mailboxRecv/queueTime/writeDone）。
	EncodeLatency LatencySummary `json:"encode_latency"`
	// ScheduleLag 是计划投递时刻 at 与实际开始编码时刻的差值分布（>0 表示落后于计划）。
	// 持续增长说明 generator worker 跟不上 open-loop 计划速率，driver 已成为瓶颈。
	ScheduleLag LatencySummary `json:"schedule_lag"`

	// 处置
	Ack          int64 `json:"ack"`
	Drop         int64 `json:"drop"`
	Retry        int64 `json:"retry"`
	SubmitErrors int64 `json:"submit_errors"`
	MailboxFull  int64 `json:"mailbox_full"`

	// 资源
	Runtime runtimeStats `json:"runtime"`

	// 一致性
	Consistency ConsistencyResult `json:"consistency"`

	// 结论
	Valid                bool    `json:"valid"`
	Sustainable          bool    `json:"sustainable"`
	SustainableThreshold float64 `json:"sustainable_threshold"`

	ElapsedSec  float64 `json:"elapsed_sec"`
	DurationSec float64 `json:"duration_sec"`
}

func buildReport(cfg SimConfig, m *simMetrics, rs runtimeStats, cons ConsistencyResult) *SimReport {
	durationSec := cfg.Duration.Seconds()
	if durationSec <= 0 {
		durationSec = 1e-9
	}
	elapsed := m.endTime.Sub(m.startTime).Seconds()
	if elapsed <= 0 {
		elapsed = 1e-9
	}
	ack := m.ack.Load()
	drop := m.drop.Load()
	handled := ack + drop
	completedInWindow := m.completedInWindow.Load()
	generated := m.generatedMeasurement.Load()
	return &SimReport{
		Config:        cfg,
		OfferedMsgs:   generated,
		HandledMsgs:   handled,
		OfferedPerSec: float64(generated) / durationSec,
		HandledPerSec: float64(completedInWindow) / durationSec,
		HashOpsPerSec: float64(m.hashOps.Load()) / durationSec,

		PlannedMeasurement:      m.plannedMeasurement.Load(),
		GeneratedMeasurement:    generated,
		SubmittedMeasurement:    m.submittedMeasurement.Load(),
		CompletedInWindow:       completedInWindow,
		CompletedDuringDrain:    m.completedDuringDrain.Load(),
		DriverDropped:           m.driverDropped.Load(),
		BacklogAtMeasurementEnd: m.backlogAtMeasurementEnd.Load(),
		DrainDurationSec:        m.drainDuration.Seconds(),

		MailboxRecv:   summarize(m.mailboxRecv.snapshot()),
		QueueTime:     summarize(m.queueTime.snapshot()),
		WriteDone:     summarize(m.writeDone.snapshot()),
		EncodeLatency: summarize(m.encodeTime.snapshot()),
		ScheduleLag:   summarize(m.scheduleLag.snapshot()),

		Ack:          ack,
		Drop:         drop,
		Retry:        m.retry.Load(),
		SubmitErrors: m.submitErr.Load(),
		MailboxFull:  m.mailboxFull.Load(),

		Runtime:     rs,
		Consistency: cons,

		Valid:                m.valid.Load(),
		Sustainable:          m.sustainable.Load(),
		SustainableThreshold: sustainableThreshold,

		ElapsedSec:  elapsed,
		DurationSec: durationSec,
	}
}

// String 输出人类可读报告。
func (r *SimReport) String() string {
	b, _ := json.MarshalIndent(r, "", "  ")
	return string(b)
}
