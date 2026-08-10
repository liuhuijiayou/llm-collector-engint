// Package metrics consumes, stores, and queries engine metrics.
package enginemetrics

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/perf"
	lucarioredis "git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/redis"
	goredis "github.com/go-redis/redis/v7"
	"github.com/vmihailenco/msgpack/v5"
)

const dataTTLGrace = 5 * time.Minute
const currentCleanupInterval = 5 * time.Minute
const LucarioLoad1Metric = "lucario:load1"

type Snapshot struct {
	Instance   discovery.Instance
	ObservedMs int64
	Metrics    map[string]events.MetricFamily
}

// CurrentStats summarizes the freshness of one Current query.
type CurrentStats struct {
	Fresh    int
	Stale    int
	Missing  int
	MaxAgeMs int64
}

type Observation struct {
	ObservedMs int64                          `json:"observed_ms"`
	Metrics    map[string]events.MetricFamily `json:"metrics"`
}

type InstanceHistory struct {
	Cluster      string        `json:"cluster"`
	PodUID       string        `json:"pod_uid"`
	Observations []Observation `json:"observations"`
}

type HistoryPage struct {
	Model      string            `json:"model"`
	FromMs     int64             `json:"from_ms"`
	ToMs       int64             `json:"to_ms"`
	Instances  []InstanceHistory `json:"instances"`
	NextCursor string            `json:"next_cursor,omitempty"`
}

type storedObservation struct {
	Metrics map[string]events.MetricFamily `msgpack:"metrics"`
}

type instanceDiscovery interface {
	GetInstance(string, string) (discovery.Instance, bool)
	ListInstances(string, string) []discovery.Instance
}

type Service struct {
	commands  goredis.Cmdable
	discovery instanceDiscovery
	retention time.Duration

	mu      sync.RWMutex
	current map[discovery.InstanceKey]Snapshot
	now     func() time.Time
}

func New(ctx context.Context, client *lucarioredis.Client, discovered *discovery.Discovery, retention time.Duration) *Service {
	svc := &Service{
		commands:  client.Commands(),
		discovery: discovered,
		retention: retention,
		current:   make(map[discovery.InstanceKey]Snapshot),
		now:       time.Now,
	}
	discovered.SetInstanceRemovedHandler(svc.removeCurrent)
	go svc.runCleanup(ctx)
	return svc
}

func (svc *Service) Retention() time.Duration { return svc.retention }

// Handle updates the current snapshot and persists leader history.
func (svc *Service) Handle(msg events.KafkaEngineMetricsEventMessage, isLeader bool) events.Result {
	model := ""
	observedDelayMs := int64(-1)
	defer func() {
		if observedDelayMs >= 0 {
			perf.Record(perf.MetricEngineMetricsObserveDelayMS, int(observedDelayMs),
				perf.Tag{Key: perf.TagModel, Value: model})
		}
	}()
	observedAt, err := time.Parse(time.RFC3339Nano, msg.ObservedAt)
	if err != nil {
		return events.Result{Disposition: events.Drop, Err: fmt.Errorf("invalid observed_at: %w", err)}
	}
	now := svc.now()
	if observedAt.After(now) {
		slog.Warn("clamp future engine metrics observed_at", "cluster_name", msg.ClusterName, "pod_uid", msg.PodUID, "observed_at", msg.ObservedAt, "now", now)
		observedAt = now
	}
	instance, ok := svc.discovery.GetInstance(msg.ClusterName, msg.PodUID)
	if !ok {
		return events.Result{Disposition: events.Drop, Err: fmt.Errorf("engine metrics Pod is not discovered: cluster=%s pod_uid=%s", msg.ClusterName, msg.PodUID)}
	}
	model = instance.ModelName
	observedDelayMs = now.Sub(observedAt).Milliseconds()

	observedMs := observedAt.UnixMilli()
	snapshot := Snapshot{Instance: instance, ObservedMs: observedMs, Metrics: addLucarioMetrics(instance.Name, msg.Metrics)}
	key := discovery.InstanceKey{ClusterName: instance.ClusterName, PodUID: instance.PodUID}

	observedIntervalMs := int64(-1)
	svc.mu.Lock()
	existing, exists := svc.current[key]
	if exists && observedMs < existing.ObservedMs {
		svc.mu.Unlock()
		return events.Result{Disposition: events.Drop, Err: fmt.Errorf("engine metrics observation is older than current snapshot: observed_ms=%d current_ms=%d", observedMs, existing.ObservedMs)}
	}
	if exists && existing.Instance.ModelName == instance.ModelName {
		observedIntervalMs = observedMs - existing.ObservedMs
	}
	svc.current[key] = snapshot
	svc.mu.Unlock()
	if observedIntervalMs >= 0 {
		perf.Record(perf.MetricEngineMetricsObserveIntervalMS, int(observedIntervalMs),
			perf.Tag{Key: perf.TagModel, Value: model})
	}

	if !isLeader || observedMs < now.Add(-svc.retention).UnixMilli() {
		return events.Result{Disposition: events.Ack}
	}
	if err := svc.store(snapshot, now); err != nil {
		slog.Error("store engine metrics history", "model", instance.ModelName, "cluster_name", instance.ClusterName, "namespaced_name", instance.NamespacedName(), "observed_ms", observedMs, "error", err)
		return events.Result{Disposition: events.Drop, Err: err}
	}
	return events.Result{Disposition: events.Ack}
}

func addLucarioMetrics(podName string, metrics map[string]events.MetricFamily) map[string]events.MetricFamily {
	source := "sglang:load1"
	switch {
	case strings.Contains(podName, "prefill"):
		source = "sglang:ttft_slo_rate"
	case strings.Contains(podName, "decode"):
		source = "sglang:tpot_slo_rate"
	}

	mean := metricMean(metrics[source])
	_, exists := metrics[LucarioLoad1Metric]
	if mean == nil && !exists {
		return metrics
	}

	result := make(map[string]events.MetricFamily, len(metrics)+1)
	for name, family := range metrics {
		if name != LucarioLoad1Metric {
			result[name] = family
		}
	}
	if mean != nil {
		result[LucarioLoad1Metric] = events.MetricFamily{Type: "gauge", Samples: []events.MetricSample{{Value: *mean}}}
	}
	return result
}

func metricMean(family events.MetricFamily) *float64 {
	var sum float64
	for _, sample := range family.Samples {
		if math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) {
			return nil
		}
		sum += sample.Value
	}
	if len(family.Samples) == 0 {
		return nil
	}
	mean := sum / float64(len(family.Samples))
	if math.IsNaN(mean) || math.IsInf(mean, 0) {
		return nil
	}
	return &mean
}

func (svc *Service) runCleanup(ctx context.Context) {
	ticker := time.NewTicker(currentCleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			svc.cleanupUndiscovered()
		case <-ctx.Done():
			return
		}
	}
}

func (svc *Service) cleanupUndiscovered() {
	svc.mu.RLock()
	candidates := make(map[discovery.InstanceKey]int64, len(svc.current))
	for key, snapshot := range svc.current {
		candidates[key] = snapshot.ObservedMs
	}
	svc.mu.RUnlock()

	for key, observedMs := range candidates {
		if _, exists := svc.discovery.GetInstance(key.ClusterName, key.PodUID); exists {
			continue
		}
		svc.mu.Lock()
		if snapshot, exists := svc.current[key]; exists && snapshot.ObservedMs == observedMs {
			delete(svc.current, key)
		}
		svc.mu.Unlock()
	}
}

func (svc *Service) removeCurrent(key discovery.InstanceKey) {
	svc.mu.Lock()
	delete(svc.current, key)
	svc.mu.Unlock()
}

func (svc *Service) Current(model string, maxAge time.Duration) ([]Snapshot, CurrentStats) {
	now := svc.now()
	nowMs := now.UnixMilli()
	cutoff := now.Add(-maxAge).UnixMilli()
	instances := svc.discovery.ListInstances(model, "")

	svc.mu.RLock()
	defer svc.mu.RUnlock()
	result := make([]Snapshot, 0, len(instances))
	var stats CurrentStats
	for _, instance := range instances {
		snapshot, ok := svc.current[discovery.InstanceKey{ClusterName: instance.ClusterName, PodUID: instance.PodUID}]
		switch {
		case !ok || snapshot.Instance.ModelName != instance.ModelName:
			stats.Missing++
			snapshot = Snapshot{}
		case snapshot.ObservedMs < cutoff:
			stats.Stale++
			stats.MaxAgeMs = max(stats.MaxAgeMs, max(int64(0), nowMs-snapshot.ObservedMs))
			snapshot = Snapshot{}
		default:
			stats.Fresh++
			stats.MaxAgeMs = max(stats.MaxAgeMs, max(int64(0), nowMs-snapshot.ObservedMs))
		}
		snapshot.Instance = instance
		result = append(result, snapshot)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Instance.ClusterName != result[j].Instance.ClusterName {
			return result[i].Instance.ClusterName < result[j].Instance.ClusterName
		}
		return result[i].Instance.PodUID < result[j].Instance.PodUID
	})
	return result, stats
}

func (svc *Service) History(model string, fromMs, toMs, limit int64, cursor string) (page HistoryPage, err error) {
	start := time.Now()
	defer perf.RecordCostUS(perf.MetricRedisCostUS, start, func(panicked bool) []perf.Tag {
		status := "ok"
		if err != nil || panicked {
			status = "error"
		}
		return []perf.Tag{
			perf.Tag{Key: perf.TagOp, Value: perf.RedisOpEngineMetricsHistory},
			perf.Tag{Key: perf.TagStatus, Value: status},
			perf.Tag{Key: perf.TagModel, Value: model},
		}
	})
	min := strconv.FormatInt(fromMs, 10)
	if cursor != "" {
		cursorMs, err := strconv.ParseInt(cursor, 10, 64)
		if err != nil || cursorMs < fromMs || cursorMs >= toMs {
			return HistoryPage{}, fmt.Errorf("invalid cursor")
		}
		min = "(" + cursor
	}

	indexKey := modelIndexKey(model)
	items, err := svc.commands.ZRangeByScoreWithScores(indexKey, &goredis.ZRangeBy{Min: min, Max: strconv.FormatInt(toMs, 10), Count: limit}).Result()
	if err != nil {
		return HistoryPage{}, fmt.Errorf("read metrics index: %w", err)
	}
	if int64(len(items)) == limit {
		lastScore := int64(items[len(items)-1].Score)
		items, err = svc.commands.ZRangeByScoreWithScores(indexKey, &goredis.ZRangeBy{Min: min, Max: strconv.FormatInt(lastScore, 10)}).Result()
		if err != nil {
			return HistoryPage{}, fmt.Errorf("complete metrics timestamp group: %w", err)
		}
	}

	page = HistoryPage{Model: model, FromMs: fromMs, ToMs: toMs}
	if len(items) == 0 {
		return page, nil
	}
	refs := make([]historyRef, 0, len(items))
	keys := make([]string, 0, len(items))
	for _, item := range items {
		ref, ok := parseIndexMember(item.Member)
		if !ok {
			continue
		}
		refs = append(refs, ref)
		keys = append(keys, dataKey(model, ref.cluster, ref.podUID, ref.observedMs))
	}
	if len(keys) == 0 {
		return page, nil
	}
	values, err := svc.commands.MGet(keys...).Result()
	if err != nil {
		return HistoryPage{}, fmt.Errorf("read metrics data: %w", err)
	}

	grouped := make(map[discovery.InstanceKey]*InstanceHistory)
	for i, value := range values {
		if value == nil {
			continue
		}
		raw, ok := redisBytes(value)
		if !ok {
			continue
		}
		var stored storedObservation
		if err := msgpack.Unmarshal(raw, &stored); err != nil {
			slog.Warn("skip invalid engine metrics history", "key", keys[i], "error", err)
			continue
		}
		ref := refs[i]
		key := discovery.InstanceKey{ClusterName: ref.cluster, PodUID: ref.podUID}
		history := grouped[key]
		if history == nil {
			history = &InstanceHistory{Cluster: ref.cluster, PodUID: ref.podUID}
			grouped[key] = history
		}
		history.Observations = append(history.Observations, Observation{ObservedMs: ref.observedMs, Metrics: stored.Metrics})
	}
	for _, history := range grouped {
		page.Instances = append(page.Instances, *history)
	}
	sort.Slice(page.Instances, func(i, j int) bool {
		if page.Instances[i].Cluster != page.Instances[j].Cluster {
			return page.Instances[i].Cluster < page.Instances[j].Cluster
		}
		return page.Instances[i].PodUID < page.Instances[j].PodUID
	})

	lastScore := int64(items[len(items)-1].Score)
	more, err := svc.commands.ZCount(indexKey, "("+strconv.FormatInt(lastScore, 10), strconv.FormatInt(toMs, 10)).Result()
	if err != nil {
		return HistoryPage{}, fmt.Errorf("check metrics next page: %w", err)
	}
	if more > 0 {
		page.NextCursor = strconv.FormatInt(lastScore, 10)
	}
	return page, nil
}

func (svc *Service) store(snapshot Snapshot, now time.Time) (err error) {
	start := time.Now()
	model := snapshot.Instance.ModelName
	defer perf.RecordCostUS(perf.MetricRedisCostUS, start, func(panicked bool) []perf.Tag {
		status := "ok"
		if err != nil || panicked {
			status = "error"
		}
		return []perf.Tag{
			perf.Tag{Key: perf.TagOp, Value: perf.RedisOpEngineMetricsStore},
			perf.Tag{Key: perf.TagStatus, Value: status},
			perf.Tag{Key: perf.TagModel, Value: model},
		}
	})
	payload, err := msgpack.Marshal(storedObservation{Metrics: snapshot.Metrics})
	if err != nil {
		return fmt.Errorf("encode metrics data: %w", err)
	}
	observedMs := snapshot.ObservedMs
	dataTTL := time.UnixMilli(observedMs).Add(svc.retention + dataTTLGrace).Sub(now)
	if dataTTL <= 0 {
		return fmt.Errorf("metrics data TTL must be positive: %v", dataTTL)
	}
	indexKey := modelIndexKey(model)
	member := fmt.Sprintf("%s/%s/%d", snapshot.Instance.ClusterName, snapshot.Instance.PodUID, observedMs)
	_, err = svc.commands.Pipelined(func(pipe goredis.Pipeliner) error {
		pipe.Set(dataKey(model, snapshot.Instance.ClusterName, snapshot.Instance.PodUID, observedMs), payload, dataTTL)
		pipe.ZAdd(indexKey, &goredis.Z{Score: float64(observedMs), Member: member})
		pipe.ZRemRangeByScore(indexKey, "0", "("+strconv.FormatInt(now.Add(-svc.retention).UnixMilli(), 10))
		pipe.Expire(indexKey, svc.retention)
		return nil
	})
	if err != nil {
		return fmt.Errorf("execute Redis transaction: %w", err)
	}
	return nil
}

type historyRef struct {
	cluster    string
	podUID     string
	observedMs int64
}

func parseIndexMember(value interface{}) (historyRef, bool) {
	member, ok := value.(string)
	if !ok {
		return historyRef{}, false
	}
	lastSlash := strings.LastIndexByte(member, '/')
	if lastSlash <= 0 || lastSlash == len(member)-1 {
		return historyRef{}, false
	}
	secondSlash := strings.LastIndexByte(member[:lastSlash], '/')
	if secondSlash <= 0 || secondSlash == lastSlash-1 {
		return historyRef{}, false
	}
	observedMs, err := strconv.ParseInt(member[lastSlash+1:], 10, 64)
	if err != nil {
		return historyRef{}, false
	}
	return historyRef{cluster: member[:secondSlash], podUID: member[secondSlash+1 : lastSlash], observedMs: observedMs}, true
}

func redisBytes(value interface{}) ([]byte, bool) {
	switch value := value.(type) {
	case string:
		return []byte(value), true
	case []byte:
		return value, true
	default:
		return nil, false
	}
}

func dataKey(model, cluster, podUID string, observedMs int64) string {
	return fmt.Sprintf("lucario:engine_metrics:{%s}:data:%s:%s:%d", model, cluster, podUID, observedMs)
}

func modelIndexKey(model string) string { return "lucario:engine_metrics:{" + model + "}:index" }
