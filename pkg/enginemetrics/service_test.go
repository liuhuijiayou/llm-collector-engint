package enginemetrics

import (
	"math"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/discovery"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/go-redis/redis/v7"
)

type staticDiscovery struct {
	instance discovery.Instance
}

func (d staticDiscovery) GetInstance(clusterName, podUID string) (discovery.Instance, bool) {
	return d.instance, clusterName == d.instance.ClusterName && podUID == d.instance.PodUID
}

func (d staticDiscovery) ListInstances(model, _ string) []discovery.Instance {
	if model != d.instance.ModelName {
		return nil
	}
	return []discovery.Instance{d.instance}
}

func TestMetricsWithLoad1(t *testing.T) {
	metrics := map[string]events.MetricFamily{
		"sglang:ttft_slo_rate": {Samples: []events.MetricSample{{Value: 1}, {Value: 3}}},
		"sglang:tpot_slo_rate": {Samples: []events.MetricSample{{Value: 4}, {Value: 6}}},
		"sglang:load1":         {Samples: []events.MetricSample{{Value: 7}, {Value: 9}}},
		LucarioLoad1Metric:     {Samples: []events.MetricSample{{Value: 99}}},
	}
	for _, test := range []struct {
		podName string
		want    float64
	}{
		{podName: "worker-prefill-0", want: 2},
		{podName: "worker-decode-0", want: 5},
		{podName: "worker-0", want: 8},
	} {
		got := addLucarioMetrics(test.podName, metrics)
		family := got[LucarioLoad1Metric]
		if family.Type != "gauge" || len(family.Samples) != 1 || family.Samples[0].Value != test.want {
			t.Errorf("addLucarioMetrics(%q) = %+v", test.podName, family)
		}
	}
	if metrics[LucarioLoad1Metric].Samples[0].Value != 99 {
		t.Fatal("addLucarioMetrics modified its input")
	}

	for name, family := range map[string]events.MetricFamily{
		"missing":  {},
		"empty":    {Samples: []events.MetricSample{}},
		"NaN":      {Samples: []events.MetricSample{{Value: math.NaN()}}},
		"infinity": {Samples: []events.MetricSample{{Value: math.Inf(1)}}},
		"overflow": {Samples: []events.MetricSample{{Value: math.MaxFloat64}, {Value: math.MaxFloat64}}},
	} {
		got := addLucarioMetrics("worker-0", map[string]events.MetricFamily{
			"sglang:load1":     family,
			LucarioLoad1Metric: {Samples: []events.MetricSample{{Value: 99}}},
		})
		if _, exists := got[LucarioLoad1Metric]; exists {
			t.Errorf("%s source retained %s", name, LucarioLoad1Metric)
		}
	}
}

func TestCurrentKeepsNewestObservation(t *testing.T) {
	now := time.Date(2026, 7, 31, 12, 0, 0, 0, time.UTC)
	instance := discovery.Instance{ClusterName: "cluster-a", PodUID: "uid-a", ModelName: "model-a", Namespace: "default", Name: "pod-a"}
	svc := &Service{
		discovery: staticDiscovery{instance: instance},
		retention: time.Hour,
		current:   make(map[discovery.InstanceKey]Snapshot),
		now:       func() time.Time { return now },
	}
	family := map[string]events.MetricFamily{
		"sglang:load0": {Type: "gauge", Samples: []events.MetricSample{{Value: math.Inf(1)}}},
	}
	handleEvent(t, svc, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: now.Add(-time.Second).Format(time.RFC3339Nano), Metrics: family,
	})
	result := handleResult(t, svc, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: now.Add(-2 * time.Second).Format(time.RFC3339Nano),
	}, false)
	if result.Disposition != events.Drop || result.Err == nil {
		t.Fatalf("Handle() = %+v", result)
	}

	current, _ := svc.Current("model-a", 15*time.Second)
	if len(current) != 1 || current[0].ObservedMs != now.Add(-time.Second).UnixMilli() || !math.IsInf(current[0].Metrics["sglang:load0"].Samples[0].Value, 1) {
		t.Fatalf("Current() = %+v", current)
	}
	if got, _ := svc.Current("model-a", 500*time.Millisecond); len(got) != 1 || got[0].Metrics != nil {
		t.Fatalf("stale Current() = %+v", got)
	}

	handleEvent(t, svc, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: now.Format(time.RFC3339Nano), Metrics: map[string]events.MetricFamily{},
	})
	current, _ = svc.Current("model-a", 500*time.Millisecond)
	if len(current) != 1 || current[0].ObservedMs != now.UnixMilli() || current[0].Metrics == nil || len(current[0].Metrics) != 0 {
		t.Fatalf("empty Current() = %+v", current)
	}
}

func TestFutureObservationUsesLucarioTime(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	instance := discovery.Instance{ClusterName: "cluster-a", PodUID: "uid-a", ModelName: "model-a"}
	svc := &Service{
		discovery: staticDiscovery{instance: instance},
		retention: time.Hour,
		current:   make(map[discovery.InstanceKey]Snapshot),
		now:       func() time.Time { return now },
	}
	handleEvent(t, svc, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: now.Add(time.Hour).Format(time.RFC3339Nano),
	})
	current, _ := svc.Current("model-a", time.Second)
	if len(current) != 1 || current[0].ObservedMs != now.UnixMilli() {
		t.Fatalf("Current() = %+v", current)
	}
}

func TestCurrentDoesNotUseRedisRetention(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	instance := discovery.Instance{ClusterName: "cluster-a", PodUID: "uid-a", ModelName: "model-a"}
	svc := &Service{
		discovery: staticDiscovery{instance: instance},
		retention: time.Second,
		current:   make(map[discovery.InstanceKey]Snapshot),
		now:       func() time.Time { return now },
	}
	handleEvent(t, svc, events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: now.Add(-10 * time.Second).Format(time.RFC3339Nano),
	})
	if current, _ := svc.Current("model-a", time.Minute); len(current) != 1 {
		t.Fatalf("Current() = %+v", current)
	}
}

type listDiscovery []discovery.Instance

func (d listDiscovery) GetInstance(clusterName, podUID string) (discovery.Instance, bool) {
	for _, instance := range d {
		if instance.ClusterName == clusterName && instance.PodUID == podUID {
			return instance, true
		}
	}
	return discovery.Instance{}, false
}

func (d listDiscovery) ListInstances(model, _ string) []discovery.Instance {
	var result []discovery.Instance
	for _, instance := range d {
		if instance.ModelName == model {
			result = append(result, instance)
		}
	}
	return result
}

func TestCurrentStats(t *testing.T) {
	now := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
	instances := listDiscovery{
		{ClusterName: "cluster-a", PodUID: "fresh", ModelName: "model-a"},
		{ClusterName: "cluster-a", PodUID: "stale", ModelName: "model-a"},
		{ClusterName: "cluster-a", PodUID: "missing", ModelName: "model-a"},
		{ClusterName: "cluster-a", PodUID: "reassigned", ModelName: "model-a"},
	}
	svc := &Service{
		discovery: instances,
		current: map[discovery.InstanceKey]Snapshot{
			{ClusterName: "cluster-a", PodUID: "fresh"}: {
				Instance: instances[0], ObservedMs: now.Add(-10 * time.Second).UnixMilli(),
				Metrics: map[string]events.MetricFamily{"fresh": {}},
			},
			{ClusterName: "cluster-a", PodUID: "stale"}: {
				Instance: instances[1], ObservedMs: now.Add(-20 * time.Second).UnixMilli(),
				Metrics: map[string]events.MetricFamily{"stale": {}},
			},
			{ClusterName: "cluster-a", PodUID: "reassigned"}: {
				Instance:   discovery.Instance{ClusterName: "cluster-a", PodUID: "reassigned", ModelName: "model-old"},
				ObservedMs: now.Add(-30 * time.Second).UnixMilli(),
			},
		},
		now: func() time.Time { return now },
	}

	current, stats := svc.Current("model-a", 10*time.Second)
	if stats != (CurrentStats{Fresh: 1, Stale: 1, Missing: 2, MaxAgeMs: 20_000}) {
		t.Fatalf("CurrentStats = %+v", stats)
	}
	if len(current) != 4 {
		t.Fatalf("Current() = %+v", current)
	}
	if _, exists := current[0].Metrics["fresh"]; !exists {
		t.Fatalf("Current() = %+v", current)
	}
	for _, snapshot := range current[1:] {
		if snapshot.Metrics != nil || snapshot.ObservedMs != 0 {
			t.Fatalf("non-fresh snapshot retained data: %+v", snapshot)
		}
	}
}

func TestCleanupRemovesOnlyUndiscoveredPods(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	live := discovery.Instance{ClusterName: "cluster-a", PodUID: "uid-live", ModelName: "model-a"}
	liveKey := discovery.InstanceKey{ClusterName: live.ClusterName, PodUID: live.PodUID}
	deletedKey := discovery.InstanceKey{ClusterName: "cluster-a", PodUID: "uid-deleted"}
	svc := &Service{
		discovery: staticDiscovery{instance: live},
		current: map[discovery.InstanceKey]Snapshot{
			liveKey:    {Instance: live, ObservedMs: now.Add(-time.Hour).UnixMilli()},
			deletedKey: {Instance: discovery.Instance{ClusterName: deletedKey.ClusterName, PodUID: deletedKey.PodUID}, ObservedMs: now.UnixMilli()},
		},
	}
	svc.cleanupUndiscovered()
	if _, exists := svc.current[liveKey]; !exists {
		t.Fatal("live Pod snapshot removed")
	}
	if _, exists := svc.current[deletedKey]; exists {
		t.Fatal("deleted Pod snapshot retained")
	}
}

func TestStoreFailureDropsWithoutRetry(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	instance := discovery.Instance{ClusterName: "cluster-a", PodUID: "uid-a", ModelName: "model-a"}
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	svc := &Service{
		commands:  client,
		discovery: staticDiscovery{instance: instance},
		retention: time.Hour,
		current:   make(map[discovery.InstanceKey]Snapshot),
		now:       func() time.Time { return now },
	}
	event := events.KafkaEngineMetricsEventMessage{
		ClusterName: "cluster-a", PodUID: "uid-a", ObservedAt: now.Format(time.RFC3339Nano),
	}
	result := svc.Handle(event, true)
	if result.Disposition != events.Drop || result.Err == nil {
		t.Fatalf("Handle() = %+v", result)
	}
}

func TestStoreRejectsNonPositiveDataTTL(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	svc := &Service{retention: time.Hour}
	snapshot := Snapshot{ObservedMs: now.Add(-svc.retention - dataTTLGrace).UnixMilli()}
	if err := svc.store(snapshot, now); err == nil {
		t.Fatal("store accepted non-positive data TTL")
	}
}

func TestRedisHistoryWriteTTLAndPagination(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	retention := 10 * time.Minute
	instance := discovery.Instance{ClusterName: "cluster-a", PodUID: "uid-a", ModelName: "model-a", Name: "worker-prefill-0"}
	server := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	svc := &Service{
		commands:  client,
		discovery: staticDiscovery{instance: instance},
		retention: retention,
		current:   make(map[discovery.InstanceKey]Snapshot),
		now:       func() time.Time { return now },
	}

	first := now.Add(-2 * time.Second).UnixMilli()
	second := now.Add(-time.Second).UnixMilli()
	for _, observedMs := range []int64{first, second} {
		result := handleResult(t, svc, events.KafkaEngineMetricsEventMessage{
			ClusterName: "cluster-a", PodUID: "uid-a",
			ObservedAt: time.UnixMilli(observedMs).Format(time.RFC3339Nano),
			Metrics: map[string]events.MetricFamily{
				"sglang:ttft_slo_rate": {Samples: []events.MetricSample{{Value: 1}, {Value: 3}}},
			},
		}, true)
		if result.Disposition != events.Ack || result.Err != nil {
			t.Fatalf("Handle() = %+v", result)
		}
		wantTTL := time.UnixMilli(observedMs).Add(retention + dataTTLGrace).Sub(now)
		if ttl := server.TTL(dataKey("model-a", "cluster-a", "uid-a", observedMs)); ttl != wantTTL {
			t.Fatalf("data TTL = %v", ttl)
		}
	}
	if ttl := server.TTL(modelIndexKey("model-a")); ttl != retention {
		t.Fatalf("index TTL = %v", ttl)
	}

	page, err := svc.History("model-a", now.Add(-3*time.Second).UnixMilli(), now.UnixMilli(), 1, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Instances) != 1 || len(page.Instances[0].Observations) != 1 || page.Instances[0].Observations[0].ObservedMs != first || page.NextCursor == "" {
		t.Fatalf("first page = %+v", page)
	}
	load1 := page.Instances[0].Observations[0].Metrics[LucarioLoad1Metric]
	if load1.Type != "gauge" || len(load1.Samples) != 1 || load1.Samples[0].Value != 2 {
		t.Fatalf("stored %s = %+v", LucarioLoad1Metric, load1)
	}
	page, err = svc.History("model-a", now.Add(-3*time.Second).UnixMilli(), now.UnixMilli(), 1, page.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Instances) != 1 || len(page.Instances[0].Observations) != 1 || page.Instances[0].Observations[0].ObservedMs != second || page.NextCursor != "" {
		t.Fatalf("second page = %+v", page)
	}
}

func handleEvent(t *testing.T, svc *Service, event events.KafkaEngineMetricsEventMessage) {
	t.Helper()
	result := handleResult(t, svc, event, false)
	if result.Disposition != events.Ack || result.Err != nil {
		t.Fatalf("Handle() = %+v", result)
	}
}

func handleResult(t *testing.T, svc *Service, event events.KafkaEngineMetricsEventMessage, isLeader bool) events.Result {
	t.Helper()
	return svc.Handle(event, isLeader)
}

func TestIndexMemberAndKeys(t *testing.T) {
	ref, ok := parseIndexMember("cluster/a/pod-a/1785484800000")
	if !ok || ref.cluster != "cluster/a" || ref.podUID != "pod-a" || ref.observedMs != 1785484800000 {
		t.Fatalf("parseIndexMember() = %+v, %v", ref, ok)
	}
	if got := dataKey("model-a", "cluster-a", "pod-a", 123); got != "lucario:engine_metrics:{model-a}:data:cluster-a:pod-a:123" {
		t.Fatalf("dataKey() = %q", got)
	}
	if got := modelIndexKey("model-a"); got != "lucario:engine_metrics:{model-a}:index" {
		t.Fatalf("modelIndexKey() = %q", got)
	}
	if _, ok := parseIndexMember("invalid"); ok {
		t.Fatal("invalid index member accepted")
	}
}
