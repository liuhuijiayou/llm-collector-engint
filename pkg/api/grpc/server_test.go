package grpc

import (
	"math"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEngineMetricsMaxAge(t *testing.T) {
	for _, test := range []struct {
		requested int64
		want      time.Duration
	}{
		{requested: 30_000, want: 30 * time.Second},
	} {
		got, err := engineMetricsMaxAge(test.requested)
		if err != nil || got != test.want {
			t.Fatalf("engineMetricsMaxAge(%d) = %v, %v", test.requested, got, err)
		}
	}
	for _, requested := range []int64{-1, 0} {
		if _, err := engineMetricsMaxAge(requested); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("non-positive max age %d error = %v", requested, err)
		}
	}
	if _, err := engineMetricsMaxAge(math.MaxInt64); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("overflowing max age error = %v", err)
	}
}

func TestMetricMean(t *testing.T) {
	mean := metricMean(events.MetricFamily{Samples: []events.MetricSample{
		{Value: 1}, {Value: 2}, {Value: 3},
	}})
	if mean == nil || *mean != 2 {
		t.Fatalf("metricMean() = %v", mean)
	}
	for name, family := range map[string]events.MetricFamily{
		"empty":    {},
		"NaN":      {Samples: []events.MetricSample{{Value: 1}, {Value: math.NaN()}}},
		"infinity": {Samples: []events.MetricSample{{Value: 1}, {Value: math.Inf(1)}}},
	} {
		if mean := metricMean(family); mean != nil {
			t.Fatalf("%s metricMean() = %v", name, *mean)
		}
	}
}

func TestLoad1(t *testing.T) {
	metrics := map[string]events.MetricFamily{
		"sglang:ttft_slo_rate": {Samples: []events.MetricSample{{Value: 1}, {Value: 3}}},
		"sglang:tpot_slo_rate": {Samples: []events.MetricSample{{Value: 4}, {Value: 6}}},
		"sglang:load1":         {Samples: []events.MetricSample{{Value: 7}, {Value: 9}}},
	}
	for _, test := range []struct {
		podName string
		metrics map[string]events.MetricFamily
		want    *float64
	}{
		{podName: "worker-prefill-0", metrics: metrics, want: float64Pointer(2)},
		{podName: "worker-decode-0", metrics: metrics, want: float64Pointer(5)},
		{podName: "worker-0", metrics: metrics, want: float64Pointer(8)},
		{podName: "worker-prefill-0", metrics: map[string]events.MetricFamily{"sglang:load1": metrics["sglang:load1"]}},
	} {
		got := load1(test.podName, test.metrics)
		if got == nil && test.want != nil || got != nil && (test.want == nil || *got != *test.want) {
			t.Errorf("load1(%q) = %v, want %v", test.podName, got, test.want)
		}
	}
}

func float64Pointer(value float64) *float64 { return &value }
