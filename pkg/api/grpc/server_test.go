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
