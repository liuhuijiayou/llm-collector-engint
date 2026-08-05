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

func TestLoad1(t *testing.T) {
	got := load1(map[string]events.MetricFamily{
		"lucario:load1": {Samples: []events.MetricSample{{Value: 2}}},
		"sglang:load1":  {Samples: []events.MetricSample{{Value: 99}}},
	})
	if got == nil || *got != 2 {
		t.Fatalf("load1() = %v", got)
	}
	if got := load1(map[string]events.MetricFamily{"sglang:load1": {Samples: []events.MetricSample{{Value: 99}}}}); got != nil {
		t.Fatalf("load1() derived raw metric: %v", *got)
	}
}
