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
		{requested: 0, want: 15 * time.Second},
		{requested: 30_000, want: 30 * time.Second},
	} {
		got, err := engineMetricsMaxAge(test.requested)
		if err != nil || got != test.want {
			t.Fatalf("engineMetricsMaxAge(%d) = %v, %v", test.requested, got, err)
		}
	}
	if _, err := engineMetricsMaxAge(-1); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative max age error = %v", err)
	}
	if _, err := engineMetricsMaxAge(math.MaxInt64); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("overflowing max age error = %v", err)
	}
}

func TestMetricFamiliesPreserveSamples(t *testing.T) {
	timestamp := int64(123)
	converted := metricFamilies(map[string]events.MetricFamily{
		"load": {
			Type: "gauge",
			Samples: []events.MetricSample{{
				Value: math.NaN(), Labels: map[string]string{"rank": "0"}, Timestamp: &timestamp,
			}},
		},
	})
	sample := converted["load"].Samples[0]
	if !math.IsNaN(sample.Value) || sample.Timestamp == nil || *sample.Timestamp != timestamp || sample.Labels["rank"] != "0" {
		t.Fatalf("converted sample = %+v", sample)
	}
}
