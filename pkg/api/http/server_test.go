package http

import (
	"encoding/json"
	"math"
	stdhttp "net/http"
	"net/http/httptest"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/enginemetrics"
)

func TestJSONHistoryConvertsNonFiniteValues(t *testing.T) {
	page := enginemetrics.HistoryPage{Instances: []enginemetrics.InstanceHistory{{
		Observations: []enginemetrics.Observation{{Metrics: map[string]events.MetricFamily{
			"load": {Samples: []events.MetricSample{{Value: math.NaN()}, {Value: 1.5}}},
		}}},
	}}}
	encoded, err := json.Marshal(jsonHistoryPage(page))
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != `{"model":"","from_ms":0,"to_ms":0,"instances":[{"cluster":"","pod_uid":"","observations":[{"observed_ms":0,"status":"","metrics":{"load":{"type":"","samples":[{"value":null,"labels":null},{"value":1.5,"labels":null}]}}}]}]}` {
		t.Fatalf("JSON = %s", encoded)
	}
}

func TestRecentHistoryRange(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	retention := 10 * time.Minute
	if !recentHistoryRange(now.Add(-retention).UnixMilli(), now.UnixMilli(), now, retention) {
		t.Fatal("current retention window rejected")
	}
	if recentHistoryRange(now.Add(-retention-historyTimeTolerance-time.Millisecond).UnixMilli(), now.UnixMilli(), now, retention) {
		t.Fatal("expired history window accepted")
	}
	if recentHistoryRange(now.Add(-time.Minute).UnixMilli(), now.Add(historyTimeTolerance+time.Millisecond).UnixMilli(), now, retention) {
		t.Fatal("future history window accepted")
	}
}

func TestHealthAndActiveGate(t *testing.T) {
	server := NewServer()
	handler := server.Handler()

	request := func(path string) int {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(stdhttp.MethodGet, path, nil))
		return recorder.Code
	}

	if got := request("/healthz"); got != stdhttp.StatusServiceUnavailable {
		t.Fatalf("not ready status = %d", got)
	}
	server.SetReady(true)
	if got := request("/healthz"); got != stdhttp.StatusOK {
		t.Fatalf("healthy status = %d", got)
	}
	server.SetReady(false)
	if got := request("/healthz"); got != stdhttp.StatusServiceUnavailable {
		t.Fatalf("shutting down status = %d", got)
	}
	server.SetReady(true)
	if got := request("/"); got != stdhttp.StatusServiceUnavailable {
		t.Fatalf("inactive status = %d", got)
	}
	server.SetActive(true)
	if got := request("/missing"); got != stdhttp.StatusNotFound {
		t.Fatalf("active missing asset status = %d", got)
	}
}
