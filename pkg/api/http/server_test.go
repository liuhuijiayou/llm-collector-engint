package http

import (
	stdhttp "net/http"
	"net/http/httptest"
	"testing"
)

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
