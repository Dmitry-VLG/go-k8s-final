package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIngestAndAnalyze(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := newEngine(4)
	go e.run(ctx)
	body := []byte(`{"timestamp":"2026-01-01T00:00:00Z","cpu":12,"rps":100}`)
	w := httptest.NewRecorder()
	e.routes().ServeHTTP(w, httptest.NewRequest("POST", "/ingest", bytes.NewReader(body)))
	if w.Code != http.StatusAccepted {
		t.Fatalf("ingest status %d: %s", w.Code, w.Body.String())
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		w = httptest.NewRecorder()
		e.routes().ServeHTTP(w, httptest.NewRequest("GET", "/analyze", nil))
		if w.Code == http.StatusOK {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("accepted event was not processed")
}

func TestMetricsCountIngestAndLatency(t *testing.T) {
	e := newEngine(1)
	w := httptest.NewRecorder()
	e.routes().ServeHTTP(w, httptest.NewRequest("POST", "/ingest", bytes.NewBufferString(`{"timestamp":"2026-01-01T00:00:00Z","cpu":12,"rps":100}`)))
	w = httptest.NewRecorder()
	e.routes().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `service_http_requests_total{route="ingest",status="Accepted"} 1`) || !strings.Contains(w.Body.String(), `service_http_request_duration_seconds_count{route="ingest"} 1`) {
		t.Fatalf("missing metrics, status %d: %s", w.Code, w.Body.String())
	}
}

func TestRejectInvalidCPU(t *testing.T) {
	e := newEngine(1)
	w := httptest.NewRecorder()
	e.routes().ServeHTTP(w, httptest.NewRequest("POST", "/ingest", bytes.NewBufferString(`{"timestamp":"2026-01-01T00:00:00Z","cpu":101,"rps":10}`)))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status %d", w.Code)
	}
}
