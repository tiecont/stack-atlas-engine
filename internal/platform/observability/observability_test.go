package observability

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMetricsPrometheusOutputAndConcurrency(t *testing.T) {
	m := NewMetrics()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			m.IncActiveJobs()
			m.ObserveSandboxStartup(20 * time.Millisecond)
			m.ObserveQueueWait(120 * time.Millisecond)
			if idx%2 == 0 {
				m.RecordExecution("PASSED", 150*time.Millisecond)
			} else {
				m.RecordExecution("TIMEOUT", 1200*time.Millisecond)
				m.IncPublishFailures()
				m.IncCleanupFailures()
				m.IncDLQPublished("invalid_contract")
			}
			m.DecActiveJobs()
		}(i)
	}
	wg.Wait()

	var buf bytes.Buffer
	m.WritePrometheus(&buf)
	out := buf.String()

	required := []string{
		`# TYPE engine_executions_total counter`,
		`engine_executions_total{outcome="PASSED"} 4`,
		`engine_executions_total{outcome="TIMEOUT"} 4`,
		`# TYPE engine_execution_duration_seconds histogram`,
		`engine_execution_duration_seconds_bucket{le="0.25"} 4`,
		`engine_execution_duration_seconds_bucket{le="+Inf"} 8`,
		`engine_execution_duration_seconds_count 8`,
		`# TYPE engine_execution_timeouts_total counter`,
		`engine_execution_timeouts_total 4`,
		`# TYPE engine_publish_failures_total counter`,
		`engine_publish_failures_total 4`,
		`# TYPE engine_cleanup_failures_total counter`,
		`engine_cleanup_failures_total 4`,
		`# TYPE engine_active_jobs gauge`,
		`engine_active_jobs 0`,
		`# TYPE engine_sandbox_startup_seconds histogram`,
		`engine_sandbox_startup_seconds_count 8`,
		`# TYPE engine_dlq_published_total counter`,
		`engine_dlq_published_total{failure_class="invalid_contract"} 4`,
		`# TYPE engine_queue_wait_seconds histogram`,
		`engine_queue_wait_seconds_count 8`,
	}
	for _, want := range required {
		if !strings.Contains(out, want) {
			t.Errorf("metrics output missing %q\nfull output:\n%s", want, out)
		}
	}
}

func TestServerEndpointsAndReadinessLifecycle(t *testing.T) {
	m := NewMetrics()
	m.IncActiveJobs()
	m.RecordExecution("FAILED", 200*time.Millisecond)

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	srv, err := NewServer("127.0.0.1:0", m, logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	h := srv.Handler()

	// Liveness returns 200.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Fatalf("/healthz = %d %q", rec.Code, rec.Body.String())
	}

	// Readiness returns 503 before SetReady(true).
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before ready = %d, want 503", rec.Code)
	}

	srv.SetReady(true)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ready"`) {
		t.Fatalf("/readyz after ready = %d %q", rec.Code, rec.Body.String())
	}

	// Metrics endpoint returns Prometheus text exposition.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Errorf("/metrics Content-Type = %q", ct)
	}
	if !strings.Contains(rec.Body.String(), `engine_executions_total{outcome="FAILED"} 1`) {
		t.Errorf("/metrics missing FAILED execution count: %s", rec.Body.String())
	}

	// Non-GET/HEAD requests are rejected.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /metrics = %d, want 405", rec.Code)
	}
}

func TestServerStartAndCleanShutdownOnCancel(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	srv, err := NewServer("127.0.0.1:0", NewMetrics(), logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	addr, errCh, err := srv.Start(ctx)
	if err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	srv.SetReady(true)

	resp, err := http.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d", resp.StatusCode)
	}

	cancel()
	select {
	case serveErr := <-errCh:
		if serveErr != nil {
			t.Fatalf("server exited with error = %v", serveErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down within 2s after context cancel")
	}
}

func TestNewServerValidation(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	if _, err := NewServer("", NewMetrics(), logger); err == nil {
		t.Fatal("NewServer with empty addr succeeded, want error")
	}
	if _, err := NewServer(":9090", NewMetrics(), nil); err == nil {
		t.Fatal("NewServer with nil logger succeeded, want error")
	}
}

func TestReadyzGatesOnLiveDependencyChecks(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	srv, err := NewServer("127.0.0.1:0", NewMetrics(), logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	srv.SetReady(true)
	srv.SetReadinessCheck("sandbox", func(context.Context) error { return nil })
	srv.SetReadinessCheck("kafka", func(context.Context) error { return errors.New("broker unreachable") })

	h := srv.Handler()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with failing check = %d, want 503; body=%q", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "broker unreachable") {
		t.Errorf("expected failing check reason in body, got %q", rec.Body.String())
	}

	srv.SetReadinessCheck("kafka", func(context.Context) error { return nil })
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ready"`) {
		t.Fatalf("/readyz with passing checks = %d %q, want 200 ready", rec.Code, rec.Body.String())
	}
}
