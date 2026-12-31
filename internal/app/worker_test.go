package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"stack-atlas-engine/internal/contracts/executionv1"
	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/config"
	"stack-atlas-engine/internal/platform/kafka"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/registry"
)

type startupWriter struct {
	bytes.Buffer
	started chan struct{}
	once    sync.Once
}

func (w *startupWriter) Write(p []byte) (int, error) {
	n, err := w.Buffer.Write(p)
	w.once.Do(func() { close(w.started) })
	return n, err
}

func TestWorkerRunWaitsForCancellationAndLogsLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	output := &startupWriter{started: make(chan struct{})}
	logger := slog.New(slog.NewJSONHandler(output, nil))
	worker, err := NewWorker(logger)
	if err != nil {
		t.Fatalf("NewWorker() error = %v", err)
	}
	done := make(chan struct{})
	go func() {
		_ = worker.Run(ctx)
		close(done)
	}()

	select {
	case <-output.started:
	case <-time.After(time.Second):
		t.Fatal("worker did not log startup")
	}

	select {
	case <-done:
		t.Fatal("worker returned before its context was canceled")
	default:
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after its context was canceled")
	}

	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected startup and shutdown log records, got %d: %q", len(lines), output.String())
	}

	var records []map[string]any
	for _, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log record is not valid JSON: %v", err)
		}
		records = append(records, record)
	}
	if got := records[0]["msg"]; got != "worker started" {
		t.Errorf("startup message = %v, want %q", got, "worker started")
	}
	if got := records[1]["msg"]; got != "worker stopped" {
		t.Errorf("shutdown message = %v, want %q", got, "worker stopped")
	}
	if got := records[1]["cause"]; got != context.Canceled.Error() {
		t.Errorf("shutdown cause = %v, want %q", got, context.Canceled)
	}
}

func TestNewWorkerRequiresLogger(t *testing.T) {
	if _, err := NewWorker(nil); err == nil {
		t.Fatal("NewWorker(nil) succeeded, want an error")
	}
}

func TestNewWorkerRejectsPartialKafkaWiring(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	if _, err := NewWorker(logger, WithKafka(&fakeRecordLoop{}, nil)); err == nil {
		t.Fatal("NewWorker accepted loop without consumer")
	}
	if _, err := NewWorker(logger, WithKafka(nil, &kafka.Consumer{})); err == nil {
		t.Fatal("NewWorker accepted consumer without loop")
	}
}

func TestNewConfiguredWorkerIdleWhenKafkaBrokersUnset(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	cfg, err := config.LoadFrom(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("LoadFrom() error = %v", err)
	}
	worker, err := NewConfiguredWorker(logger, cfg, nil)
	if err != nil {
		t.Fatalf("NewConfiguredWorker() error = %v", err)
	}
	if worker.loop != nil {
		t.Fatal("expected idle worker when ENGINE_KAFKA_BROKERS is unset")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = worker.Run(ctx)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("idle worker did not stop on cancel")
	}
}

func TestNewConfiguredWorkerKafkaCompositionWithoutLiveBroker(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	badCfg := config.Config{
		LogLevel:              slog.LevelInfo,
		ShutdownTimeout:       time.Second,
		IdempotencyMaxEntries: 16,
		IdempotencyTTL:        time.Minute,
		Kafka: config.KafkaConfig{
			Brokers:      []string{"localhost:9092"},
			RetryBackoff: 100 * time.Millisecond,
		},
	}
	if _, err := NewConfiguredWorker(logger, badCfg, nil); err == nil {
		t.Fatal("NewConfiguredWorker() accepted incomplete Kafka config")
	}

	goodCfg := badCfg
	goodCfg.Kafka.GroupID = "engine-workers"
	goodCfg.Kafka.RequestTopic = "execution.requested.v1"
	goodCfg.Kafka.ResultTopic = "execution.result.v1"
	goodCfg.Kafka.QuarantineTopic = "execution.dlq.v1"

	worker, err := NewConfiguredWorker(logger, goodCfg, nil)
	if err != nil {
		t.Fatalf("NewConfiguredWorker() error = %v", err)
	}
	defer func() {
		if err := worker.loop.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	}()
	if worker.loop == nil || worker.consumer == nil {
		t.Fatal("expected Kafka loop and consumer to be wired when brokers configured")
	}
}

type fakeRecordLoop struct {
	runFn      func(ctx context.Context, consumer *kafka.Consumer) error
	closeCalls atomic.Int32
}

func (f *fakeRecordLoop) Run(ctx context.Context, consumer *kafka.Consumer) error {
	if f.runFn != nil {
		return f.runFn(ctx, consumer)
	}
	<-ctx.Done()
	return nil
}

func (f *fakeRecordLoop) Close() error {
	f.closeCalls.Add(1)
	return nil
}

type workerStubRunner struct{}

func (workerStubRunner) Run(_ context.Context, job execution.Job) (execution.Result, error) {
	return execution.Result{
		ExecutionID:  job.ExecutionID,
		SubmissionID: job.SubmissionID,
		Runner:       "stub",
		Runtime:      job.Runtime,
		Outcome:      execution.OutcomeSucceeded,
		Status:       execution.StatusPassed,
		TestSummary:  execution.TestSummary{Total: 1, Passed: 1, Failed: 0},
	}, nil
}

type memorySink struct {
	mu      sync.Mutex
	records []kafka.Record
}

func (s *memorySink) Publish(_ context.Context, r kafka.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, r)
	return nil
}

func (s *memorySink) PublishInvalid(_ context.Context, r kafka.Record, _ error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, r)
	return nil
}

func (s *memorySink) Commit(_ context.Context, r kafka.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, r)
	return nil
}

func TestWorkerRunKafkaModeProcessesCanonicalFixtureAndDrainsOnShutdown(t *testing.T) {
	reqBytes, err := os.ReadFile(filepath.Join("..", "..", "test", "fixtures", "contracts", "execution-requested-v1.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	codec := executionv1.NewCodec()
	guard, err := kafka.NewIdempotencyGuard(8, time.Minute)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error = %v", err)
	}
	results := &memorySink{}
	quarantine := &memorySink{}
	commits := &memorySink{}

	consumer, err := kafka.NewConsumer(
		codec,
		workerStubRunner{},
		codec,
		results,
		quarantine,
		commits,
		kafka.WithIdempotencyGuard(guard),
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	processed := make(chan struct{})
	loop := &fakeRecordLoop{
		runFn: func(ctx context.Context, c *kafka.Consumer) error {
			req := kafka.Record{Topic: "execution.requested.v1", Partition: 0, Offset: 1, Value: reqBytes}
			if err := c.Handle(ctx, req); err != nil {
				return err
			}
			// Duplicate delivery of the same submission_id must be deduplicated cleanly.
			if err := c.Handle(ctx, req); err != nil {
				return err
			}
			close(processed)
			<-ctx.Done()
			return nil
		},
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	worker, err := NewWorker(logger, WithKafka(loop, consumer), WithShutdownTimeout(500*time.Millisecond))
	if err != nil {
		t.Fatalf("NewWorker() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = worker.Run(ctx)
		close(done)
	}()

	select {
	case <-processed:
	case <-time.After(time.Second):
		t.Fatal("worker did not process canonical fixture")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after cancellation")
	}

	if loop.closeCalls.Load() != 1 {
		t.Errorf("loop.Close() calls = %d, want 1", loop.closeCalls.Load())
	}
	if len(results.records) != 1 {
		t.Errorf("published results = %d, want 1 (deduplicated)", len(results.records))
	}
	if len(commits.records) != 2 {
		t.Errorf("committed offsets = %d, want 2", len(commits.records))
	}
	if len(quarantine.records) != 0 {
		t.Errorf("quarantined records = %d, want 0", len(quarantine.records))
	}
	if err := executionv1.ValidateResultEvent(results.records[0].Value); err != nil {
		t.Errorf("published result failed V1 validation: %v", err)
	}
}

func TestWorkerRunKafkaModeEnforcesBoundedShutdownTimeout(t *testing.T) {
	unblock := make(chan struct{})
	defer close(unblock)

	loop := &fakeRecordLoop{
		runFn: func(context.Context, *kafka.Consumer) error {
			<-unblock
			return errors.New("stuck")
		},
	}
	codec := executionv1.NewCodec()
	sink := &memorySink{}
	consumer, err := kafka.NewConsumer(codec, workerStubRunner{}, codec, sink, sink, sink)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	worker, err := NewWorker(logger, WithKafka(loop, consumer), WithShutdownTimeout(30*time.Millisecond))
	if err != nil {
		t.Fatalf("NewWorker() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = worker.Run(ctx)
		close(done)
	}()

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not exit within bounded shutdown timeout")
	}
	if loop.closeCalls.Load() != 1 {
		t.Errorf("loop.Close() calls = %d, want 1", loop.closeCalls.Load())
	}
}

func TestWorkerObservabilityMetricsAndCleanShutdown(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	metrics := observability.NewMetrics()
	srv, err := observability.NewServer("127.0.0.1:0", metrics, logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}

	var closeCalled atomic.Bool
	worker, err := NewWorker(
		logger,
		WithObservability(srv),
		WithMetrics(metrics),
		WithCloseHook(func() error {
			closeCalled.Store(true)
			return nil
		}),
	)
	if err != nil {
		t.Fatalf("NewWorker() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = worker.Run(ctx)
		close(done)
	}()

	// Exercise observingRunner (with per-job slog) and observingPublisher (with DLQ metrics).
	var logBuf bytes.Buffer
	jobLogger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	obsRunner := &observingRunner{inner: workerStubRunner{}, metrics: metrics, logger: jobLogger}
	traceCtx := execution.WithTraceContext(ctx, execution.TraceContext{
		CorrelationID: "corr-obs-1",
		Traceparent:   "00-4bf92f3577b34da6a3ce929d0e0e4736-b7ad6b7169203331-01",
	})
	if _, err := obsRunner.Run(traceCtx, execution.Job{
		ExecutionID:  "exec-1",
		SubmissionID: "sub-1",
		Runtime:      "go",
	}); err != nil {
		t.Fatalf("obsRunner.Run() error = %v", err)
	}
	logged := logBuf.String()
	for _, field := range []string{`"submission_id":"sub-1"`, `"execution_id":"exec-1"`, `"runtime":"go"`, `"status":"PASSED"`, `"duration_ms":`, `"traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-b7ad6b7169203331-01"`} {
		if !strings.Contains(logged, field) {
			t.Errorf("per-job structured log missing %s:\n%s", field, logged)
		}
	}

	obsPub := &observingPublisher{
		inner:   failingPublisher{},
		metrics: metrics,
	}
	if err := obsPub.Publish(ctx, kafka.Record{}); err == nil {
		t.Fatal("expected publish error")
	}

	okPub := &observingPublisher{
		inner:   &memorySink{},
		metrics: metrics,
	}
	dlqCause, _ := execution.NewFailureError(execution.FailureInvalidContract, errors.New("bad schema"))
	if err := okPub.PublishInvalid(ctx, kafka.Record{}, dlqCause); err != nil {
		t.Fatalf("PublishInvalid() error = %v", err)
	}

	var buf bytes.Buffer
	metrics.WritePrometheus(&buf)
	prom := buf.String()
	for _, want := range []string{
		`engine_executions_total{outcome="PASSED"} 1`,
		`engine_publish_failures_total 1`,
		`engine_dlq_published_total{failure_class="invalid_contract"} 1`,
		`engine_active_jobs 0`,
	} {
		if !strings.Contains(prom, want) {
			t.Errorf("metrics missing %q:\n%s", want, prom)
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not exit cleanly on cancel")
	}
	if !closeCalled.Load() {
		t.Error("expected close hook to run on worker shutdown")
	}
}

type failingPublisher struct{}

func (failingPublisher) Publish(context.Context, kafka.Record) error {
	return errors.New("publish failed")
}

func (failingPublisher) PublishInvalid(context.Context, kafka.Record, error) error {
	return errors.New("quarantine failed")
}

var _ io.Writer = (*startupWriter)(nil)

func TestWorkerRunReturnsFatalErrorOnLoopFailure(t *testing.T) {
	fatalErr := errors.New("permanent kafka failure")
	loop := &fakeRecordLoop{
		runFn: func(context.Context, *kafka.Consumer) error {
			return fatalErr
		},
	}
	codec := executionv1.NewCodec()
	sink := &memorySink{}
	consumer, err := kafka.NewConsumer(codec, workerStubRunner{}, codec, sink, sink, sink)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	worker, err := NewWorker(logger, WithKafka(loop, consumer))
	if err != nil {
		t.Fatalf("NewWorker() error = %v", err)
	}
	if err := worker.Run(context.Background()); !errors.Is(err, fatalErr) {
		t.Fatalf("Worker.Run() error = %v, want %v", err, fatalErr)
	}
}

func TestWorkerRunFailsStartupWhenObservabilityServerCannotBind(t *testing.T) {
	// Occupy an ephemeral TCP port on loopback so obsServer.Start fails with EADDRINUSE.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen busy port: %v", err)
	}
	defer func() { _ = ln.Close() }()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	metrics := observability.NewMetrics()
	srv, err := observability.NewServer(ln.Addr().String(), metrics, logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	worker, err := NewWorker(logger, WithObservability(srv), WithMetrics(metrics))
	if err != nil {
		t.Fatalf("NewWorker() error = %v", err)
	}

	if err := worker.Run(context.Background()); err == nil {
		t.Fatal("Worker.Run() succeeded despite observability server bind failure, want startup error")
	}
}

type failingReadyRunner struct {
	readyErr error
}

func (r failingReadyRunner) Run(_ context.Context, job execution.Job) (execution.Result, error) {
	return workerStubRunner{}.Run(context.Background(), job)
}

func (r failingReadyRunner) Ready(context.Context) error {
	return r.readyErr
}

func TestReadyzVerifiesAllFourRuntimesAndObservingRunnerRecordsSystemError(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	metrics := observability.NewMetrics()
	obsSrv, err := observability.NewServer("127.0.0.1:0", metrics, logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	obsSrv.SetReady(true)

	// Failing multi-runtime Ready check must mark /readyz 503 with runtimes error.
	cfg := config.Config{SandboxAllowHostFallback: true}
	registerSandboxReadinessChecks(obsSrv, cfg, failingReadyRunner{readyErr: errors.New("sqlite3 binary missing")})
	rec := httptest.NewRecorder()
	obsSrv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"runtimes"`) || !strings.Contains(rec.Body.String(), "sqlite3 binary missing") {
		t.Fatalf("/readyz body missing runtimes failure details: %s", rec.Body.String())
	}

	// Permanent platform & transient_exhausted failures MUST record outcome="SYSTEM_ERROR" (P2-01).
	permErr, _ := execution.NewFailureError(execution.FailurePermanentPlatform, errors.New("sandbox exploded"))
	exhErr, _ := execution.NewFailureError(execution.FailureTransientExhausted, errors.New("retries exhausted"))
	if got := classifyMetricOutcome(execution.Result{}, permErr); got != "SYSTEM_ERROR" {
		t.Fatalf("classifyMetricOutcome(permanent_platform) = %q, want SYSTEM_ERROR", got)
	}
	if got := classifyMetricOutcome(execution.Result{}, exhErr); got != "SYSTEM_ERROR" {
		t.Fatalf("classifyMetricOutcome(transient_exhausted) = %q, want SYSTEM_ERROR", got)
	}
}

func TestReadyzGatesOnGoStdlibCacheWarmup(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	metrics := observability.NewMetrics()
	obsSrv, err := observability.NewServer("127.0.0.1:0", metrics, logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	obsSrv.SetReady(true)

	// Registry without a pre-warmed StdlibCacheDir must fail /readyz with "go stdlib cache warming"
	// until warmup finishes or a pre-populated stdlibCacheDir is configured.
	regWarming := registry.NewDefault(registry.DefaultConfig{AllowHostProcessFallback: true})
	defer func() { _ = regWarming.Close() }()
	registerSandboxReadinessChecks(obsSrv, config.Config{SandboxAllowHostFallback: true}, regWarming)

	rec := httptest.NewRecorder()
	obsSrv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before warmup status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "go stdlib cache warming") {
		t.Fatalf("/readyz body = %s, want 'go stdlib cache warming'", rec.Body.String())
	}

	// With a pre-populated stdlibCacheDir, StartWarmup transitions immediately to ready
	// and /readyz stdlib_cache check reports "ok".
	regPrewarmed := registry.NewDefault(registry.DefaultConfig{
		AllowHostProcessFallback: true,
		StdlibCacheDir:           t.TempDir(),
	})
	defer func() { _ = regPrewarmed.Close() }()
	regPrewarmed.StartWarmup(context.Background())

	obsSrv2, err := observability.NewServer("127.0.0.1:0", metrics, logger)
	if err != nil {
		t.Fatalf("NewServer() error = %v", err)
	}
	obsSrv2.SetReady(true)
	registerSandboxReadinessChecks(obsSrv2, config.Config{SandboxAllowHostFallback: true}, regPrewarmed)

	rec2 := httptest.NewRecorder()
	obsSrv2.Handler().ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	var body struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal /readyz: %v", err)
	}
	if body.Checks["stdlib_cache"] != "ok" {
		t.Fatalf("/readyz stdlib_cache = %q, want ok (full body=%s)", body.Checks["stdlib_cache"], rec2.Body.String())
	}
}

type captureResultPub struct {
	mu      sync.Mutex
	records []kafka.Record
}

func (p *captureResultPub) Publish(_ context.Context, r kafka.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.records = append(p.records, r)
	return nil
}

type captureQuarantinePub struct {
	mu      sync.Mutex
	records []kafka.Record
	causes  []error
}

func (p *captureQuarantinePub) PublishInvalid(_ context.Context, r kafka.Record, cause error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.records = append(p.records, r)
	p.causes = append(p.causes, cause)
	return nil
}

type captureCommitter struct {
	mu      sync.Mutex
	records []kafka.Record
}

func (c *captureCommitter) Commit(_ context.Context, r kafka.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records = append(c.records, r)
	return nil
}

func TestConsumerWithRealRunnersEmitsTerminalCompileErrorForForbiddenLearnerInputs(t *testing.T) {
	codec := executionv1.NewCodec()
	reg := registry.NewDefault(registry.DefaultConfig{
		TempDirRoot:              t.TempDir(),
		StdlibCacheDir:           t.TempDir(),
		AllowHostProcessFallback: true,
	})
	defer func() { _ = reg.Close() }()

	cases := []struct {
		name         string
		submissionID string
		executionID  string
		payload      map[string]any
		wantStderr   string
	}{
		{
			name:         "R2-SYS-P1-1: Go //go:linkname emits terminal COMPILE_ERROR to execution.result.v1",
			submissionID: "11111111-1111-4111-8111-111111111111",
			executionID:  "22222222-2222-4222-8222-222222222222",
			payload: map[string]any{
				"event_id":       "33333333-3333-4333-8333-333333333333",
				"event_type":     "execution.requested.v1",
				"schema_version": 1,
				"occurred_at":    "2026-12-31T08:00:00.000Z",
				"correlation_id": "corr-go-linkname",
				"producer":       "stack-atlas-api",
				"data": map[string]any{
					"submission_id":    "11111111-1111-4111-8111-111111111111",
					"execution_id":     "22222222-2222-4222-8222-222222222222",
					"exercise_id":      "go-basics-sum",
					"exercise_version": "1.0.0",
					"runtime":          "go",
					"source_files": []map[string]string{
						{"path": "solution.go", "content": "package ex\nimport _ \"unsafe\"\n//go:linkname nanotime runtime.nanotime\nfunc nanotime() int64\n"},
					},
					"grader_spec": map[string]any{
						"mode":          "go_test",
						"entry_package": ".",
						"test_files": []map[string]string{
							{"path": "solution_test.go", "content": "package ex\nimport \"testing\"\nfunc TestX(t *testing.T) {}\n"},
						},
					},
					"limits": map[string]any{
						"timeout_ms": 5000, "memory_mb": 256, "cpu_millicores": 500, "pids_limit": 32, "max_output_bytes": 4096,
					},
				},
			},
			wantStderr: "forbidden Go compiler directive",
		},
		{
			name:         "R2-SYS-P1-1: Go go.mod replace emits terminal COMPILE_ERROR to execution.result.v1",
			submissionID: "11111111-1111-4111-8111-111111111112",
			executionID:  "22222222-2222-4222-8222-222222222223",
			payload: map[string]any{
				"event_id":       "33333333-3333-4333-8333-333333333334",
				"event_type":     "execution.requested.v1",
				"schema_version": 1,
				"occurred_at":    "2026-12-31T08:00:00.000Z",
				"correlation_id": "corr-go-mod-replace",
				"producer":       "stack-atlas-api",
				"data": map[string]any{
					"submission_id":    "11111111-1111-4111-8111-111111111112",
					"execution_id":     "22222222-2222-4222-8222-222222222223",
					"exercise_id":      "go-basics-sum",
					"exercise_version": "1.0.0",
					"runtime":          "go",
					"source_files": []map[string]string{
						{"path": "go.mod", "content": "module ex\ngo 1.22\nreplace evil => /etc\n"},
						{"path": "solution.go", "content": "package ex\n"},
					},
					"grader_spec": map[string]any{
						"mode":          "go_test",
						"entry_package": ".",
						"test_files": []map[string]string{
							{"path": "solution_test.go", "content": "package ex\nimport \"testing\"\nfunc TestX(t *testing.T) {}\n"},
						},
					},
					"limits": map[string]any{
						"timeout_ms": 5000, "memory_mb": 256, "cpu_millicores": 500, "pids_limit": 32, "max_output_bytes": 4096,
					},
				},
			},
			wantStderr: "forbidden go.mod replace directive",
		},
		{
			name:         "R2-SYS-P1-1: JS package.json emits terminal COMPILE_ERROR to execution.result.v1",
			submissionID: "44444444-4444-4444-8444-444444444444",
			executionID:  "55555555-5555-4555-8555-555555555555",
			payload: map[string]any{
				"event_id":       "66666666-6666-4666-8666-666666666666",
				"event_type":     "execution.requested.v1",
				"schema_version": 1,
				"occurred_at":    "2026-12-31T08:00:00.000Z",
				"correlation_id": "corr-js-pkgjson",
				"producer":       "stack-atlas-api",
				"data": map[string]any{
					"submission_id":    "44444444-4444-4444-8444-444444444444",
					"execution_id":     "55555555-5555-4555-8555-555555555555",
					"exercise_id":      "js-async-pool",
					"exercise_version": "1.0.0",
					"runtime":          "javascript",
					"source_files": []map[string]string{
						{"path": "package.json", "content": `{"type":"commonjs"}`},
						{"path": "solution.mjs", "content": "export const x = 1;\n"},
					},
					"grader_spec": map[string]any{
						"mode":          "node_test",
						"entry_package": ".",
						"test_files": []map[string]string{
							{"path": "solution.test.mjs", "content": "import test from 'node:test';\ntest('x', () => {});\n"},
						},
					},
					"limits": map[string]any{
						"timeout_ms": 5000, "memory_mb": 256, "cpu_millicores": 500, "pids_limit": 32, "max_output_bytes": 4096,
					},
				},
			},
			wantStderr: "package.json",
		},
		{
			name:         "R2-SYS-P1-1: Python scratchpad missing entry file emits terminal COMPILE_ERROR",
			submissionID: "77777777-7777-4777-8777-777777777777",
			executionID:  "88888888-8888-4888-8888-888888888888",
			payload: map[string]any{
				"event_id":       "99999999-9999-4999-8999-999999999999",
				"event_type":     "execution.requested.v1",
				"schema_version": 1,
				"occurred_at":    "2026-12-31T08:00:00.000Z",
				"correlation_id": "corr-py-scratchpad-missing",
				"producer":       "stack-atlas-api",
				"data": map[string]any{
					"submission_id":    "77777777-7777-4777-8777-777777777777",
					"execution_id":     "88888888-8888-4888-8888-888888888888",
					"exercise_id":      "py-scratchpad",
					"exercise_version": "1.0.0",
					"runtime":          "python",
					"execution_mode":   "scratchpad",
					"source_files": []map[string]string{
						{"path": "notes.txt", "content": "not python"},
					},
					"grader_spec": map[string]any{
						"mode":          "python_unittest",
						"entry_package": ".",
						"test_files":    []map[string]string{},
					},
					"limits": map[string]any{
						"timeout_ms": 5000, "memory_mb": 256, "cpu_millicores": 500, "pids_limit": 32, "max_output_bytes": 4096,
					},
				},
			},
			wantStderr: "missing learner Python source file",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resPub := &captureResultPub{}
			dlqPub := &captureQuarantinePub{}
			committer := &captureCommitter{}
			consumer, err := kafka.NewConsumer(codec, reg, codec, resPub, dlqPub, committer)
			if err != nil {
				t.Fatalf("NewConsumer() error = %v", err)
			}

			raw, err := json.Marshal(tc.payload)
			if err != nil {
				t.Fatalf("json.Marshal() error = %v", err)
			}
			req := kafka.Record{
				Topic:     executionv1.EventTypeRequested,
				Partition: 0,
				Offset:    1,
				Key:       []byte(tc.submissionID),
				Value:     raw,
			}

			if err := consumer.Handle(context.Background(), req); err != nil {
				t.Fatalf("consumer.Handle() error = %v", err)
			}
			if len(resPub.records) != 1 {
				t.Fatalf("published result count = %d, want 1 (must emit terminal COMPILE_ERROR to execution.result.v1)", len(resPub.records))
			}
			if len(dlqPub.records) != 1 {
				t.Fatalf("published DLQ count = %d, want 1", len(dlqPub.records))
			}
			if len(committer.records) != 1 {
				t.Fatalf("committed count = %d, want 1", len(committer.records))
			}

			var env struct {
				EventType string `json:"event_type"`
				Data      struct {
					SubmissionID string `json:"submission_id"`
					ExecutionID  string `json:"execution_id"`
					Status       string `json:"status"`
					ExitCode     int    `json:"exit_code"`
					Stderr       string `json:"stderr"`
				} `json:"data"`
			}
			if err := json.Unmarshal(resPub.records[0].Value, &env); err != nil {
				t.Fatalf("unmarshal published result: %v", err)
			}
			if env.EventType != executionv1.EventTypeResult {
				t.Fatalf("event_type = %q, want %q", env.EventType, executionv1.EventTypeResult)
			}
			if env.Data.SubmissionID != tc.submissionID || env.Data.ExecutionID != tc.executionID {
				t.Fatalf("result IDs = (%q, %q), want (%q, %q)", env.Data.SubmissionID, env.Data.ExecutionID, tc.submissionID, tc.executionID)
			}
			if env.Data.Status != string(execution.StatusCompileError) || env.Data.ExitCode != 1 {
				t.Fatalf("result = (status=%q, exit_code=%d), want (COMPILE_ERROR, 1); stderr=%q", env.Data.Status, env.Data.ExitCode, env.Data.Stderr)
			}
			if !strings.Contains(env.Data.Stderr, tc.wantStderr) {
				t.Fatalf("result stderr = %q, want substring %q", env.Data.Stderr, tc.wantStderr)
			}
		})
	}
}
