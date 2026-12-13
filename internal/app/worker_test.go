package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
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
		worker.Run(ctx)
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
		worker.Run(ctx)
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
		worker.Run(ctx)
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
		worker.Run(ctx)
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
		worker.Run(ctx)
		close(done)
	}()

	// Exercise observingRunner and observingPublisher directly.
	obsRunner := &observingRunner{inner: workerStubRunner{}, metrics: metrics}
	if _, err := obsRunner.Run(ctx, execution.Job{
		ExecutionID:  "exec-1",
		SubmissionID: "sub-1",
		Runtime:      "go",
	}); err != nil {
		t.Fatalf("obsRunner.Run() error = %v", err)
	}

	obsPub := &observingPublisher{
		inner:   failingPublisher{},
		metrics: metrics,
	}
	if err := obsPub.Publish(ctx, kafka.Record{}); err == nil {
		t.Fatal("expected publish error")
	}

	var buf bytes.Buffer
	metrics.WritePrometheus(&buf)
	prom := buf.String()
	for _, want := range []string{
		`engine_executions_total{outcome="PASSED"} 1`,
		`engine_publish_failures_total 1`,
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
