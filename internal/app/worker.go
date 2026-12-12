package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"stack-atlas-engine/internal/contracts/executionv1"
	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/config"
	"stack-atlas-engine/internal/platform/kafka"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/gosandbox"
)

const defaultShutdownTimeout = 10 * time.Second

// RecordLoop executes the Kafka request intake loop and closes broker resources
// on shutdown.
type RecordLoop interface {
	Run(ctx context.Context, consumer *kafka.Consumer) error
	Close() error
}

// Option configures optional dependencies on Worker.
type Option func(*Worker)

// WithKafka attaches a Kafka record loop and consumer to Worker.
func WithKafka(loop RecordLoop, consumer *kafka.Consumer) Option {
	return func(w *Worker) {
		w.loop = loop
		w.consumer = consumer
	}
}

// WithShutdownTimeout bounds how long Worker waits for active job draining on
// shutdown before forcing transport closure and exiting.
func WithShutdownTimeout(timeout time.Duration) Option {
	return func(w *Worker) {
		if timeout > 0 {
			w.shutdownTimeout = timeout
		}
	}
}

// WithObservability attaches an HTTP observability server to Worker.
func WithObservability(server *observability.Server) Option {
	return func(w *Worker) {
		w.obsServer = server
	}
}

// WithMetrics attaches an observability Metrics collector to Worker.
func WithMetrics(metrics *observability.Metrics) Option {
	return func(w *Worker) {
		w.metrics = metrics
	}
}

// WithCloseHook registers a cleanup function invoked during Worker shutdown.
func WithCloseHook(fn func() error) Option {
	return func(w *Worker) {
		if fn != nil {
			w.closeHooks = append(w.closeHooks, fn)
		}
	}
}

// Worker owns the worker process lifecycle. When Kafka is unconfigured, it waits
// cleanly for shutdown cancellation without requiring live broker access.
type Worker struct {
	logger          *slog.Logger
	loop            RecordLoop
	consumer        *kafka.Consumer
	obsServer       *observability.Server
	metrics         *observability.Metrics
	closeHooks      []func() error
	shutdownTimeout time.Duration
}

// NewWorker composes a worker with optional Kafka intake and observability wiring.
func NewWorker(logger *slog.Logger, opts ...Option) (*Worker, error) {
	if logger == nil {
		return nil, fmt.Errorf("worker logger must not be nil")
	}
	w := &Worker{
		logger:          logger,
		shutdownTimeout: defaultShutdownTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	if (w.loop == nil) != (w.consumer == nil) {
		return nil, fmt.Errorf("worker Kafka loop and consumer must both be configured")
	}
	return w, nil
}

// NewConfiguredWorker composes a Worker from runtime configuration. When
// cfg.Kafka.Enabled() is false, the worker runs in idle signal-waiting mode
// (while still serving observability endpoints when configured). When
// cfg.Kafka.Enabled() is true, it wires V1 contract codecs, bounded
// submission_id idempotency, hardened Go sandbox execution, and Kafka
// transport/consumer.
func NewConfiguredWorker(logger *slog.Logger, cfg config.Config, runner execution.Runner, opts ...Option) (*Worker, error) {
	if logger == nil {
		return nil, fmt.Errorf("worker logger must not be nil")
	}

	probe := &Worker{}
	for _, opt := range opts {
		if opt != nil {
			opt(probe)
		}
	}
	metrics := probe.metrics
	if metrics == nil {
		metrics = observability.NewMetrics()
	}

	var workerOpts []Option
	workerOpts = append(workerOpts, WithShutdownTimeout(cfg.ShutdownTimeout), WithMetrics(metrics))

	if cfg.MetricsAddr != "" && probe.obsServer == nil {
		srv, err := observability.NewServer(cfg.MetricsAddr, metrics, logger)
		if err != nil {
			return nil, err
		}
		workerOpts = append(workerOpts, WithObservability(srv))
	}

	if !cfg.Kafka.Enabled() {
		workerOpts = append(workerOpts, opts...)
		return NewWorker(logger, workerOpts...)
	}
	if err := cfg.Kafka.Validate(); err != nil {
		return nil, err
	}

	var closeHooks []func() error
	if runner == nil {
		sandbox := gosandbox.New(
			gosandbox.WithAllowHostProcessFallback(cfg.SandboxAllowHostFallback),
			gosandbox.WithStdlibCacheDir(cfg.SandboxStdlibCacheDir),
			gosandbox.WithMetrics(metrics),
			gosandbox.WithLogger(logger),
		)
		runner = sandbox
		closeHooks = append(closeHooks, sandbox.Close)
	}

	obsRunner := &observingRunner{inner: runner, metrics: metrics}
	codec := executionv1.NewCodec()
	guard, err := kafka.NewIdempotencyGuard(cfg.IdempotencyMaxEntries, cfg.IdempotencyTTL)
	if err != nil {
		runCloseHooks(logger, closeHooks)
		return nil, err
	}
	transport, err := kafka.NewTransport(
		cfg.Kafka,
		codec,
		nil,
		nil,
		kafka.WithShutdownTimeout(cfg.ShutdownTimeout),
	)
	if err != nil {
		runCloseHooks(logger, closeHooks)
		return nil, err
	}
	obsPub := &observingPublisher{inner: transport, metrics: metrics}
	consumer, err := kafka.NewConsumer(
		codec,
		obsRunner,
		codec,
		obsPub,
		obsPub,
		transport,
		kafka.WithIdempotencyGuard(guard),
	)
	if err != nil {
		_ = transport.Close()
		runCloseHooks(logger, closeHooks)
		return nil, err
	}

	workerOpts = append(workerOpts, WithKafka(transport, consumer))
	for _, fn := range closeHooks {
		workerOpts = append(workerOpts, WithCloseHook(fn))
	}
	workerOpts = append(workerOpts, opts...)
	return NewWorker(logger, workerOpts...)
}

// Run blocks until the worker context is canceled (or the Kafka loop stops on
// a non-retryable error) and performs a bounded graceful shutdown.
func (w *Worker) Run(ctx context.Context) {
	defer runCloseHooks(w.logger, w.closeHooks)

	obsCtx, cancelObs := context.WithCancel(context.Background())
	defer cancelObs()

	var obsErrCh <-chan error
	if w.obsServer != nil {
		addr, errCh, err := w.obsServer.Start(obsCtx)
		if err != nil {
			w.logger.Error("observability server start failed", "error", err)
		} else {
			obsErrCh = errCh
			w.obsServer.SetReady(true)
			w.logger.Info("observability server started", "addr", addr)
		}
	}

	if w.loop == nil {
		w.logger.Info("worker started")
		<-ctx.Done()
		w.stopObservability(cancelObs, obsErrCh)
		w.logger.Info("worker stopped", "cause", ctx.Err())
		return
	}

	w.logger.Info("worker started", "mode", "kafka")

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.loop.Run(ctx, w.consumer)
	}()

	var closeOnce sync.Once
	closeLoop := func() {
		closeOnce.Do(func() {
			if err := w.loop.Close(); err != nil {
				w.logger.Error("worker transport close failed", "error", err)
			}
		})
	}

	var runErr error
	select {
	case runErr = <-errCh:
		if w.obsServer != nil {
			w.obsServer.SetReady(false)
		}
		closeLoop()
	case <-ctx.Done():
		if w.obsServer != nil {
			w.obsServer.SetReady(false)
		}
		timer := time.NewTimer(w.shutdownTimeout)
		defer timer.Stop()
		select {
		case runErr = <-errCh:
			closeLoop()
		case <-timer.C:
			w.logger.Warn("worker shutdown drain timeout exceeded", "timeout", w.shutdownTimeout.String())
			closeLoop()
			// Allow a brief grace window for the loop goroutine to observe Close() without waiting indefinitely.
			grace := time.NewTimer(100 * time.Millisecond)
			select {
			case runErr = <-errCh:
			case <-grace.C:
				runErr = context.DeadlineExceeded
			}
			grace.Stop()
		}
	}

	w.stopObservability(cancelObs, obsErrCh)

	cause := ctx.Err()
	if cause == nil {
		cause = runErr
	}
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		w.logger.Error("worker stopped", "cause", cause, "error", runErr)
		return
	}
	w.logger.Info("worker stopped", "cause", cause)
}

func (w *Worker) stopObservability(cancelObs context.CancelFunc, obsErrCh <-chan error) {
	if w.obsServer != nil {
		w.obsServer.SetReady(false)
	}
	cancelObs()
	if obsErrCh == nil {
		return
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case err := <-obsErrCh:
		if err != nil {
			w.logger.Warn("observability server exited with error", "error", err)
		}
	case <-timer.C:
		w.logger.Warn("observability server shutdown timed out")
	}
}

func runCloseHooks(logger *slog.Logger, hooks []func() error) {
	for _, fn := range hooks {
		if fn == nil {
			continue
		}
		if err := fn(); err != nil && logger != nil {
			logger.Warn("worker cleanup hook failed", "error", err)
		}
	}
}

type observingRunner struct {
	inner   execution.Runner
	metrics *observability.Metrics
}

func (r *observingRunner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	r.metrics.IncActiveJobs()
	defer r.metrics.DecActiveJobs()

	start := time.Now()
	result, err := r.inner.Run(ctx, job)
	duration := time.Since(start)

	r.metrics.RecordExecution(classifyMetricOutcome(result, err), duration)
	return result, err
}

func classifyMetricOutcome(result execution.Result, err error) string {
	if result.Status != execution.StatusUnspecified {
		return string(result.Status)
	}
	if err == nil {
		if result.Outcome != "" {
			return strings.ToUpper(string(result.Outcome))
		}
		return "PASSED"
	}
	if class, ok := execution.FailureClassOf(err); ok {
		return strings.ToUpper(string(class))
	}
	return "PLATFORM_ERROR"
}

type observingPublisher struct {
	inner interface {
		kafka.ResultPublisher
		kafka.QuarantinePublisher
	}
	metrics *observability.Metrics
}

func (p *observingPublisher) Publish(ctx context.Context, record kafka.Record) error {
	if err := p.inner.Publish(ctx, record); err != nil {
		p.metrics.IncPublishFailures()
		return err
	}
	return nil
}

func (p *observingPublisher) PublishInvalid(ctx context.Context, request kafka.Record, cause error) error {
	if err := p.inner.PublishInvalid(ctx, request, cause); err != nil {
		p.metrics.IncPublishFailures()
		return err
	}
	return nil
}
