package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"stack-atlas-engine/internal/contracts/executionv1"
	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/config"
	"stack-atlas-engine/internal/platform/kafka"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/isolation"
	"stack-atlas-engine/internal/runner/registry"
)

const (
	defaultShutdownTimeout = config.DefaultShutdownTimeout
	defaultCleanupGrace    = 5 * time.Second
	defaultPublishRetries  = 4
)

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
// shutdown before canceling active jobs and allowing cleanup grace to exit.
func WithShutdownTimeout(timeout time.Duration) Option {
	return func(w *Worker) {
		if timeout > 0 {
			w.shutdownTimeout = timeout
		}
	}
}

// WithCleanupGrace overrides the post-cancel cleanup grace window separated
// from job draining.
func WithCleanupGrace(grace time.Duration) Option {
	return func(w *Worker) {
		if grace > 0 {
			w.cleanupGrace = grace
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

type warmupStarter interface {
	StartWarmup(ctx context.Context)
}

// WithWarmupStarter registers an asynchronous warmup trigger invoked when Worker.Run starts.
func WithWarmupStarter(fn func(context.Context)) Option {
	return func(w *Worker) {
		if fn != nil {
			w.warmupStarter = fn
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
	warmupStarter   func(context.Context)
	shutdownTimeout time.Duration
	cleanupGrace    time.Duration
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
	if w.cleanupGrace <= 0 {
		_, w.cleanupGrace = splitShutdownWindow(w.shutdownTimeout)
	}
	return w, nil
}

// splitShutdownWindow separates the active job-cancel drain timeout from the
// post-cancel sandbox/transport cleanup grace period.
func splitShutdownWindow(total time.Duration) (jobDrain time.Duration, cleanupGrace time.Duration) {
	if total <= 0 {
		total = defaultShutdownTimeout
	}
	if total >= 10*time.Second {
		cleanupGrace = defaultCleanupGrace
		jobDrain = total - cleanupGrace
		return jobDrain, cleanupGrace
	}
	if total >= 400*time.Millisecond {
		cleanupGrace = total / 4
		jobDrain = total - cleanupGrace
		return jobDrain, cleanupGrace
	}
	return total, 100 * time.Millisecond
}

// NewConfiguredWorker composes a Worker from runtime configuration. When
// cfg.Kafka.Enabled() is false, the worker runs in idle signal-waiting mode
// (while still serving observability endpoints when configured). When
// cfg.Kafka.Enabled() is true, it wires V1.1 contract codecs, bounded
// submission_id idempotency, multi-runtime sandbox execution, Kafka TLS/SASL,
// concurrent worker pool with ordered offset watermarks, and /readyz probes.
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

	jobDrainTimeout, cleanupGrace := splitShutdownWindow(cfg.ShutdownTimeout)
	var workerOpts []Option
	workerOpts = append(
		workerOpts,
		WithShutdownTimeout(cfg.ShutdownTimeout),
		WithCleanupGrace(cleanupGrace),
		WithMetrics(metrics),
	)

	var obsSrv *observability.Server
	if cfg.MetricsAddr != "" && probe.obsServer == nil {
		srv, err := observability.NewServer(cfg.MetricsAddr, metrics, logger)
		if err != nil {
			return nil, err
		}
		obsSrv = srv
		workerOpts = append(workerOpts, WithObservability(srv))
	} else {
		obsSrv = probe.obsServer
	}

	var closeHooks []func() error
	if runner == nil && cfg.Kafka.Enabled() {
		reg := registry.NewDefault(registry.DefaultConfig{
			AllowHostProcessFallback: cfg.SandboxAllowHostFallback,
			StdlibCacheDir:           cfg.SandboxStdlibCacheDir,
			CgroupRoot:               cfg.SandboxCgroupRoot,
			Metrics:                  metrics,
			Logger:                   logger,
		})
		runner = reg
		closeHooks = append(closeHooks, reg.Close)
	}

	// Register live sandbox and stdlib cache readiness checks on /readyz.
	registerSandboxReadinessChecks(obsSrv, cfg, runner)
	if starter, ok := runner.(warmupStarter); ok {
		workerOpts = append(workerOpts, WithWarmupStarter(starter.StartWarmup))
	}

	if !cfg.Kafka.Enabled() {
		workerOpts = append(workerOpts, opts...)
		return NewWorker(logger, workerOpts...)
	}
	if err := cfg.Kafka.Validate(); err != nil {
		runCloseHooks(logger, closeHooks)
		return nil, err
	}

	tlsCfg, err := kafka.BuildTLSConfig(cfg.Kafka.TLS)
	if err != nil {
		runCloseHooks(logger, closeHooks)
		return nil, err
	}
	saslMech, err := kafka.BuildSASLMechanism(cfg.Kafka.SASL)
	if err != nil {
		runCloseHooks(logger, closeHooks)
		return nil, err
	}

	obsRunner := &observingRunner{inner: runner, metrics: metrics, logger: logger}
	codec := executionv1.NewCodec()
	guard, err := kafka.NewIdempotencyGuard(cfg.IdempotencyMaxEntries, cfg.IdempotencyTTL)
	if err != nil {
		runCloseHooks(logger, closeHooks)
		return nil, err
	}
	maxConcurrent := cfg.MaxConcurrentJobs
	if maxConcurrent <= 0 {
		maxConcurrent = config.DefaultMaxConcurrentJobs
	}
	transport, err := kafka.NewTransport(
		cfg.Kafka,
		codec,
		tlsCfg,
		saslMech,
		kafka.WithShutdownTimeout(jobDrainTimeout),
		kafka.WithMaxConcurrentJobs(maxConcurrent),
	)
	if err != nil {
		runCloseHooks(logger, closeHooks)
		return nil, err
	}

	if obsSrv != nil {
		obsSrv.SetReadinessCheck("kafka", transport.Ready)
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
		kafka.WithPublishRetry(defaultPublishRetries, cfg.Kafka.RetryBackoff),
		kafka.WithTraceExtractor(codec.ExtractTraceContext),
		kafka.WithQueueWaitObserver(metrics.ObserveQueueWait),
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

func registerSandboxReadinessChecks(obsSrv *observability.Server, cfg config.Config, runner execution.Runner) {
	if obsSrv == nil {
		return
	}
	if reg, ok := runner.(*registry.Runner); ok {
		obsSrv.SetReadinessCheck("sandbox", reg.ReadySandbox)
		obsSrv.SetReadinessCheck("stdlib_cache", reg.ReadyStdlibCache)
		obsSrv.SetReadinessCheck("runtimes", reg.Ready)
		return
	}
	if checker, ok := runner.(registry.ReadyChecker); ok {
		obsSrv.SetReadinessCheck("runtimes", checker.Ready)
	} else {
		obsSrv.SetReadinessCheck("runtimes", func(_ context.Context) error {
			var errs []error
			for _, bin := range []string{"go", "python3", "node", "sqlite3"} {
				if _, err := exec.LookPath(bin); err != nil {
					errs = append(errs, fmt.Errorf("%s binary unavailable: %w", bin, err))
				}
			}
			return errors.Join(errs...)
		})
	}
	obsSrv.SetReadinessCheck("sandbox", func(_ context.Context) error {
		ok, err := isolation.ProbeNamespaceSupport()
		if !ok && !cfg.SandboxAllowHostFallback {
			return fmt.Errorf("sandbox namespace isolation unavailable: %w", err)
		}
		return isolation.CheckCgroupRoot(cfg.SandboxCgroupRoot)
	})
	if cfg.SandboxStdlibCacheDir != "" {
		obsSrv.SetReadinessCheck("stdlib_cache", func(_ context.Context) error {
			info, err := os.Stat(cfg.SandboxStdlibCacheDir)
			if err != nil || !info.IsDir() {
				return fmt.Errorf("stdlib cache directory %q unavailable: %w", cfg.SandboxStdlibCacheDir, err)
			}
			return nil
		})
	}
}

// Run blocks until the worker context is canceled (or the Kafka loop stops on
// a non-retryable error) and performs a bounded graceful shutdown. Returns a
// non-nil error if the worker loop failed fatally.
func (w *Worker) Run(ctx context.Context) error {
	defer runCloseHooks(w.logger, w.closeHooks)

	if w.warmupStarter != nil {
		w.warmupStarter(ctx)
	}

	obsCtx, cancelObs := context.WithCancel(context.Background())
	defer cancelObs()

	var obsErrCh <-chan error
	if w.obsServer != nil {
		addr, errCh, err := w.obsServer.Start(obsCtx)
		if err != nil {
			w.logger.Error("observability server start failed", "error", err)
			return fmt.Errorf("start observability server: %w", err)
		}
		obsErrCh = errCh
		w.obsServer.SetReady(true)
		w.logger.Info("observability server started", "addr", addr)
	}

	if w.loop == nil {
		w.logger.Info("worker started")
		<-ctx.Done()
		w.stopObservability(cancelObs, obsErrCh)
		w.logger.Info("worker stopped", "cause", ctx.Err())
		return nil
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
		jobDrain, cleanupGrace := splitShutdownWindow(w.shutdownTimeout)
		if w.cleanupGrace > 0 {
			cleanupGrace = w.cleanupGrace
		}
		timer := time.NewTimer(jobDrain)
		defer timer.Stop()
		select {
		case runErr = <-errCh:
			closeLoop()
		case <-timer.C:
			w.logger.Warn(
				"worker shutdown drain timeout exceeded; entering cleanup grace period",
				"drain_timeout", jobDrain.String(),
				"cleanup_grace", cleanupGrace.String(),
			)
			closeLoop()
			grace := time.NewTimer(cleanupGrace)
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
		// If shutdown was NOT initiated by ctx cancellation, return fatal error so
		// cmd/worker exits with non-zero status.
		if ctx.Err() == nil {
			return runErr
		}
		return nil
	}
	w.logger.Info("worker stopped", "cause", cause)
	return nil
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
	logger  *slog.Logger
}

func (r *observingRunner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	r.metrics.IncActiveJobs()
	defer r.metrics.DecActiveJobs()

	start := time.Now()
	result, err := r.inner.Run(ctx, job)
	duration := time.Since(start)

	status := classifyMetricOutcome(result, err)
	r.metrics.RecordExecution(status, duration)

	if r.logger != nil {
		tc, _ := execution.TraceContextFrom(ctx)
		attrs := []any{
			"submission_id", job.SubmissionID,
			"execution_id", job.ExecutionID,
			"runtime", job.Runtime,
			"status", status,
			"duration_ms", duration.Milliseconds(),
		}
		if tc.Traceparent != "" {
			attrs = append(attrs, "traceparent", tc.Traceparent)
		}
		if tc.CorrelationID != "" {
			attrs = append(attrs, "correlation_id", tc.CorrelationID)
		}
		if err != nil {
			attrs = append(attrs, "error", err.Error())
			r.logger.Warn("execution job failed", attrs...)
		} else {
			r.logger.Info("execution job completed", attrs...)
		}
	}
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
		switch class {
		case execution.FailurePermanentPlatform, execution.FailureTransientExhausted:
			return string(execution.StatusSystemError)
		default:
			return strings.ToUpper(string(class))
		}
	}
	return string(execution.StatusSystemError)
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
	failureClass := string(execution.FailureInvalidContract)
	if class, ok := execution.FailureClassOf(cause); ok {
		failureClass = string(class)
	}
	p.metrics.IncDLQPublished(failureClass)
	return nil
}
