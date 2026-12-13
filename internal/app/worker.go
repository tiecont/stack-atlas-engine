package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"stack-atlas-engine/internal/contracts/executionv1"
	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/config"
	"stack-atlas-engine/internal/platform/kafka"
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

// Worker owns the worker process lifecycle. When Kafka is unconfigured, it waits
// cleanly for shutdown cancellation without requiring live broker access.
type Worker struct {
	logger          *slog.Logger
	loop            RecordLoop
	consumer        *kafka.Consumer
	shutdownTimeout time.Duration
}

// NewWorker composes a worker with optional Kafka intake wiring.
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
// cfg.Kafka.Enabled() is false, the worker runs in idle signal-waiting mode.
// When cfg.Kafka.Enabled() is true, it wires V1 contract codecs, bounded
// submission_id idempotency, and Kafka transport/consumer.
func NewConfiguredWorker(logger *slog.Logger, cfg config.Config, runner execution.Runner) (*Worker, error) {
	if logger == nil {
		return nil, fmt.Errorf("worker logger must not be nil")
	}
	if !cfg.Kafka.Enabled() {
		return NewWorker(logger, WithShutdownTimeout(cfg.ShutdownTimeout))
	}
	if err := cfg.Kafka.Validate(); err != nil {
		return nil, err
	}
	if runner == nil {
		runner = unconfiguredRunner{}
	}

	codec := executionv1.NewCodec()
	guard, err := kafka.NewIdempotencyGuard(cfg.IdempotencyMaxEntries, cfg.IdempotencyTTL)
	if err != nil {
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
		return nil, err
	}
	consumer, err := kafka.NewConsumer(
		codec,
		runner,
		codec,
		transport,
		transport,
		transport,
		kafka.WithIdempotencyGuard(guard),
	)
	if err != nil {
		_ = transport.Close()
		return nil, err
	}

	return NewWorker(
		logger,
		WithKafka(transport, consumer),
		WithShutdownTimeout(cfg.ShutdownTimeout),
	)
}

// Run blocks until the worker context is canceled (or the Kafka loop stops on
// a non-retryable error) and performs a bounded graceful shutdown.
func (w *Worker) Run(ctx context.Context) {
	if w.loop == nil {
		w.logger.Info("worker started")
		<-ctx.Done()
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
		closeLoop()
	case <-ctx.Done():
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

type unconfiguredRunner struct{}

func (unconfiguredRunner) Run(_ context.Context, job execution.Job) (execution.Result, error) {
	err, wrapErr := execution.NewFailureError(
		execution.FailureTransientPlatform,
		fmt.Errorf("no execution runner registered for runtime %q", job.Runtime),
	)
	if wrapErr != nil {
		return execution.Result{}, wrapErr
	}
	return execution.Result{}, err
}
