// Package kafka contains the request processing boundary for Kafka records.
// Wire encoding and concrete broker clients are injected so the adapter does
// not invent an event schema or broker configuration.
package kafka

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
)

const (
	defaultPublishMaxAttempts = 3
	defaultPublishBaseBackoff = 50 * time.Millisecond
	maxPublishRetryBackoff    = 2 * time.Second
	maxSystemErrorStderrBytes = 512
)

type Header struct {
	Key   string
	Value []byte
}

// Record carries Kafka metadata and raw bytes without prescribing an event
// envelope. The codec owns version and trace-header validation.
type Record struct {
	Topic     string
	Partition int
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   []Header
}

// ProcessingState carries per-delivery idempotency state across retries of a
// single fetched Kafka record so partial failures (e.g., DLQ published but
// StatusSystemError publish or offset commit fails transiently) NEVER re-run
// the sandbox or emit duplicate DLQ records.
type ProcessingState struct {
	mu              sync.Mutex
	decoded         bool
	job             execution.Job
	permanentCause  error
	quarantineOnly  bool
	resultRecord    *Record
	dlqPublished    bool
	resultPublished bool
}

func (s *ProcessingState) snapshot() (decoded bool, job execution.Job, permCause error, quarantineOnly bool, resultRec *Record, dlqPub, resPub bool) {
	if s == nil {
		return false, execution.Job{}, nil, false, nil, false, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decoded, s.job, s.permanentCause, s.quarantineOnly, s.resultRecord, s.dlqPublished, s.resultPublished
}

func (s *ProcessingState) setDecoded(job execution.Job) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.decoded = true
	s.job = job
	s.mu.Unlock()
}

func (s *ProcessingState) setResultRecord(rec Record) {
	if s == nil {
		return
	}
	copied := rec
	s.mu.Lock()
	s.resultRecord = &copied
	s.mu.Unlock()
}

func (s *ProcessingState) setPermanentFailure(cause error, quarantineOnly bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.permanentCause == nil {
		s.permanentCause = cause
		s.quarantineOnly = quarantineOnly
	}
	s.mu.Unlock()
}

func (s *ProcessingState) markDLQPublished() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.dlqPublished = true
	s.mu.Unlock()
}

func (s *ProcessingState) markResultPublished() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.resultPublished = true
	s.mu.Unlock()
}

type RequestDecoder interface {
	// DecodeRequest must validate the versioned request contract before returning
	// a domain job. The original record remains available to preserve trace data.
	DecodeRequest(ctx context.Context, record Record) (execution.Job, error)
}

type ResultEncoder interface {
	// EncodeResult must serialize the versioned result contract. It receives the
	// request record so trace headers can be propagated without decoding guesses.
	EncodeResult(ctx context.Context, request Record, result execution.Result) (Record, error)
}

type ResultPublisher interface {
	Publish(ctx context.Context, record Record) error
}

type QuarantinePublisher interface {
	// PublishInvalid must durably publish the original record and failure reason.
	PublishInvalid(ctx context.Context, request Record, cause error) error
}

type Committer interface {
	Commit(ctx context.Context, request Record) error
}

// TraceExtractor extracts trace/correlation/enqueue metadata from a raw Kafka
// record without tying Consumer to a specific event wire format.
type TraceExtractor func(record Record) execution.TraceContext

// ConsumerOption configures optional behavior on Consumer.
type ConsumerOption func(*Consumer)

// WithIdempotencyGuard attaches a bounded in-memory deduplication guard to Consumer.
func WithIdempotencyGuard(guard *IdempotencyGuard) ConsumerOption {
	return func(c *Consumer) {
		c.idempotency = guard
	}
}

// WithPublishRetry configures separate result-publish retry attempts and base
// exponential backoff (with jitter) so transient broker blips during result
// publication do not re-run the sandbox.
func WithPublishRetry(maxAttempts int, baseBackoff time.Duration) ConsumerOption {
	return func(c *Consumer) {
		if maxAttempts > 0 {
			c.publishMaxAttempts = maxAttempts
		}
		if baseBackoff > 0 {
			c.publishBaseBackoff = baseBackoff
		}
	}
}

// WithTraceExtractor attaches a request trace metadata extractor so trace
// context and queue wait duration flow through runner execution and logging.
func WithTraceExtractor(fn TraceExtractor) ConsumerOption {
	return func(c *Consumer) {
		c.traceExtractor = fn
	}
}

// WithQueueWaitObserver attaches a callback receiving observed queue-to-start wait durations.
func WithQueueWaitObserver(fn func(time.Duration)) ConsumerOption {
	return func(c *Consumer) {
		c.observeQueueWait = fn
	}
}

type Consumer struct {
	decoder            RequestDecoder
	runner             execution.Runner
	encoder            ResultEncoder
	results            ResultPublisher
	quarantine         QuarantinePublisher
	committer          Committer
	idempotency        *IdempotencyGuard
	publishMaxAttempts int
	publishBaseBackoff time.Duration
	traceExtractor     TraceExtractor
	observeQueueWait   func(time.Duration)
}

func NewConsumer(
	decoder RequestDecoder,
	runner execution.Runner,
	encoder ResultEncoder,
	results ResultPublisher,
	quarantine QuarantinePublisher,
	committer Committer,
	opts ...ConsumerOption,
) (*Consumer, error) {
	if decoder == nil || runner == nil || encoder == nil || results == nil || quarantine == nil || committer == nil {
		return nil, fmt.Errorf("Kafka consumer dependencies must not be nil")
	}
	c := &Consumer{
		decoder:            decoder,
		runner:             runner,
		encoder:            encoder,
		results:            results,
		quarantine:         quarantine,
		committer:          committer,
		publishMaxAttempts: defaultPublishMaxAttempts,
		publishBaseBackoff: defaultPublishBaseBackoff,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c, nil
}

// Handle processes one fetched request. It commits only after a result or
// quarantine record has been published successfully.
func (c *Consumer) Handle(ctx context.Context, request Record) error {
	return c.HandleWithState(ctx, request, nil)
}

// HandleWithState processes one fetched request while reusing per-delivery
// ProcessingState across retries so partial failures never re-run the sandbox
// or emit duplicate DLQ records.
func (c *Consumer) HandleWithState(ctx context.Context, request Record, state *ProcessingState) error {
	decoded, cachedJob, permCause, quarantineOnly, cachedResult, dlqPub, resPub := state.snapshot()

	// Resume an already-classified permanent failure without re-decoding or re-running the sandbox.
	if permCause != nil {
		if quarantineOnly || !decoded {
			return c.quarantineAndCommit(ctx, request, permCause, state)
		}
		return c.quarantineEmitTerminalResultAndCommit(ctx, request, cachedJob, permCause, c.completeGuardFn(cachedJob.SubmissionID), state)
	}

	// Resume after normal result publication succeeded but offset commit failed transiently.
	if resPub {
		if err := c.committer.Commit(ctx, request); err != nil {
			return transientIfUnclassified(err)
		}
		return nil
	}

	// Resume after DLQ-only quarantine succeeded but offset commit failed transiently.
	if dlqPub && !decoded {
		if err := c.committer.Commit(ctx, request); err != nil {
			return transientIfUnclassified(err)
		}
		return nil
	}

	var job execution.Job
	if decoded {
		job = cachedJob
	} else {
		var err error
		job, err = c.decoder.DecodeRequest(ctx, request)
		if err != nil {
			if ctx.Err() != nil {
				return failure(execution.FailureTransientPlatform, ctx.Err())
			}
			if class, ok := execution.FailureClassOf(err); ok {
				switch class {
				case execution.FailureTransientPlatform:
					return err
				case execution.FailurePermanentPlatform:
					state.setPermanentFailure(err, true)
					return c.quarantineAndCommit(ctx, request, err, state)
				}
			}
			invalidErr := failure(execution.FailureInvalidContract, err)
			state.setPermanentFailure(invalidErr, true)
			return c.quarantineAndCommit(ctx, request, invalidErr, state)
		}
		if err := job.Validate(); err != nil {
			invalidErr := failure(execution.FailureInvalidContract, err)
			state.setPermanentFailure(invalidErr, true)
			return c.quarantineAndCommit(ctx, request, invalidErr, state)
		}
		state.setDecoded(job)
	}

	// If a previous attempt already encoded the result and only result-publish
	// failed transiently, publish that exact encoded record without re-running!
	if cachedResult != nil {
		return c.publishEncodedAndCommit(ctx, request, job, *cachedResult, c.completeGuardFn(job.SubmissionID), state)
	}

	if c.traceExtractor != nil {
		tc := c.traceExtractor(request)
		if tc.EnqueuedAt.IsZero() && !request.Timestamp.IsZero() {
			tc.EnqueuedAt = request.Timestamp.UTC()
		}
		if c.observeQueueWait != nil && !tc.EnqueuedAt.IsZero() {
			if wait := time.Since(tc.EnqueuedAt); wait >= 0 {
				c.observeQueueWait(wait)
			}
		}
		ctx = execution.WithTraceContext(ctx, tc)
	} else if c.observeQueueWait != nil && !request.Timestamp.IsZero() {
		if wait := time.Since(request.Timestamp); wait >= 0 {
			c.observeQueueWait(wait)
		}
	}

	if c.idempotency != nil {
		switch c.idempotency.Acquire(job.SubmissionID) {
		case AcquireCompleted:
			if err := c.committer.Commit(ctx, request); err != nil {
				return transientIfUnclassified(err)
			}
			return nil
		case AcquireInFlight:
			return failure(execution.FailureTransientPlatform, fmt.Errorf("submission %s is already in flight", job.SubmissionID))
		case AcquireProceed:
			completed := false
			defer func() {
				if !completed {
					c.idempotency.Release(job.SubmissionID)
				}
			}()
			return c.executeAndPublish(ctx, request, job, func() {
				c.idempotency.Complete(job.SubmissionID)
				completed = true
			}, state)
		}
	}

	return c.executeAndPublish(ctx, request, job, nil, state)
}

// ExhaustTransient routes a record that exhausted its bounded transient retry
// budget to execution.dlq.v1 (failure_class="transient_exhausted"), emits a
// terminal StatusSystemError result whenever job IDs are known, and commits
// the offset watermark — all idempotently via state.
func (c *Consumer) ExhaustTransient(ctx context.Context, request Record, cause error, state *ProcessingState) error {
	exhaustedCause := cause
	if cause == nil {
		exhaustedCause = fmt.Errorf("transient platform retries exhausted")
	}
	if class, ok := execution.FailureClassOf(exhaustedCause); !ok || class != execution.FailureTransientExhausted {
		exhaustedCause = failure(execution.FailureTransientExhausted, exhaustedCause)
	}

	decoded, job, _, _, _, _, _ := state.snapshot()
	if !decoded {
		if decodedJob, err := c.decoder.DecodeRequest(ctx, request); err == nil && decodedJob.Validate() == nil {
			job = decodedJob
			decoded = true
			state.setDecoded(job)
		}
	}

	if decoded {
		state.setPermanentFailure(exhaustedCause, false)
		return c.quarantineEmitTerminalResultAndCommit(ctx, request, job, exhaustedCause, c.completeGuardFn(job.SubmissionID), state)
	}
	state.setPermanentFailure(exhaustedCause, true)
	return c.quarantineAndCommit(ctx, request, exhaustedCause, state)
}

func (c *Consumer) completeGuardFn(submissionID string) func() {
	if c.idempotency == nil || submissionID == "" {
		return nil
	}
	return func() {
		c.idempotency.Complete(submissionID)
	}
}

func (c *Consumer) executeAndPublish(
	ctx context.Context,
	request Record,
	job execution.Job,
	onPublished func(),
	state *ProcessingState,
) error {
	result, runErr := c.runner.Run(ctx, job)
	if runErr != nil {
		if ctx.Err() != nil {
			return failure(execution.FailureTransientPlatform, ctx.Err())
		}
		class, classified := execution.FailureClassOf(runErr)
		if !classified {
			class = execution.FailurePermanentPlatform
			runErr = failure(class, runErr)
		}
		switch class {
		case execution.FailureTransientPlatform:
			return runErr
		case execution.FailureLearner:
			result.Outcome = execution.OutcomeFailed
			if result.Status == execution.StatusPassed {
				result.Status = execution.StatusFailed
			}
		case execution.FailurePermanentPlatform, execution.FailureTransientExhausted:
			state.setPermanentFailure(runErr, false)
			return c.quarantineEmitTerminalResultAndCommit(ctx, request, job, runErr, onPublished, state)
		case execution.FailureInvalidContract:
			// For a valid decoded submission, emit a terminal COMPILE_ERROR result
			// alongside DLQ quarantine so no API-accepted submission ever hangs in QUEUED
			// (e.g. forbidden //go:linkname, go.mod replace, JS package.json, missing scratchpad entry).
			if strings.TrimSpace(job.SubmissionID) != "" && strings.TrimSpace(job.ExecutionID) != "" {
				state.setPermanentFailure(runErr, false)
				return c.quarantineEmitTerminalResultAndCommit(ctx, request, job, runErr, onPublished, state)
			}
			state.setPermanentFailure(runErr, true)
			return c.quarantineAndCommit(ctx, request, runErr, state)
		default:
			permErr := failure(execution.FailurePermanentPlatform, runErr)
			state.setPermanentFailure(permErr, false)
			return c.quarantineEmitTerminalResultAndCommit(ctx, request, job, permErr, onPublished, state)
		}
	}

	// Execution orchestration owns correlation and normalization, so runner
	// output cannot replace the request's identity or selected runtime.
	result.ExecutionID = job.ExecutionID
	result.SubmissionID = job.SubmissionID
	result.Runtime = job.Runtime
	if err := result.Validate(); err != nil {
		permErr := failure(execution.FailurePermanentPlatform, err)
		state.setPermanentFailure(permErr, false)
		return c.quarantineEmitTerminalResultAndCommit(ctx, request, job, permErr, onPublished, state)
	}

	encoded, err := c.encoder.EncodeResult(ctx, request, result)
	if err != nil {
		if ctx.Err() != nil {
			return failure(execution.FailureTransientPlatform, ctx.Err())
		}
		if class, ok := execution.FailureClassOf(err); ok && class == execution.FailureTransientPlatform {
			return err
		}
		permErr := failure(execution.FailurePermanentPlatform, err)
		state.setPermanentFailure(permErr, false)
		return c.quarantineEmitTerminalResultAndCommit(ctx, request, job, permErr, onPublished, state)
	}

	state.setResultRecord(encoded)
	return c.publishEncodedAndCommit(ctx, request, job, encoded, onPublished, state)
}

func (c *Consumer) publishEncodedAndCommit(
	ctx context.Context,
	request Record,
	_ execution.Job,
	encoded Record,
	onPublished func(),
	state *ProcessingState,
) error {
	_, _, _, _, _, _, resPub := state.snapshot()
	if !resPub {
		if err := c.publishResultWithRetry(ctx, encoded); err != nil {
			if ctx.Err() != nil {
				return failure(execution.FailureTransientPlatform, ctx.Err())
			}
			if class, ok := execution.FailureClassOf(err); ok {
				if class == execution.FailureTransientPlatform {
					return err
				}
				// Result topic itself failed permanently: quarantine original record and commit.
				permErr := failure(execution.FailurePermanentPlatform, err)
				state.setPermanentFailure(permErr, true)
				return c.quarantineAndCommit(ctx, request, permErr, state)
			}
			return transientIfUnclassified(err)
		}
		state.markResultPublished()
		if onPublished != nil {
			onPublished()
		}
	}
	if err := c.committer.Commit(ctx, request); err != nil {
		return transientIfUnclassified(err)
	}
	return nil
}

// publishResultWithRetry retries transient result publication errors with
// exponential backoff and jitter so a broker hiccup never re-executes the sandbox.
func (c *Consumer) publishResultWithRetry(ctx context.Context, record Record) error {
	attempts := c.publishMaxAttempts
	if attempts < 1 {
		attempts = 1
	}
	baseBackoff := c.publishBaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultPublishBaseBackoff
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return failure(execution.FailureTransientPlatform, err)
		}
		err := c.results.Publish(ctx, record)
		if err == nil {
			return nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return failure(execution.FailureTransientPlatform, ctx.Err())
		}
		// Never retry explicitly classified non-transient errors (e.g. permanent_platform).
		if class, ok := execution.FailureClassOf(err); ok && class != execution.FailureTransientPlatform {
			return err
		}
		if attempt == attempts-1 {
			break
		}
		backoff := jitteredBackoff(baseBackoff, attempt)
		if !waitForRetry(ctx, backoff) {
			return failure(execution.FailureTransientPlatform, ctx.Err())
		}
	}
	return lastErr
}

func jitteredBackoff(base time.Duration, attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if attempt > 6 {
		attempt = 6
	}
	delay := base << attempt
	if delay > maxPublishRetryBackoff {
		delay = maxPublishRetryBackoff
	}
	// Apply +/- 25% jitter to prevent retry thundering herds across concurrent workers.
	halfRange := int64(delay) / 4
	if halfRange <= 0 {
		return delay
	}
	jitter := rand.Int64N(halfRange*2+1) - halfRange
	out := time.Duration(int64(delay) + jitter)
	if out <= 0 {
		return time.Millisecond
	}
	return out
}

// quarantineEmitTerminalResultAndCommit idempotently publishes BOTH the quarantine
// DLQ record AND a terminal execution.result.v1 whenever a decoded valid job hits
// a permanent failure (StatusCompileError with exit_code=1 for runner-level
// invalid_contract rejections such as forbidden Go directives or JS package.json;
// StatusSystemError with exit_code=-1 for permanent_platform / transient_exhausted),
// ensuring learner submissions never stay stuck in QUEUED forever and partial
// retries never emit duplicate DLQ records.
func (c *Consumer) quarantineEmitTerminalResultAndCommit(
	ctx context.Context,
	request Record,
	job execution.Job,
	cause error,
	onPublished func(),
	state *ProcessingState,
) error {
	_, _, _, _, _, dlqPub, resPub := state.snapshot()

	if !dlqPub {
		if err := c.quarantine.PublishInvalid(ctx, request, cause); err != nil {
			return transientIfUnclassified(err)
		}
		state.markDLQPublished()
	}

	if !resPub {
		termStatus, termExitCode, termStderr := terminalOutcomeForPermanentFailure(cause)
		termResult := execution.Result{
			ExecutionID:  job.ExecutionID,
			SubmissionID: job.SubmissionID,
			Runner:       "engine",
			Runtime:      job.Runtime,
			Outcome:      execution.OutcomeFailed,
			Status:       termStatus,
			ExitCode:     termExitCode,
			Stderr:       termStderr,
			DurationMS:   0,
			TestSummary:  execution.TestSummary{},
		}

		encoded, encodeErr := c.encoder.EncodeResult(ctx, request, termResult)
		if encodeErr == nil {
			if pubErr := c.publishResultWithRetry(ctx, encoded); pubErr != nil {
				if ctx.Err() != nil {
					return failure(execution.FailureTransientPlatform, ctx.Err())
				}
				if class, ok := execution.FailureClassOf(pubErr); !ok || class == execution.FailureTransientPlatform {
					return transientIfUnclassified(pubErr)
				}
				// Permanent result-topic error: DLQ is already durable, mark terminal and commit.
				state.markResultPublished()
			} else {
				state.markResultPublished()
				if onPublished != nil {
					onPublished()
				}
			}
		} else {
			// Encoding terminal result itself failed permanently; DLQ is already durable.
			state.markResultPublished()
			if onPublished != nil {
				onPublished()
			}
		}
	}

	if err := c.committer.Commit(ctx, request); err != nil {
		return transientIfUnclassified(err)
	}
	return nil
}

func terminalOutcomeForPermanentFailure(cause error) (execution.Status, int, string) {
	if class, ok := execution.FailureClassOf(cause); ok && class == execution.FailureInvalidContract {
		return execution.StatusCompileError, 1, sanitizeErrorMessage(cause, "execution contract validation failed")
	}
	return execution.StatusSystemError, -1, sanitizeErrorMessage(cause, "execution platform error")
}

func sanitizeErrorMessage(cause error, fallback string) string {
	if cause == nil {
		return fallback
	}
	msg := strings.TrimSpace(cause.Error())
	if msg == "" {
		return fallback
	}
	if !utf8.ValidString(msg) {
		msg = strings.ToValidUTF8(msg, "\uFFFD")
	}
	if len(msg) > maxSystemErrorStderrBytes {
		n := maxSystemErrorStderrBytes
		for n > 0 && !utf8.RuneStart(msg[n]) {
			n--
		}
		msg = msg[:n]
	}
	return msg
}

func (c *Consumer) quarantineAndCommit(ctx context.Context, request Record, cause error, state *ProcessingState) error {
	_, _, _, _, _, dlqPub, _ := state.snapshot()
	if !dlqPub {
		if err := c.quarantine.PublishInvalid(ctx, request, cause); err != nil {
			return transientIfUnclassified(err)
		}
		state.markDLQPublished()
	}
	if err := c.committer.Commit(ctx, request); err != nil {
		return transientIfUnclassified(err)
	}
	return nil
}

func transientIfUnclassified(err error) error {
	if _, classified := execution.FailureClassOf(err); classified {
		return err
	}
	return failure(execution.FailureTransientPlatform, err)
}

func failure(class execution.FailureClass, cause error) error {
	classified, err := execution.NewFailureError(class, cause)
	if err != nil {
		return err
	}
	return classified
}
