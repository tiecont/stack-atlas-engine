package kafka

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"stack-atlas-engine/internal/execution"
)

type testServices struct {
	events          []string
	job             execution.Job
	decodeErr       error
	runResult       execution.Result
	runErr          error
	encodeErr       error
	resultErr       error
	quarantineErr   error
	commitErr       error
	encodedResult   execution.Result
	encodedRequest  Record
	quarantined     Record
	quarantineCause error
	committed       Record
}

type testDecoder struct{ services *testServices }

func (d testDecoder) DecodeRequest(context.Context, Record) (execution.Job, error) {
	d.services.events = append(d.services.events, "decode")
	return d.services.job, d.services.decodeErr
}

type testRunner struct{ services *testServices }

func (r testRunner) Run(context.Context, execution.Job) (execution.Result, error) {
	r.services.events = append(r.services.events, "run")
	return r.services.runResult, r.services.runErr
}

type testEncoder struct{ services *testServices }

func (e testEncoder) EncodeResult(_ context.Context, request Record, result execution.Result) (Record, error) {
	e.services.events = append(e.services.events, "encode")
	e.services.encodedRequest = request
	e.services.encodedResult = result
	return Record{Topic: "encoded-result", Key: []byte(result.ExecutionID), Value: []byte("result")}, e.services.encodeErr
}

type testResultPublisher struct{ services *testServices }

func (p testResultPublisher) Publish(context.Context, Record) error {
	p.services.events = append(p.services.events, "publish-result")
	return p.services.resultErr
}

type testQuarantinePublisher struct{ services *testServices }

func (p testQuarantinePublisher) PublishInvalid(_ context.Context, request Record, cause error) error {
	p.services.events = append(p.services.events, "quarantine")
	p.services.quarantined = request
	p.services.quarantineCause = cause
	return p.services.quarantineErr
}

type testCommitter struct{ services *testServices }

func (c testCommitter) Commit(_ context.Context, request Record) error {
	c.services.events = append(c.services.events, "commit")
	c.services.committed = request
	return c.services.commitErr
}

func newTestConsumer(t *testing.T, services *testServices, opts ...ConsumerOption) *Consumer {
	t.Helper()
	allOpts := append([]ConsumerOption{WithPublishRetry(1, time.Millisecond)}, opts...)
	consumer, err := NewConsumer(
		testDecoder{services},
		testRunner{services},
		testEncoder{services},
		testResultPublisher{services},
		testQuarantinePublisher{services},
		testCommitter{services},
		allOpts...,
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	return consumer
}

func validServices() *testServices {
	return &testServices{
		job: execution.Job{ExecutionID: "exec-1", SubmissionID: "sub-1", Runtime: "go"},
		runResult: execution.Result{
			ExecutionID:  "runner-exec",
			SubmissionID: "runner-sub",
			Runner:       "golang",
			Runtime:      "runner-runtime",
			Outcome:      execution.OutcomeSucceeded,
		},
	}
}

func testRecord() Record {
	return Record{
		Topic:     "requests",
		Partition: 2,
		Offset:    41,
		Key:       []byte("request-key"),
		Value:     []byte("opaque-request"),
		Headers:   []Header{{Key: "traceparent", Value: []byte("trace-context")}},
	}
}

func TestHandlePublishesNormalizedResultBeforeCommit(t *testing.T) {
	services := validServices()
	consumer := newTestConsumer(t, services)
	request := testRecord()
	if err := consumer.Handle(context.Background(), request); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}

	wantEvents := []string{"decode", "run", "encode", "publish-result", "commit"}
	if !reflect.DeepEqual(services.events, wantEvents) {
		t.Fatalf("events = %v, want %v", services.events, wantEvents)
	}
	if services.encodedResult.ExecutionID != services.job.ExecutionID || services.encodedResult.SubmissionID != services.job.SubmissionID {
		t.Errorf("result IDs were not normalized from request: %+v", services.encodedResult)
	}
	if services.encodedResult.Runtime != services.job.Runtime {
		t.Errorf("result runtime = %q, want %q", services.encodedResult.Runtime, services.job.Runtime)
	}
	if !reflect.DeepEqual(services.encodedRequest.Headers, request.Headers) {
		t.Errorf("request headers were not passed to result encoder: %v", services.encodedRequest.Headers)
	}
	if services.committed.Offset != request.Offset || services.committed.Topic != request.Topic {
		t.Errorf("committed record = %+v, want original request metadata", services.committed)
	}
}

func TestHandleQuarantinesInvalidRequestBeforeCommit(t *testing.T) {
	services := validServices()
	services.decodeErr = errors.New("unsupported schema version")
	consumer := newTestConsumer(t, services)
	request := testRecord()
	if err := consumer.Handle(context.Background(), request); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}

	if got, want := services.events, []string{"decode", "quarantine", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if !reflect.DeepEqual(services.quarantined, request) {
		t.Errorf("quarantine did not receive original record: %+v", services.quarantined)
	}
	if got := execution.PolicyFor(services.quarantineCause); got != execution.PolicyQuarantine {
		t.Errorf("quarantine cause policy = %q, want %q", got, execution.PolicyQuarantine)
	}
}

func TestHandleTransientDecodeFailureLeavesRequestUncommitted(t *testing.T) {
	services := validServices()
	services.decodeErr, _ = execution.NewFailureError(execution.FailureTransientPlatform, errors.New("decoder unavailable"))
	consumer := newTestConsumer(t, services)
	err := consumer.Handle(context.Background(), testRecord())
	if execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("PolicyFor(error) = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandlePermanentDecodeFailureIsQuarantined(t *testing.T) {
	services := validServices()
	services.decodeErr, _ = execution.NewFailureError(execution.FailurePermanentPlatform, errors.New("codec configuration invalid"))
	consumer := newTestConsumer(t, services)
	if err := consumer.Handle(context.Background(), testRecord()); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if got, want := services.events, []string{"decode", "quarantine", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandleQuarantinesInvalidJob(t *testing.T) {
	services := validServices()
	services.job.Runtime = " "
	consumer := newTestConsumer(t, services)
	if err := consumer.Handle(context.Background(), testRecord()); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if got, want := services.events, []string{"decode", "quarantine", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandleTurnsLearnerFailureIntoResult(t *testing.T) {
	services := validServices()
	services.runErr, _ = execution.NewFailureError(execution.FailureLearner, errors.New("compile failed"))
	consumer := newTestConsumer(t, services)
	if err := consumer.Handle(context.Background(), testRecord()); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if services.encodedResult.Outcome != execution.OutcomeFailed {
		t.Errorf("outcome = %q, want %q", services.encodedResult.Outcome, execution.OutcomeFailed)
	}
	if got, want := services.events, []string{"decode", "run", "encode", "publish-result", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandleLeavesTransientRunnerFailureUncommitted(t *testing.T) {
	services := validServices()
	services.runErr, _ = execution.NewFailureError(execution.FailureTransientPlatform, errors.New("runner unavailable"))
	consumer := newTestConsumer(t, services)
	err := consumer.Handle(context.Background(), testRecord())
	if execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("PolicyFor(error) = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode", "run"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandleQuarantinesPermanentRunnerFailureAndEmitsSystemErrorResult(t *testing.T) {
	services := validServices()
	services.runErr, _ = execution.NewFailureError(execution.FailurePermanentPlatform, errors.New("runtime image missing"))
	consumer := newTestConsumer(t, services)
	if err := consumer.Handle(context.Background(), testRecord()); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	wantEvents := []string{"decode", "run", "quarantine", "encode", "publish-result", "commit"}
	if got := services.events; !reflect.DeepEqual(got, wantEvents) {
		t.Fatalf("events = %v, want %v", got, wantEvents)
	}
	if services.encodedResult.Status != execution.StatusSystemError || services.encodedResult.Outcome != execution.OutcomeFailed {
		t.Fatalf("encoded terminal result = (%q, %q), want (SYSTEM_ERROR, failed)", services.encodedResult.Status, services.encodedResult.Outcome)
	}
	if services.encodedResult.SubmissionID != services.job.SubmissionID || services.encodedResult.ExecutionID != services.job.ExecutionID {
		t.Errorf("terminal SYSTEM_ERROR result lost job IDs: %+v", services.encodedResult)
	}
}

func TestHandlePublishFailureLeavesRequestUncommitted(t *testing.T) {
	services := validServices()
	services.resultErr = errors.New("broker unavailable")
	consumer := newTestConsumer(t, services)
	err := consumer.Handle(context.Background(), testRecord())
	if execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("PolicyFor(error) = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode", "run", "encode", "publish-result"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandleQuarantinesPermanentResultPublishFailureBeforeCommit(t *testing.T) {
	services := validServices()
	services.resultErr, _ = execution.NewFailureError(execution.FailurePermanentPlatform, errors.New("result topic unavailable"))
	consumer := newTestConsumer(t, services)
	if err := consumer.Handle(context.Background(), testRecord()); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if got, want := services.events, []string{"decode", "run", "encode", "publish-result", "quarantine", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if got := execution.PolicyFor(services.quarantineCause); got != execution.PolicyNoRetry {
		t.Errorf("quarantine cause policy = %q, want %q", got, execution.PolicyNoRetry)
	}
}

func TestHandleTransientEncodeFailureLeavesRequestUncommitted(t *testing.T) {
	services := validServices()
	services.encodeErr, _ = execution.NewFailureError(execution.FailureTransientPlatform, errors.New("encoder unavailable"))
	consumer := newTestConsumer(t, services)
	err := consumer.Handle(context.Background(), testRecord())
	if execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("PolicyFor(error) = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode", "run", "encode"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandleQuarantineFailureLeavesRequestUncommitted(t *testing.T) {
	services := validServices()
	services.decodeErr = errors.New("invalid contract")
	services.quarantineErr = errors.New("DLQ unavailable")
	consumer := newTestConsumer(t, services)
	err := consumer.Handle(context.Background(), testRecord())
	if execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("PolicyFor(error) = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode", "quarantine"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestHandleQuarantineFailurePreservesOriginalBytes(t *testing.T) {
	services := validServices()
	services.decodeErr = errors.New("invalid contract")
	services.quarantineErr = errors.New("DLQ unavailable")
	request := testRecord()
	consumer := newTestConsumer(t, services)
	_ = consumer.Handle(context.Background(), request)
	if !bytes.Equal(services.quarantined.Value, request.Value) {
		t.Errorf("quarantined value = %q, want original %q", services.quarantined.Value, request.Value)
	}
}

func TestHandleCommitFailureCanRedeliverPublishedResult(t *testing.T) {
	services := validServices()
	services.commitErr = errors.New("commit unavailable")
	consumer := newTestConsumer(t, services)
	err := consumer.Handle(context.Background(), testRecord())
	if execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("PolicyFor(error) = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode", "run", "encode", "publish-result", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestNewConsumerRejectsMissingDependency(t *testing.T) {
	services := validServices()
	_, err := NewConsumer(nil, testRunner{services}, testEncoder{services}, testResultPublisher{services}, testQuarantinePublisher{services}, testCommitter{services})
	if err == nil {
		t.Fatal("NewConsumer() accepted a nil decoder")
	}
}

func TestHandleIdempotencyDeduplicatesCompletedAndAllowsRetryAfterPublishFailure(t *testing.T) {
	guard, err := NewIdempotencyGuard(8, time.Minute)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error = %v", err)
	}

	services := validServices()
	services.resultErr = errors.New("broker unavailable")
	consumer, err := NewConsumer(
		testDecoder{services},
		testRunner{services},
		testEncoder{services},
		testResultPublisher{services},
		testQuarantinePublisher{services},
		testCommitter{services},
		WithIdempotencyGuard(guard),
		WithPublishRetry(1, time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	// Attempt 1: result publish fails -> must release in-flight lock without marking completed.
	if err := consumer.Handle(context.Background(), testRecord()); execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("attempt 1 policy = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}

	// Attempt 2: result publish succeeds, commit fails -> marked completed, returns retryable commit error.
	services.events = nil
	services.resultErr = nil
	services.commitErr = errors.New("commit failed")
	if err := consumer.Handle(context.Background(), testRecord()); execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("attempt 2 policy = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode", "run", "encode", "publish-result", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("attempt 2 events = %v, want %v", got, want)
	}

	// Attempt 3: redelivery after commit failure -> skips runner/publish and commits directly.
	services.events = nil
	services.commitErr = nil
	if err := consumer.Handle(context.Background(), testRecord()); err != nil {
		t.Fatalf("attempt 3 Handle() error = %v", err)
	}
	if got, want := services.events, []string{"decode", "commit"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("attempt 3 events = %v, want %v", got, want)
	}
}

func TestHandleIdempotencyInFlightRejectsWithoutCommit(t *testing.T) {
	guard, err := NewIdempotencyGuard(8, time.Minute)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error = %v", err)
	}
	if got := guard.Acquire("sub-1"); got != AcquireProceed {
		t.Fatalf("pre-Acquire() = %v, want AcquireProceed", got)
	}

	services := validServices()
	consumer, err := NewConsumer(
		testDecoder{services},
		testRunner{services},
		testEncoder{services},
		testResultPublisher{services},
		testQuarantinePublisher{services},
		testCommitter{services},
		WithIdempotencyGuard(guard),
		WithPublishRetry(1, time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	err = consumer.Handle(context.Background(), testRecord())
	if execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("PolicyFor(in-flight error) = %q, want %q", execution.PolicyFor(err), execution.PolicyRetry)
	}
	if got, want := services.events, []string{"decode"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

type flakyPublisher struct {
	failuresRemaining int
	calls             int
	events            *[]string
}

func (p *flakyPublisher) Publish(context.Context, Record) error {
	p.calls++
	*p.events = append(*p.events, "publish-result")
	if p.failuresRemaining > 0 {
		p.failuresRemaining--
		return failure(execution.FailureTransientPlatform, errors.New("temporary broker blip"))
	}
	return nil
}

func TestHandleRetriesTransientPublishWithoutRerunningSandbox(t *testing.T) {
	services := validServices()
	pub := &flakyPublisher{failuresRemaining: 2, events: &services.events}
	var observedWait time.Duration
	consumer, err := NewConsumer(
		testDecoder{services},
		testRunner{services},
		testEncoder{services},
		pub,
		testQuarantinePublisher{services},
		testCommitter{services},
		WithPublishRetry(4, time.Millisecond),
		WithQueueWaitObserver(func(d time.Duration) { observedWait = d }),
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	req := testRecord()
	req.Timestamp = time.Now().Add(-50 * time.Millisecond)

	if err := consumer.Handle(context.Background(), req); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	wantEvents := []string{"decode", "run", "encode", "publish-result", "publish-result", "publish-result", "commit"}
	if !reflect.DeepEqual(services.events, wantEvents) {
		t.Fatalf("events = %v, want %v (sandbox must run only ONCE)", services.events, wantEvents)
	}
	if observedWait <= 0 {
		t.Errorf("expected positive observed queue wait, got %v", observedWait)
	}
}

func TestHandleWithStateDualPublishIsIdempotentAcrossPartialFailures(t *testing.T) {
	// Scenario 1 (P1-03): permanent runner failure -> DLQ succeeds, StatusSystemError
	// publish fails transiently -> retry MUST NOT re-run sandbox or emit a second DLQ!
	services := validServices()
	services.runErr, _ = execution.NewFailureError(execution.FailurePermanentPlatform, errors.New("sandbox exploded"))
	services.resultErr = failure(execution.FailureTransientPlatform, errors.New("result broker blip"))
	consumer := newTestConsumer(t, services)
	req := testRecord()
	state := &ProcessingState{}

	if err := consumer.HandleWithState(context.Background(), req, state); execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("attempt 1 policy = %q, want retry", execution.PolicyFor(err))
	}
	want1 := []string{"decode", "run", "quarantine", "encode", "publish-result"}
	if !reflect.DeepEqual(services.events, want1) {
		t.Fatalf("attempt 1 events = %v, want %v", services.events, want1)
	}

	// Attempt 2: StatusSystemError publish succeeds, commit fails transiently.
	services.events = nil
	services.resultErr = nil
	services.commitErr = failure(execution.FailureTransientPlatform, errors.New("commit blip"))
	if err := consumer.HandleWithState(context.Background(), req, state); execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("attempt 2 policy = %q, want retry", execution.PolicyFor(err))
	}
	want2 := []string{"encode", "publish-result", "commit"}
	if !reflect.DeepEqual(services.events, want2) {
		t.Fatalf("attempt 2 events = %v, want %v (must NOT re-run or re-quarantine)", services.events, want2)
	}

	// Attempt 3: commit succeeds -> must ONLY commit, zero duplicate publishes!
	services.events = nil
	services.commitErr = nil
	if err := consumer.HandleWithState(context.Background(), req, state); err != nil {
		t.Fatalf("attempt 3 HandleWithState() error = %v", err)
	}
	want3 := []string{"commit"}
	if !reflect.DeepEqual(services.events, want3) {
		t.Fatalf("attempt 3 events = %v, want %v (must ONLY commit)", services.events, want3)
	}

	// Scenario 2: quarantine-only invalid_contract where commit fails transiently ->
	// retry MUST NOT publish a duplicate DLQ record.
	badServices := validServices()
	badServices.decodeErr = errors.New("bad json")
	badServices.commitErr = failure(execution.FailureTransientPlatform, errors.New("commit blip"))
	badConsumer := newTestConsumer(t, badServices)
	badState := &ProcessingState{}
	if err := badConsumer.HandleWithState(context.Background(), req, badState); execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("bad attempt 1 policy = %q, want retry", execution.PolicyFor(err))
	}
	badServices.events = nil
	badServices.commitErr = nil
	if err := badConsumer.HandleWithState(context.Background(), req, badState); err != nil {
		t.Fatalf("bad attempt 2 error = %v", err)
	}
	if !reflect.DeepEqual(badServices.events, []string{"commit"}) {
		t.Fatalf("bad attempt 2 events = %v, want [commit] (no duplicate DLQ)", badServices.events)
	}
}

func TestExhaustTransientPublishesTransientExhaustedDLQAndSystemError(t *testing.T) {
	services := validServices()
	consumer := newTestConsumer(t, services)
	req := testRecord()
	state := &ProcessingState{}
	state.setDecoded(services.job)

	cause := failure(execution.FailureTransientPlatform, errors.New("persistent broker timeout"))
	if err := consumer.ExhaustTransient(context.Background(), req, cause, state); err != nil {
		t.Fatalf("ExhaustTransient() error = %v", err)
	}
	wantEvents := []string{"quarantine", "encode", "publish-result", "commit"}
	if !reflect.DeepEqual(services.events, wantEvents) {
		t.Fatalf("events = %v, want %v", services.events, wantEvents)
	}
	if class, ok := execution.FailureClassOf(services.quarantineCause); !ok || class != execution.FailureTransientExhausted {
		t.Fatalf("quarantine cause class = (%q, %v), want %q", class, ok, execution.FailureTransientExhausted)
	}
	if services.encodedResult.Status != execution.StatusSystemError || services.encodedResult.Outcome != execution.OutcomeFailed {
		t.Fatalf("terminal result = (%q, %q), want (SYSTEM_ERROR, failed)", services.encodedResult.Status, services.encodedResult.Outcome)
	}
}

func TestHandleRunnerInvalidContractEmitsTerminalCompileErrorAndPreservesStatusOnRetry(t *testing.T) {
	services := validServices()
	services.runErr, _ = execution.NewFailureError(
		execution.FailureInvalidContract,
		errors.New(`source file "solution.go" contains forbidden Go compiler directive`),
	)
	services.resultErr = failure(execution.FailureTransientPlatform, errors.New("result broker blip"))
	guard, err := NewIdempotencyGuard(8, time.Minute)
	if err != nil {
		t.Fatalf("NewIdempotencyGuard() error = %v", err)
	}
	consumer := newTestConsumer(t, services, WithIdempotencyGuard(guard))
	req := testRecord()
	state := &ProcessingState{}

	// Attempt 1: DLQ succeeds, terminal COMPILE_ERROR publish fails transiently -> retryable.
	if err := consumer.HandleWithState(context.Background(), req, state); execution.PolicyFor(err) != execution.PolicyRetry {
		t.Fatalf("attempt 1 policy = %q, want retry", execution.PolicyFor(err))
	}
	want1 := []string{"decode", "run", "quarantine", "encode", "publish-result"}
	if !reflect.DeepEqual(services.events, want1) {
		t.Fatalf("attempt 1 events = %v, want %v", services.events, want1)
	}
	if services.encodedResult.Status != execution.StatusCompileError || services.encodedResult.Outcome != execution.OutcomeFailed || services.encodedResult.ExitCode != 1 {
		t.Fatalf("attempt 1 terminal result = (%q, %q, exit=%d), want (COMPILE_ERROR, failed, exit=1)", services.encodedResult.Status, services.encodedResult.Outcome, services.encodedResult.ExitCode)
	}

	// Attempt 2: result publish recovers -> MUST emit COMPILE_ERROR (not SYSTEM_ERROR) without re-running or double-DLQing!
	services.events = nil
	services.resultErr = nil
	if err := consumer.HandleWithState(context.Background(), req, state); err != nil {
		t.Fatalf("attempt 2 HandleWithState() error = %v", err)
	}
	want2 := []string{"encode", "publish-result", "commit"}
	if !reflect.DeepEqual(services.events, want2) {
		t.Fatalf("attempt 2 events = %v, want %v", services.events, want2)
	}
	if services.encodedResult.Status != execution.StatusCompileError || services.encodedResult.Outcome != execution.OutcomeFailed || services.encodedResult.ExitCode != 1 {
		t.Fatalf("attempt 2 terminal result = (%q, %q, exit=%d), want (COMPILE_ERROR, failed, exit=1)", services.encodedResult.Status, services.encodedResult.Outcome, services.encodedResult.ExitCode)
	}
	if services.encodedResult.SubmissionID != services.job.SubmissionID || services.encodedResult.ExecutionID != services.job.ExecutionID {
		t.Fatalf("terminal result lost job IDs: %+v", services.encodedResult)
	}
	if services.encodedResult.Stderr != `source file "solution.go" contains forbidden Go compiler directive` {
		t.Fatalf("terminal result Stderr = %q, want sanitized validation message", services.encodedResult.Stderr)
	}
	if class, ok := execution.FailureClassOf(services.quarantineCause); !ok || class != execution.FailureInvalidContract {
		t.Fatalf("quarantine cause class = (%q, %v), want invalid_contract", class, ok)
	}
	// Attempt 3: redelivery after completion -> deduplicated by idempotency guard.
	services.events = nil
	if err := consumer.Handle(context.Background(), req); err != nil {
		t.Fatalf("attempt 3 Handle() error = %v", err)
	}
	if !reflect.DeepEqual(services.events, []string{"decode", "commit"}) {
		t.Fatalf("attempt 3 events = %v, want [decode commit]", services.events)
	}
}
