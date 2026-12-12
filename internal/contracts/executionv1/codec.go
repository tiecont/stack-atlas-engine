// Package executionv1 implements strict exact-key wire codecs for the
// API-owned Execution Event Contract v1 (execution.requested.v1,
// execution.result.v1, and execution.dlq.v1).
package executionv1

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/kafka"
)

const (
	EventTypeRequested  = "execution.requested.v1"
	EventTypeResult     = "execution.result.v1"
	EventTypeQuarantine = "execution.dlq.v1"

	SchemaVersion = 1

	ProducerAPI    = "stack-atlas-api"
	ProducerEngine = "stack-atlas-engine"

	RuntimeGo        = "go"
	GraderModeGoTest = "go_test"

	MaxEventBytes  = 1 << 20   // 1,048,576 UTF-8 bytes
	MaxStreamBytes = 1 << 20   // 1,048,576 UTF-8 bytes
	MaxFileBytes   = 256 << 10 // 262,144 UTF-8 bytes
	MaxFilesPerSet = 32
	MaxPathLength  = 255

	MaxCorrelationIDLength   = 128
	MaxCausationIDLength     = 128
	MaxExerciseIDLength      = 128
	MaxExerciseVersionLength = 64

	MinTimeoutMS     = 1000
	MaxTimeoutMS     = 30000
	MinMemoryMB      = 64
	MaxMemoryMB      = 1024
	MinCPUMillicores = 100
	MaxCPUMillicores = 2000
	MinPIDsLimit     = 8
	MaxPIDsLimit     = 128
	MinOutputBytes   = 1024
	MaxOutputBytes   = 1048576

	maxDLQReasonBytes     = 1024
	maxDLQOriginalRawSize = 700 << 10 // Leaves headroom for base64 expansion + DLQ envelope inside MaxEventBytes.
)

var (
	envelopeRequiredKeys = []string{
		"event_id",
		"event_type",
		"schema_version",
		"occurred_at",
		"correlation_id",
		"producer",
		"data",
	}
	envelopeOptionalKeys = []string{
		"causation_id",
		"traceparent",
	}
	requestDataRequiredKeys = []string{
		"submission_id",
		"execution_id",
		"exercise_id",
		"exercise_version",
		"runtime",
		"source_files",
		"grader_spec",
		"limits",
	}
	graderSpecRequiredKeys = []string{
		"mode",
		"entry_package",
		"test_files",
	}
	limitsRequiredKeys = []string{
		"timeout_ms",
		"memory_mb",
		"cpu_millicores",
		"pids_limit",
		"max_output_bytes",
	}
	resultDataRequiredKeys = []string{
		"submission_id",
		"execution_id",
		"status",
		"exit_code",
		"stdout",
		"stderr",
		"stdout_truncated",
		"stderr_truncated",
		"duration_ms",
		"test_summary",
	}
	testSummaryRequiredKeys = []string{
		"total",
		"passed",
		"failed",
	}
)

// Option configures non-default clock or UUID generation for tests.
type Option func(*Codec)

// WithClock overrides the timestamp source used when emitting events.
func WithClock(now func() time.Time) Option {
	return func(c *Codec) {
		if now != nil {
			c.now = now
		}
	}
}

// WithIDGenerator overrides UUID generation when emitting events.
func WithIDGenerator(newID func() (string, error)) Option {
	return func(c *Codec) {
		if newID != nil {
			c.newID = newID
		}
	}
}

// Codec implements RequestDecoder, ResultEncoder, and QuarantineEncoder for V1 events.
type Codec struct {
	now   func() time.Time
	newID func() (string, error)
}

// NewCodec creates a V1 contract codec.
func NewCodec(opts ...Option) *Codec {
	c := &Codec{
		now:   func() time.Time { return time.Now().UTC() },
		newID: generateUUIDv4,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

type envelopeMeta struct {
	EventID       string
	CorrelationID string
	CausationID   string
	Traceparent   string
}

type resultEnvelopeWire struct {
	EventID       string         `json:"event_id"`
	EventType     string         `json:"event_type"`
	SchemaVersion int            `json:"schema_version"`
	OccurredAt    string         `json:"occurred_at"`
	CorrelationID string         `json:"correlation_id"`
	CausationID   string         `json:"causation_id,omitempty"`
	Traceparent   string         `json:"traceparent,omitempty"`
	Producer      string         `json:"producer"`
	Data          resultDataWire `json:"data"`
}

type resultDataWire struct {
	SubmissionID    string          `json:"submission_id"`
	ExecutionID     string          `json:"execution_id"`
	Status          string          `json:"status"`
	ExitCode        int             `json:"exit_code"`
	Stdout          string          `json:"stdout"`
	Stderr          string          `json:"stderr"`
	StdoutTruncated bool            `json:"stdout_truncated"`
	StderrTruncated bool            `json:"stderr_truncated"`
	DurationMS      int64           `json:"duration_ms"`
	TestSummary     testSummaryWire `json:"test_summary"`
}

type testSummaryWire struct {
	Total  int `json:"total"`
	Passed int `json:"passed"`
	Failed int `json:"failed"`
}

type quarantineEnvelopeWire struct {
	EventID                string                 `json:"event_id"`
	EventType              string                 `json:"event_type"`
	SchemaVersion          int                    `json:"schema_version"`
	OccurredAt             string                 `json:"occurred_at"`
	Producer               string                 `json:"producer"`
	FailureClass           string                 `json:"failure_class"`
	FailureReason          string                 `json:"failure_reason"`
	Source                 quarantineSourceWire   `json:"source"`
	Extracted              *quarantineIDsWire     `json:"extracted,omitempty"`
	OriginalKeyBase64      string                 `json:"original_key_base64,omitempty"`
	OriginalValueBase64    string                 `json:"original_value_base64"`
	OriginalValueBytes     int                    `json:"original_value_bytes"`
	OriginalValueTruncated bool                   `json:"original_value_truncated,omitempty"`
	OriginalHeaders        []quarantineHeaderWire `json:"original_headers,omitempty"`
}

type quarantineSourceWire struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

type quarantineIDsWire struct {
	EventID       string `json:"event_id,omitempty"`
	CorrelationID string `json:"correlation_id,omitempty"`
	CausationID   string `json:"causation_id,omitempty"`
	Traceparent   string `json:"traceparent,omitempty"`
	SubmissionID  string `json:"submission_id,omitempty"`
	ExecutionID   string `json:"execution_id,omitempty"`
}

type quarantineHeaderWire struct {
	Key         string `json:"key"`
	ValueBase64 string `json:"value_base64,omitempty"`
}

// DecodeRequest validates an execution.requested.v1 record and maps it into execution.Job.
func (c *Codec) DecodeRequest(ctx context.Context, record kafka.Record) (execution.Job, error) {
	if err := ctx.Err(); err != nil {
		return execution.Job{}, classifiedError(execution.FailureTransientPlatform, err)
	}
	if len(record.Value) == 0 {
		return execution.Job{}, invalidContract(errors.New("request payload is empty"))
	}
	if !utf8.Valid(record.Value) {
		return execution.Job{}, invalidContract(errors.New("request payload must be valid UTF-8"))
	}
	if len(record.Value) > MaxEventBytes*2 {
		return execution.Job{}, invalidContract(fmt.Errorf("request payload exceeds maximum allowed size (%d bytes)", MaxEventBytes))
	}

	var compacted bytes.Buffer
	if err := json.Compact(&compacted, record.Value); err != nil {
		return execution.Job{}, invalidContract(fmt.Errorf("malformed JSON payload: %w", err))
	}
	if compacted.Len() > MaxEventBytes {
		return execution.Job{}, invalidContract(fmt.Errorf("compact JSON event exceeds %d UTF-8 bytes", MaxEventBytes))
	}

	envFields, _, err := parseEnvelope(compacted.Bytes(), EventTypeRequested, ProducerAPI)
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}

	dataFields, err := decodeStrictObject(envFields["data"], requestDataRequiredKeys, nil)
	if err != nil {
		return execution.Job{}, invalidContract(fmt.Errorf("data: %w", err))
	}

	submissionID, err := parseStrictString("submission_id", dataFields["submission_id"])
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}
	if err := validateUUID("submission_id", submissionID); err != nil {
		return execution.Job{}, invalidContract(err)
	}

	executionID, err := parseStrictString("execution_id", dataFields["execution_id"])
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}
	if err := validateUUID("execution_id", executionID); err != nil {
		return execution.Job{}, invalidContract(err)
	}

	exerciseID, err := parseStrictString("exercise_id", dataFields["exercise_id"])
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}
	if err := validateBoundedID("exercise_id", exerciseID, MaxExerciseIDLength); err != nil {
		return execution.Job{}, invalidContract(err)
	}

	exerciseVersion, err := parseStrictString("exercise_version", dataFields["exercise_version"])
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}
	if err := validateBoundedID("exercise_version", exerciseVersion, MaxExerciseVersionLength); err != nil {
		return execution.Job{}, invalidContract(err)
	}

	runtimeName, err := parseStrictString("runtime", dataFields["runtime"])
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}
	if runtimeName != RuntimeGo {
		return execution.Job{}, invalidContract(fmt.Errorf("unsupported runtime %q", runtimeName))
	}

	sourceFiles, err := parseFileEntries("source_files", dataFields["source_files"])
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}

	graderSpec, err := parseGraderSpec(dataFields["grader_spec"], sourceFiles)
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}

	limits, err := parseLimits(dataFields["limits"])
	if err != nil {
		return execution.Job{}, invalidContract(err)
	}

	job := execution.Job{
		ExecutionID:     executionID,
		SubmissionID:    submissionID,
		ExerciseID:      exerciseID,
		ExerciseVersion: exerciseVersion,
		Runtime:         runtimeName,
		SourceFiles:     sourceFiles,
		GraderSpec:      graderSpec,
		Limits:          limits,
	}
	if err := job.Validate(); err != nil {
		return execution.Job{}, invalidContract(err)
	}
	return job, nil
}

// EncodeResult serializes a validated execution.Result as an execution.result.v1 record,
// preserving correlation_id, causation_id (= incoming event_id), traceparent,
// submission_id, and execution_id.
func (c *Codec) EncodeResult(ctx context.Context, request kafka.Record, result execution.Result) (kafka.Record, error) {
	if err := ctx.Err(); err != nil {
		return kafka.Record{}, classifiedError(execution.FailureTransientPlatform, err)
	}
	if err := result.Validate(); err != nil {
		return kafka.Record{}, permanentPlatform(err)
	}
	if err := validateUUID("submission_id", result.SubmissionID); err != nil {
		return kafka.Record{}, permanentPlatform(err)
	}
	if err := validateUUID("execution_id", result.ExecutionID); err != nil {
		return kafka.Record{}, permanentPlatform(err)
	}
	if !utf8.ValidString(result.Stdout) || len(result.Stdout) > MaxStreamBytes {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("stdout must be valid UTF-8 within %d bytes", MaxStreamBytes))
	}
	if !utf8.ValidString(result.Stderr) || len(result.Stderr) > MaxStreamBytes {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("stderr must be valid UTF-8 within %d bytes", MaxStreamBytes))
	}

	status, err := wireStatus(result)
	if err != nil {
		return kafka.Record{}, permanentPlatform(err)
	}

	meta := extractRequestMeta(request)
	if err := validateBoundedID("correlation_id", meta.CorrelationID, MaxCorrelationIDLength); err != nil {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("cannot encode result without valid correlation_id: %w", err))
	}
	if meta.EventID != "" {
		if err := validateBoundedID("causation_id", meta.EventID, MaxCausationIDLength); err != nil {
			return kafka.Record{}, permanentPlatform(fmt.Errorf("cannot encode result with invalid causation_id: %w", err))
		}
	}
	if meta.Traceparent != "" {
		if err := validateTraceparent(meta.Traceparent); err != nil {
			return kafka.Record{}, permanentPlatform(fmt.Errorf("cannot encode result with invalid traceparent: %w", err))
		}
	}

	eventID, err := c.newID()
	if err != nil {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("generate result event_id: %w", err))
	}
	if err := validateUUID("event_id", eventID); err != nil {
		return kafka.Record{}, permanentPlatform(err)
	}

	wire := resultEnvelopeWire{
		EventID:       eventID,
		EventType:     EventTypeResult,
		SchemaVersion: SchemaVersion,
		OccurredAt:    c.now().UTC().Format("2006-01-02T15:04:05.000Z"),
		CorrelationID: meta.CorrelationID,
		CausationID:   meta.EventID,
		Traceparent:   meta.Traceparent,
		Producer:      ProducerEngine,
		Data: resultDataWire{
			SubmissionID:    result.SubmissionID,
			ExecutionID:     result.ExecutionID,
			Status:          status,
			ExitCode:        result.ExitCode,
			Stdout:          result.Stdout,
			Stderr:          result.Stderr,
			StdoutTruncated: result.StdoutTruncated,
			StderrTruncated: result.StderrTruncated,
			DurationMS:      result.DurationMS,
			TestSummary: testSummaryWire{
				Total:  result.TestSummary.Total,
				Passed: result.TestSummary.Passed,
				Failed: result.TestSummary.Failed,
			},
		},
	}

	payload, err := json.Marshal(wire)
	if err != nil {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("marshal result event: %w", err))
	}
	if len(payload) > MaxEventBytes {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("encoded result event exceeds %d UTF-8 bytes", MaxEventBytes))
	}

	headers := buildTraceHeaders(meta.CorrelationID, meta.EventID, meta.Traceparent)
	return kafka.Record{
		Key:     []byte(result.SubmissionID),
		Value:   payload,
		Headers: headers,
	}, nil
}

// EncodeInvalid wraps a rejected request record and its failure classification into
// an execution.dlq.v1 record while retaining original bytes and extractable IDs.
func (c *Codec) EncodeInvalid(ctx context.Context, request kafka.Record, cause error) (kafka.Record, error) {
	if err := ctx.Err(); err != nil {
		return kafka.Record{}, classifiedError(execution.FailureTransientPlatform, err)
	}

	eventID, err := c.newID()
	if err != nil {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("generate quarantine event_id: %w", err))
	}

	failureClass := string(execution.FailureInvalidContract)
	if class, ok := execution.FailureClassOf(cause); ok {
		failureClass = string(class)
	}
	reason := "invalid contract"
	if cause != nil && strings.TrimSpace(cause.Error()) != "" {
		reason = sanitizeReason(cause.Error(), maxDLQReasonBytes)
	}

	extracted := extractQuarantineIDs(request)
	rawValue := request.Value
	truncated := false
	if len(rawValue) > maxDLQOriginalRawSize {
		rawValue = rawValue[:maxDLQOriginalRawSize]
		truncated = true
	}

	var headersWire []quarantineHeaderWire
	if len(request.Headers) > 0 {
		headersWire = make([]quarantineHeaderWire, 0, len(request.Headers))
		for _, h := range request.Headers {
			headersWire = append(headersWire, quarantineHeaderWire{
				Key:         h.Key,
				ValueBase64: base64.StdEncoding.EncodeToString(h.Value),
			})
		}
	}

	wire := quarantineEnvelopeWire{
		EventID:       eventID,
		EventType:     EventTypeQuarantine,
		SchemaVersion: SchemaVersion,
		OccurredAt:    c.now().UTC().Format("2006-01-02T15:04:05.000Z"),
		Producer:      ProducerEngine,
		FailureClass:  failureClass,
		FailureReason: reason,
		Source: quarantineSourceWire{
			Topic:     request.Topic,
			Partition: request.Partition,
			Offset:    request.Offset,
		},
		Extracted:              extracted,
		OriginalKeyBase64:      base64.StdEncoding.EncodeToString(request.Key),
		OriginalValueBase64:    base64.StdEncoding.EncodeToString(rawValue),
		OriginalValueBytes:     len(request.Value),
		OriginalValueTruncated: truncated,
		OriginalHeaders:        headersWire,
	}

	payload, err := json.Marshal(wire)
	if err != nil {
		return kafka.Record{}, permanentPlatform(fmt.Errorf("marshal quarantine event: %w", err))
	}

	key := append([]byte(nil), request.Key...)
	var corrID, causID, trace string
	if extracted != nil {
		if extracted.SubmissionID != "" {
			key = []byte(extracted.SubmissionID)
		}
		corrID = extracted.CorrelationID
		causID = extracted.EventID
		trace = extracted.Traceparent
	}

	headers := buildTraceHeaders(corrID, causID, trace)
	headers = append(headers, kafka.Header{Key: "failure_class", Value: []byte(failureClass)})

	return kafka.Record{
		Key:     key,
		Value:   payload,
		Headers: headers,
	}, nil
}

// ValidateResultEvent validates a serialized execution.result.v1 payload against
// the full V1 contract schema.
func ValidateResultEvent(raw []byte) error {
	if len(raw) == 0 {
		return errors.New("result payload is empty")
	}
	if !utf8.Valid(raw) {
		return errors.New("result payload must be valid UTF-8")
	}
	if len(raw) > MaxEventBytes*2 {
		return fmt.Errorf("result payload exceeds maximum allowed size (%d bytes)", MaxEventBytes)
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, raw); err != nil {
		return fmt.Errorf("malformed JSON payload: %w", err)
	}
	if compacted.Len() > MaxEventBytes {
		return fmt.Errorf("compact JSON event exceeds %d UTF-8 bytes", MaxEventBytes)
	}

	envFields, _, err := parseEnvelope(compacted.Bytes(), EventTypeResult, ProducerEngine)
	if err != nil {
		return err
	}

	dataFields, err := decodeStrictObject(envFields["data"], resultDataRequiredKeys, nil)
	if err != nil {
		return fmt.Errorf("data: %w", err)
	}

	submissionID, err := parseStrictString("submission_id", dataFields["submission_id"])
	if err != nil {
		return err
	}
	if err := validateUUID("submission_id", submissionID); err != nil {
		return err
	}

	executionID, err := parseStrictString("execution_id", dataFields["execution_id"])
	if err != nil {
		return err
	}
	if err := validateUUID("execution_id", executionID); err != nil {
		return err
	}

	status, err := parseStrictString("status", dataFields["status"])
	if err != nil {
		return err
	}
	switch execution.Status(status) {
	case execution.StatusPassed, execution.StatusFailed, execution.StatusCompileError,
		execution.StatusRuntimeError, execution.StatusTimeout, execution.StatusSystemError:
	default:
		return fmt.Errorf("unsupported result status %q", status)
	}

	if _, err := parseStrictInt("exit_code", dataFields["exit_code"]); err != nil {
		return err
	}

	stdout, err := parseStrictString("stdout", dataFields["stdout"])
	if err != nil {
		return err
	}
	if len(stdout) > MaxStreamBytes {
		return fmt.Errorf("stdout exceeds %d UTF-8 bytes", MaxStreamBytes)
	}

	stderr, err := parseStrictString("stderr", dataFields["stderr"])
	if err != nil {
		return err
	}
	if len(stderr) > MaxStreamBytes {
		return fmt.Errorf("stderr exceeds %d UTF-8 bytes", MaxStreamBytes)
	}

	if _, err := parseStrictBool("stdout_truncated", dataFields["stdout_truncated"]); err != nil {
		return err
	}
	if _, err := parseStrictBool("stderr_truncated", dataFields["stderr_truncated"]); err != nil {
		return err
	}

	durationMS, err := parseStrictInt64("duration_ms", dataFields["duration_ms"])
	if err != nil {
		return err
	}
	if durationMS < 0 {
		return fmt.Errorf("duration_ms must be non-negative")
	}

	summaryFields, err := decodeStrictObject(dataFields["test_summary"], testSummaryRequiredKeys, nil)
	if err != nil {
		return fmt.Errorf("test_summary: %w", err)
	}
	total, err := parseStrictInt("total", summaryFields["total"])
	if err != nil {
		return err
	}
	passed, err := parseStrictInt("passed", summaryFields["passed"])
	if err != nil {
		return err
	}
	failed, err := parseStrictInt("failed", summaryFields["failed"])
	if err != nil {
		return err
	}
	if total < 0 || passed < 0 || failed < 0 {
		return fmt.Errorf("test_summary counts must be non-negative")
	}
	if passed+failed > total {
		return fmt.Errorf("test_summary passed + failed exceeds total")
	}
	return nil
}

func parseEnvelope(raw []byte, expectedEventType, expectedProducer string) (map[string]json.RawMessage, envelopeMeta, error) {
	fields, err := decodeStrictObject(raw, envelopeRequiredKeys, envelopeOptionalKeys)
	if err != nil {
		return nil, envelopeMeta{}, err
	}

	eventID, err := parseStrictString("event_id", fields["event_id"])
	if err != nil {
		return nil, envelopeMeta{}, err
	}
	if err := validateUUID("event_id", eventID); err != nil {
		return nil, envelopeMeta{}, err
	}

	eventType, err := parseStrictString("event_type", fields["event_type"])
	if err != nil {
		return nil, envelopeMeta{}, err
	}
	if eventType != expectedEventType {
		return nil, envelopeMeta{}, fmt.Errorf("unsupported event_type %q, want %q", eventType, expectedEventType)
	}

	schemaVersion, err := parseStrictInt("schema_version", fields["schema_version"])
	if err != nil {
		return nil, envelopeMeta{}, err
	}
	if schemaVersion != SchemaVersion {
		return nil, envelopeMeta{}, fmt.Errorf("unsupported schema_version %d", schemaVersion)
	}

	occurredAt, err := parseStrictString("occurred_at", fields["occurred_at"])
	if err != nil {
		return nil, envelopeMeta{}, err
	}
	if err := validateOccurredAt(occurredAt); err != nil {
		return nil, envelopeMeta{}, err
	}

	correlationID, err := parseStrictString("correlation_id", fields["correlation_id"])
	if err != nil {
		return nil, envelopeMeta{}, err
	}
	if err := validateBoundedID("correlation_id", correlationID, MaxCorrelationIDLength); err != nil {
		return nil, envelopeMeta{}, err
	}

	var causationID string
	if rawCausation, ok := fields["causation_id"]; ok {
		causationID, err = parseStrictString("causation_id", rawCausation)
		if err != nil {
			return nil, envelopeMeta{}, err
		}
		if err := validateBoundedID("causation_id", causationID, MaxCausationIDLength); err != nil {
			return nil, envelopeMeta{}, err
		}
	}

	var traceparent string
	if rawTrace, ok := fields["traceparent"]; ok {
		traceparent, err = parseStrictString("traceparent", rawTrace)
		if err != nil {
			return nil, envelopeMeta{}, err
		}
		if err := validateTraceparent(traceparent); err != nil {
			return nil, envelopeMeta{}, err
		}
	}

	producer, err := parseStrictString("producer", fields["producer"])
	if err != nil {
		return nil, envelopeMeta{}, err
	}
	if producer != expectedProducer {
		return nil, envelopeMeta{}, fmt.Errorf("unexpected producer %q, want %q", producer, expectedProducer)
	}

	meta := envelopeMeta{
		EventID:       eventID,
		CorrelationID: correlationID,
		CausationID:   causationID,
		Traceparent:   traceparent,
	}
	return fields, meta, nil
}

func parseGraderSpec(raw json.RawMessage, sourceFiles []execution.SourceFile) (execution.GraderSpec, error) {
	fields, err := decodeStrictObject(raw, graderSpecRequiredKeys, nil)
	if err != nil {
		return execution.GraderSpec{}, fmt.Errorf("grader_spec: %w", err)
	}

	mode, err := parseStrictString("mode", fields["mode"])
	if err != nil {
		return execution.GraderSpec{}, fmt.Errorf("grader_spec: %w", err)
	}
	if mode != GraderModeGoTest {
		return execution.GraderSpec{}, fmt.Errorf("grader_spec: unsupported mode %q", mode)
	}

	entryPackage, err := parseStrictString("entry_package", fields["entry_package"])
	if err != nil {
		return execution.GraderSpec{}, fmt.Errorf("grader_spec: %w", err)
	}
	if err := validateEntryPackage(entryPackage); err != nil {
		return execution.GraderSpec{}, fmt.Errorf("grader_spec: %w", err)
	}

	testFiles, err := parseFileEntries("test_files", fields["test_files"])
	if err != nil {
		return execution.GraderSpec{}, fmt.Errorf("grader_spec: %w", err)
	}

	sourceSet := make(map[string]struct{}, len(sourceFiles))
	for _, f := range sourceFiles {
		sourceSet[f.Path] = struct{}{}
	}
	for _, tf := range testFiles {
		if _, collides := sourceSet[tf.Path]; collides {
			return execution.GraderSpec{}, fmt.Errorf("grader_spec: test file path %q collides with source_files", tf.Path)
		}
	}

	return execution.GraderSpec{
		Mode:         mode,
		EntryPackage: entryPackage,
		TestFiles:    testFiles,
	}, nil
}

func parseLimits(raw json.RawMessage) (execution.Limits, error) {
	fields, err := decodeStrictObject(raw, limitsRequiredKeys, nil)
	if err != nil {
		return execution.Limits{}, fmt.Errorf("limits: %w", err)
	}

	timeoutMS, err := parseBoundedInt("timeout_ms", fields["timeout_ms"], MinTimeoutMS, MaxTimeoutMS)
	if err != nil {
		return execution.Limits{}, fmt.Errorf("limits: %w", err)
	}
	memoryMB, err := parseBoundedInt("memory_mb", fields["memory_mb"], MinMemoryMB, MaxMemoryMB)
	if err != nil {
		return execution.Limits{}, fmt.Errorf("limits: %w", err)
	}
	cpuMillicores, err := parseBoundedInt("cpu_millicores", fields["cpu_millicores"], MinCPUMillicores, MaxCPUMillicores)
	if err != nil {
		return execution.Limits{}, fmt.Errorf("limits: %w", err)
	}
	pidsLimit, err := parseBoundedInt("pids_limit", fields["pids_limit"], MinPIDsLimit, MaxPIDsLimit)
	if err != nil {
		return execution.Limits{}, fmt.Errorf("limits: %w", err)
	}
	maxOutputBytes, err := parseBoundedInt("max_output_bytes", fields["max_output_bytes"], MinOutputBytes, MaxOutputBytes)
	if err != nil {
		return execution.Limits{}, fmt.Errorf("limits: %w", err)
	}

	return execution.Limits{
		TimeoutMS:      timeoutMS,
		MemoryMB:       memoryMB,
		CPUMillicores:  cpuMillicores,
		PIDsLimit:      pidsLimit,
		MaxOutputBytes: maxOutputBytes,
	}, nil
}

func wireStatus(result execution.Result) (string, error) {
	if result.Status != execution.StatusUnspecified {
		return string(result.Status), nil
	}
	switch result.Outcome {
	case execution.OutcomeSucceeded:
		return string(execution.StatusPassed), nil
	case execution.OutcomeFailed:
		return string(execution.StatusFailed), nil
	default:
		return "", fmt.Errorf("unsupported outcome %q", result.Outcome)
	}
}

func extractRequestMeta(request kafka.Record) envelopeMeta {
	var meta envelopeMeta
	if len(request.Value) > 0 {
		var raw struct {
			EventID       string `json:"event_id"`
			CorrelationID string `json:"correlation_id"`
			Traceparent   string `json:"traceparent"`
		}
		if err := json.Unmarshal(request.Value, &raw); err == nil {
			meta.EventID = raw.EventID
			meta.CorrelationID = raw.CorrelationID
			meta.Traceparent = raw.Traceparent
		}
	}
	if meta.CorrelationID == "" {
		meta.CorrelationID = headerValue(request.Headers, "correlation_id")
	}
	if meta.EventID == "" {
		meta.EventID = headerValue(request.Headers, "event_id")
	}
	if meta.Traceparent == "" {
		meta.Traceparent = headerValue(request.Headers, "traceparent")
	}
	return meta
}

func extractQuarantineIDs(request kafka.Record) *quarantineIDsWire {
	ids := &quarantineIDsWire{}
	if len(request.Value) > 0 {
		var raw struct {
			EventID       any `json:"event_id"`
			CorrelationID any `json:"correlation_id"`
			CausationID   any `json:"causation_id"`
			Traceparent   any `json:"traceparent"`
			Data          struct {
				SubmissionID any `json:"submission_id"`
				ExecutionID  any `json:"execution_id"`
			} `json:"data"`
		}
		if err := json.Unmarshal(request.Value, &raw); err == nil {
			ids.EventID = safeMetadataString(raw.EventID, MaxCausationIDLength)
			ids.CorrelationID = safeMetadataString(raw.CorrelationID, MaxCorrelationIDLength)
			ids.CausationID = safeMetadataString(raw.CausationID, MaxCausationIDLength)
			if tp, ok := raw.Traceparent.(string); ok && validateTraceparent(tp) == nil {
				ids.Traceparent = tp
			}
			ids.SubmissionID = safeMetadataString(raw.Data.SubmissionID, MaxCorrelationIDLength)
			ids.ExecutionID = safeMetadataString(raw.Data.ExecutionID, MaxCorrelationIDLength)
		}
	}
	if ids.CorrelationID == "" {
		ids.CorrelationID = safeMetadataString(headerValue(request.Headers, "correlation_id"), MaxCorrelationIDLength)
	}
	if ids.EventID == "" {
		ids.EventID = safeMetadataString(headerValue(request.Headers, "event_id"), MaxCausationIDLength)
	}
	if ids.Traceparent == "" {
		if tp := headerValue(request.Headers, "traceparent"); validateTraceparent(tp) == nil {
			ids.Traceparent = tp
		}
	}
	if *ids == (quarantineIDsWire{}) {
		return nil
	}
	return ids
}

func safeMetadataString(v any, maxLen int) string {
	s, ok := v.(string)
	if !ok {
		return ""
	}
	if validateBoundedID("metadata", s, maxLen) != nil {
		return ""
	}
	return s
}

func headerValue(headers []kafka.Header, key string) string {
	for _, h := range headers {
		if strings.EqualFold(h.Key, key) {
			return string(h.Value)
		}
	}
	return ""
}

func buildTraceHeaders(correlationID, causationID, traceparent string) []kafka.Header {
	var headers []kafka.Header
	if correlationID != "" {
		headers = append(headers, kafka.Header{Key: "correlation_id", Value: []byte(correlationID)})
	}
	if causationID != "" {
		headers = append(headers, kafka.Header{Key: "causation_id", Value: []byte(causationID)})
	}
	if traceparent != "" {
		headers = append(headers, kafka.Header{Key: "traceparent", Value: []byte(traceparent)})
	}
	return headers
}

func sanitizeReason(reason string, maxBytes int) string {
	if len(reason) <= maxBytes {
		return reason
	}
	truncated := reason[:maxBytes]
	for len(truncated) > 0 && !utf8.ValidString(truncated) {
		truncated = truncated[:len(truncated)-1]
	}
	return truncated
}

func generateUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func invalidContract(err error) error {
	return classifiedError(execution.FailureInvalidContract, err)
}

func permanentPlatform(err error) error {
	return classifiedError(execution.FailurePermanentPlatform, err)
}

func classifiedError(class execution.FailureClass, err error) error {
	classified, wrapErr := execution.NewFailureError(class, err)
	if wrapErr != nil {
		return err
	}
	return classified
}
