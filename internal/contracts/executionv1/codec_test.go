package executionv1

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/kafka"
)

func loadCanonicalFixture(t *testing.T, name string) []byte {
	t.Helper()
	path := filepath.Join("..", "..", "..", "test", "fixtures", "contracts", name)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture %s: %v", path, err)
	}
	return data
}

func loadFixtureMap(t *testing.T, name string) map[string]any {
	t.Helper()
	raw := loadCanonicalFixture(t, name)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal fixture %s: %v", name, err)
	}
	return m
}

func marshalMap(t *testing.T, m map[string]any) []byte {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal map: %v", err)
	}
	return b
}

func TestDecodeRequestCanonicalFixture(t *testing.T) {
	raw := loadCanonicalFixture(t, "execution-requested-v1.json")
	codec := NewCodec()

	job, err := codec.DecodeRequest(context.Background(), kafka.Record{
		Topic:     "execution.requested.v1",
		Partition: 0,
		Offset:    12,
		Value:     raw,
	})
	if err != nil {
		t.Fatalf("DecodeRequest() error = %v", err)
	}

	if job.SubmissionID != "22222222-3333-4444-8555-666666666661" {
		t.Errorf("SubmissionID = %q", job.SubmissionID)
	}
	if job.ExecutionID != "33333333-4444-4555-8666-777777777771" {
		t.Errorf("ExecutionID = %q", job.ExecutionID)
	}
	if job.ExerciseID != "go-two-sum" || job.ExerciseVersion != "1.0.0" || job.Runtime != "go" {
		t.Errorf("job metadata = %+v", job)
	}
	if len(job.SourceFiles) != 2 || job.SourceFiles[0].Path != "go.mod" || job.SourceFiles[1].Path != "solution.go" {
		t.Errorf("SourceFiles = %+v", job.SourceFiles)
	}
	if job.GraderSpec.Mode != "go_test" || job.GraderSpec.EntryPackage != "." || len(job.GraderSpec.TestFiles) != 1 || job.GraderSpec.TestFiles[0].Path != "solution_test.go" {
		t.Errorf("GraderSpec = %+v", job.GraderSpec)
	}
	wantLimits := execution.Limits{
		TimeoutMS:      5000,
		MemoryMB:       256,
		CPUMillicores:  500,
		PIDsLimit:      32,
		MaxOutputBytes: 65536,
	}
	if job.Limits != wantLimits {
		t.Errorf("Limits = %+v, want %+v", job.Limits, wantLimits)
	}
}

func TestValidateResultEventCanonicalFixture(t *testing.T) {
	raw := loadCanonicalFixture(t, "execution-result-v1.json")
	if err := ValidateResultEvent(raw); err != nil {
		t.Fatalf("ValidateResultEvent() error = %v", err)
	}
}

func TestDecodeRequestRejectsContractViolationsAsInvalidContract(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(t *testing.T) []byte
	}{
		{
			name:   "empty payload",
			mutate: func(t *testing.T) []byte { return nil },
		},
		{
			name:   "malformed JSON",
			mutate: func(t *testing.T) []byte { return []byte(`{"event_id":`) },
		},
		{
			name:   "non-UTF-8 bytes",
			mutate: func(t *testing.T) []byte { return []byte{0xff, 0xfe, 0xfd} },
		},
		{
			name: "trailing JSON garbage",
			mutate: func(t *testing.T) []byte {
				raw := loadCanonicalFixture(t, "execution-requested-v1.json")
				return append(raw, []byte(`{"extra":1}`)...)
			},
		},
		{
			name: "unsupported schema_version 2",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["schema_version"] = 2
				return marshalMap(t, m)
			},
		},
		{
			name: "string schema_version",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["schema_version"] = "1"
				return marshalMap(t, m)
			},
		},
		{
			name: "unsupported event_type",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["event_type"] = "execution.result.v1"
				return marshalMap(t, m)
			},
		},
		{
			name: "wrong producer",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["producer"] = "stack-atlas-engine"
				return marshalMap(t, m)
			},
		},
		{
			name: "unknown envelope field",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["extra_field"] = true
				return marshalMap(t, m)
			},
		},
		{
			name: "wrong key casing",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				val := m["event_id"]
				delete(m, "event_id")
				m["Event_ID"] = val
				return marshalMap(t, m)
			},
		},
		{
			name: "duplicate JSON key",
			mutate: func(t *testing.T) []byte {
				raw := string(loadCanonicalFixture(t, "execution-requested-v1.json"))
				return []byte(strings.Replace(raw, `"schema_version": 1,`, `"schema_version": 1, "schema_version": 1,`, 1))
			},
		},
		{
			name: "missing correlation_id",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				delete(m, "correlation_id")
				return marshalMap(t, m)
			},
		},
		{
			name: "null causation_id",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["causation_id"] = nil
				return marshalMap(t, m)
			},
		},
		{
			name: "invalid event_id UUID",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["event_id"] = "not-a-uuid"
				return marshalMap(t, m)
			},
		},
		{
			name: "occurred_at without Z suffix",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["occurred_at"] = "2026-12-12T14:00:00+00:00"
				return marshalMap(t, m)
			},
		},
		{
			name: "traceparent with zero trace ID",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				m["traceparent"] = "00-00000000000000000000000000000000-00f067aa0ba902b7-01"
				return marshalMap(t, m)
			},
		},
		{
			name: "missing submission_id",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				delete(data, "submission_id")
				return marshalMap(t, m)
			},
		},
		{
			name: "missing execution_id",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				delete(data, "execution_id")
				return marshalMap(t, m)
			},
		},
		{
			name: "unknown data field",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["unexpected"] = 123
				return marshalMap(t, m)
			},
		},
		{
			name: "unsupported runtime",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["runtime"] = "python"
				return marshalMap(t, m)
			},
		},
		{
			name: "path traversal in source_files",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["source_files"] = []any{
					map[string]any{"path": "../escape.go", "content": "package main"},
				}
				return marshalMap(t, m)
			},
		},
		{
			name: "absolute path in source_files",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["source_files"] = []any{
					map[string]any{"path": "/etc/passwd", "content": "x"},
				}
				return marshalMap(t, m)
			},
		},
		{
			name: "colliding source and test file paths",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				grader := data["grader_spec"].(map[string]any)
				grader["test_files"] = []any{
					map[string]any{"path": "solution.go", "content": "package exercise"},
				}
				return marshalMap(t, m)
			},
		},
		{
			name: "entry_package flag injection",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				grader := data["grader_spec"].(map[string]any)
				grader["entry_package"] = "-exec=sh"
				return marshalMap(t, m)
			},
		},
		{
			name: "limits timeout_ms below min",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				limits := data["limits"].(map[string]any)
				limits["timeout_ms"] = 999
				return marshalMap(t, m)
			},
		},
		{
			name: "limits memory_mb above max",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				limits := data["limits"].(map[string]any)
				limits["memory_mb"] = 1025
				return marshalMap(t, m)
			},
		},
		{
			name: "limits float value rejected",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				limits := data["limits"].(map[string]any)
				limits["pids_limit"] = 16.5
				return marshalMap(t, m)
			},
		},
		{
			name: "limits cpu_millicores and max_output_bytes bounds",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				limits := data["limits"].(map[string]any)
				limits["cpu_millicores"] = 99
				return marshalMap(t, m)
			},
		},
		{
			name: "limits max_output_bytes above max",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				limits := data["limits"].(map[string]any)
				limits["max_output_bytes"] = MaxOutputBytes + 1
				return marshalMap(t, m)
			},
		},
		{
			name: "unsupported grader mode",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				grader := data["grader_spec"].(map[string]any)
				grader["mode"] = "pytest"
				return marshalMap(t, m)
			},
		},
		{
			name: "file content exceeds 256 KiB",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["source_files"] = []any{
					map[string]any{"path": "solution.go", "content": strings.Repeat("a", MaxFileBytes+1)},
				}
				return marshalMap(t, m)
			},
		},
		{
			name: "source_files exceeds 32 entries",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				files := make([]any, 33)
				for i := range files {
					files[i] = map[string]any{
						"path":    strings.Repeat("a", i+1) + ".go",
						"content": "package exercise",
					}
				}
				data["source_files"] = files
				return marshalMap(t, m)
			},
		},
	}

	codec := NewCodec()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := tt.mutate(t)
			_, err := codec.DecodeRequest(context.Background(), kafka.Record{Value: raw})
			if err == nil {
				t.Fatalf("DecodeRequest() succeeded, want invalid_contract error")
			}
			class, ok := execution.FailureClassOf(err)
			if !ok || class != execution.FailureInvalidContract {
				t.Fatalf("FailureClassOf(err) = (%q, %v), want (%q, true); err=%v", class, ok, execution.FailureInvalidContract, err)
			}
			if policy := execution.PolicyFor(err); policy != execution.PolicyQuarantine {
				t.Fatalf("PolicyFor(err) = %q, want %q", policy, execution.PolicyQuarantine)
			}
		})
	}
}

func TestEncodeResultPreservesIDsTraceAndValidatesAgainstContract(t *testing.T) {
	reqRaw := loadCanonicalFixture(t, "execution-requested-v1.json")
	fixedTime := time.Date(2026, 12, 12, 14, 0, 1, 250_000_000, time.UTC)
	const generatedEventID = "44444444-5555-4666-8777-888888888881"

	codec := NewCodec(
		WithClock(func() time.Time { return fixedTime }),
		WithIDGenerator(func() (string, error) { return generatedEventID, nil }),
	)

	requestRecord := kafka.Record{
		Topic:     "execution.requested.v1",
		Partition: 1,
		Offset:    99,
		Key:       []byte("22222222-3333-4444-8555-666666666661"),
		Value:     reqRaw,
	}

	result := execution.Result{
		ExecutionID:     "33333333-4444-4555-8666-777777777771",
		SubmissionID:    "22222222-3333-4444-8555-666666666661",
		Runner:          "go",
		Runtime:         "go",
		Outcome:         execution.OutcomeSucceeded,
		Status:          execution.StatusPassed,
		ExitCode:        0,
		Stdout:          "PASS\n",
		Stderr:          "",
		StdoutTruncated: false,
		StderrTruncated: false,
		DurationMS:      125,
		TestSummary:     execution.TestSummary{Total: 1, Passed: 1, Failed: 0},
	}

	encoded, err := codec.EncodeResult(context.Background(), requestRecord, result)
	if err != nil {
		t.Fatalf("EncodeResult() error = %v", err)
	}
	if err := ValidateResultEvent(encoded.Value); err != nil {
		t.Fatalf("ValidateResultEvent(encoded.Value) error = %v", err)
	}
	if string(encoded.Key) != result.SubmissionID {
		t.Errorf("encoded.Key = %q, want %q", encoded.Key, result.SubmissionID)
	}

	var decoded map[string]any
	if err := json.Unmarshal(encoded.Value, &decoded); err != nil {
		t.Fatalf("unmarshal encoded result: %v", err)
	}
	if decoded["event_id"] != generatedEventID {
		t.Errorf("event_id = %v, want %q", decoded["event_id"], generatedEventID)
	}
	if decoded["producer"] != ProducerEngine {
		t.Errorf("producer = %v, want %q", decoded["producer"], ProducerEngine)
	}
	if decoded["correlation_id"] != "99999999-aaaa-4bbb-8ccc-dddddddddddd" {
		t.Errorf("correlation_id = %v", decoded["correlation_id"])
	}
	if decoded["causation_id"] != "11111111-2222-4333-8444-555555555551" {
		t.Errorf("causation_id = %v, want incoming event_id", decoded["causation_id"])
	}
	if decoded["traceparent"] != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Errorf("traceparent = %v", decoded["traceparent"])
	}

	headerMap := make(map[string]string, len(encoded.Headers))
	for _, h := range encoded.Headers {
		headerMap[h.Key] = string(h.Value)
	}
	if headerMap["correlation_id"] != "99999999-aaaa-4bbb-8ccc-dddddddddddd" {
		t.Errorf("header correlation_id = %q", headerMap["correlation_id"])
	}
	if headerMap["causation_id"] != "11111111-2222-4333-8444-555555555551" {
		t.Errorf("header causation_id = %q", headerMap["causation_id"])
	}
	if headerMap["traceparent"] != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Errorf("header traceparent = %q", headerMap["traceparent"])
	}
}

func TestEncodeInvalidQuarantinePreservesBytesAndExtractableIDs(t *testing.T) {
	codec := NewCodec(
		WithClock(func() time.Time { return time.Date(2026, 12, 12, 14, 5, 0, 0, time.UTC) }),
		WithIDGenerator(func() (string, error) { return "55555555-6666-4777-8888-999999999991", nil }),
	)

	malformed := []byte(`{"event_id":"11111111-2222-4333-8444-555555555551","correlation_id":"corr-123","schema_version":99,"data":{"submission_id":"22222222-3333-4444-8555-666666666661"}}`)
	request := kafka.Record{
		Topic:     "execution.requested.v1",
		Partition: 3,
		Offset:    77,
		Key:       []byte("orig-key"),
		Value:     malformed,
		Headers:   []kafka.Header{{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")}},
	}
	cause, _ := execution.NewFailureError(execution.FailureInvalidContract, errors.New("unsupported schema_version 99"))

	dlq, err := codec.EncodeInvalid(context.Background(), request, cause)
	if err != nil {
		t.Fatalf("EncodeInvalid() error = %v", err)
	}
	if string(dlq.Key) != "22222222-3333-4444-8555-666666666661" {
		t.Errorf("dlq.Key = %q, want extracted submission_id", dlq.Key)
	}

	var decoded quarantineEnvelopeWire
	if err := json.Unmarshal(dlq.Value, &decoded); err != nil {
		t.Fatalf("unmarshal DLQ payload: %v", err)
	}
	if decoded.EventType != EventTypeQuarantine || decoded.SchemaVersion != SchemaVersion || decoded.Producer != ProducerEngine {
		t.Errorf("unexpected DLQ envelope metadata: %+v", decoded)
	}
	if decoded.FailureClass != string(execution.FailureInvalidContract) {
		t.Errorf("FailureClass = %q, want %q", decoded.FailureClass, execution.FailureInvalidContract)
	}
	if decoded.Source.Topic != "execution.requested.v1" || decoded.Source.Partition != 3 || decoded.Source.Offset != 77 {
		t.Errorf("Source = %+v", decoded.Source)
	}
	if decoded.Extracted == nil || decoded.Extracted.EventID != "11111111-2222-4333-8444-555555555551" || decoded.Extracted.CorrelationID != "corr-123" {
		t.Errorf("Extracted = %+v", decoded.Extracted)
	}
	gotBytes, err := base64.StdEncoding.DecodeString(decoded.OriginalValueBase64)
	if err != nil {
		t.Fatalf("decode original_value_base64: %v", err)
	}
	if string(gotBytes) != string(malformed) {
		t.Errorf("original bytes mismatch: got %q, want %q", gotBytes, malformed)
	}
}

func TestEncodeResultRequiresCorrelationIDAndMapsFailureStatuses(t *testing.T) {
	codec := NewCodec()
	baseResult := execution.Result{
		ExecutionID:  "33333333-4444-4555-8666-777777777771",
		SubmissionID: "22222222-3333-4444-8555-666666666661",
		Runner:       "go",
		Runtime:      "go",
		Outcome:      execution.OutcomeFailed,
		ExitCode:     2,
		Stderr:       "compile error",
		DurationMS:   40,
	}

	if _, err := codec.EncodeResult(context.Background(), kafka.Record{}, baseResult); err == nil {
		t.Fatal("EncodeResult() succeeded without correlation_id, want error")
	}

	req := kafka.Record{
		Value: []byte(`{"event_id":"11111111-2222-4333-8444-555555555551","correlation_id":"corr-abc"}`),
	}
	for _, tc := range []struct {
		name   string
		status execution.Status
		want   string
	}{
		{name: "default failed", status: execution.StatusUnspecified, want: "FAILED"},
		{name: "compile error", status: execution.StatusCompileError, want: "COMPILE_ERROR"},
		{name: "timeout", status: execution.StatusTimeout, want: "TIMEOUT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := baseResult
			res.Status = tc.status
			encoded, err := codec.EncodeResult(context.Background(), req, res)
			if err != nil {
				t.Fatalf("EncodeResult() error = %v", err)
			}
			if err := ValidateResultEvent(encoded.Value); err != nil {
				t.Fatalf("ValidateResultEvent() error = %v", err)
			}
			var parsed map[string]any
			if err := json.Unmarshal(encoded.Value, &parsed); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if _, hasTrace := parsed["traceparent"]; hasTrace {
				t.Errorf("expected optional traceparent to be omitted when absent from request")
			}
			data := parsed["data"].(map[string]any)
			if data["status"] != tc.want {
				t.Errorf("status = %v, want %q", data["status"], tc.want)
			}
		})
	}
}
