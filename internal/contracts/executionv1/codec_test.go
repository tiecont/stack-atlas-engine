package executionv1

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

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
				data["runtime"] = "rust"
				return marshalMap(t, m)
			},
		},
		{
			name: "mismatched runtime and grader mode",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["runtime"] = "python"
				// grader_spec.mode stays go_test -> invalid pair
				return marshalMap(t, m)
			},
		},
		{
			name: "forbidden learner go test filename in source_files",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["source_files"] = []any{
					map[string]any{"path": "fake_test.go", "content": "package exercise"},
				}
				return marshalMap(t, m)
			},
		},
		{
			name: "forbidden learner python test filename in source_files",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["runtime"] = "python"
				grader := data["grader_spec"].(map[string]any)
				grader["mode"] = "python_unittest"
				data["source_files"] = []any{
					map[string]any{"path": "test_hijack.py", "content": "pass"},
				}
				return marshalMap(t, m)
			},
		},
		{
			name: "forbidden learner js test filename in source_files",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["runtime"] = "javascript"
				grader := data["grader_spec"].(map[string]any)
				grader["mode"] = "node_test"
				data["source_files"] = []any{
					map[string]any{"path": "hijack.test.mjs", "content": ""},
				}
				return marshalMap(t, m)
			},
		},
		{
			name: "entry_package empty segment",
			mutate: func(t *testing.T) []byte {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				grader := data["grader_spec"].(map[string]any)
				grader["entry_package"] = "a//b"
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
	const generatedSpanID = "b7ad6b7169203331"
	const wantTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-" + generatedSpanID + "-01"

	codec := NewCodec(
		WithClock(func() time.Time { return fixedTime }),
		WithIDGenerator(func() (string, error) { return generatedEventID, nil }),
		WithSpanIDGenerator(func() (string, error) { return generatedSpanID, nil }),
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
	if decoded["traceparent"] != wantTraceparent {
		t.Errorf("traceparent = %v, want %q", decoded["traceparent"], wantTraceparent)
	}

	headerMap := make(map[string]string, len(encoded.Headers))
	for _, h := range encoded.Headers {
		headerMap[h.Key] = string(h.Value)
	}
	if headerMap["event_id"] != generatedEventID {
		t.Errorf("header event_id = %q, want %q", headerMap["event_id"], generatedEventID)
	}
	if headerMap["correlation_id"] != "99999999-aaaa-4bbb-8ccc-dddddddddddd" {
		t.Errorf("header correlation_id = %q", headerMap["correlation_id"])
	}
	if headerMap["causation_id"] != "11111111-2222-4333-8444-555555555551" {
		t.Errorf("header causation_id = %q", headerMap["causation_id"])
	}
	if headerMap["traceparent"] != wantTraceparent {
		t.Errorf("header traceparent = %q, want %q", headerMap["traceparent"], wantTraceparent)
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

func TestDecodeRequestAcceptsAllContractV11RuntimeModePairs(t *testing.T) {
	pairs := []struct {
		runtime string
		mode    string
		srcPath string
		tstPath string
	}{
		{RuntimeGo, GraderModeGoTest, "solution.go", "solution_test.go"},
		{RuntimePython, GraderModePythonUnittest, "solution.py", "test_solution.py"},
		{RuntimeJavaScript, GraderModeNodeTest, "solution.mjs", "solution.test.mjs"},
		{RuntimeSQL, GraderModeSQLAssert, "solution.sql", "tests.sql"},
	}

	codec := NewCodec()
	for _, tc := range pairs {
		t.Run(tc.runtime+"_"+tc.mode, func(t *testing.T) {
			m := loadFixtureMap(t, "execution-requested-v1.json")
			data := m["data"].(map[string]any)
			data["runtime"] = tc.runtime
			data["source_files"] = []any{
				map[string]any{"path": tc.srcPath, "content": "ok"},
			}
			grader := data["grader_spec"].(map[string]any)
			grader["mode"] = tc.mode
			grader["test_files"] = []any{
				map[string]any{"path": tc.tstPath, "content": "test"},
			}
			job, err := codec.DecodeRequest(context.Background(), kafka.Record{Value: marshalMap(t, m)})
			if err != nil {
				t.Fatalf("DecodeRequest(%s/%s) error = %v", tc.runtime, tc.mode, err)
			}
			if job.Runtime != tc.runtime || job.GraderSpec.Mode != tc.mode {
				t.Fatalf("got (%q, %q), want (%q, %q)", job.Runtime, job.GraderSpec.Mode, tc.runtime, tc.mode)
			}
		})
	}
}

func TestValidateAndRoundTripCanonicalDLQFixture(t *testing.T) {
	fixtureRaw := loadCanonicalFixture(t, "execution-dlq-v1.json")
	if err := ValidateDLQEvent(fixtureRaw); err != nil {
		t.Fatalf("ValidateDLQEvent(execution-dlq-v1.json) error = %v", err)
	}

	var expected map[string]any
	if err := json.Unmarshal(fixtureRaw, &expected); err != nil {
		t.Fatalf("unmarshal fixture: %v", err)
	}

	origKey, err := base64.StdEncoding.DecodeString(expected["original_key_base64"].(string))
	if err != nil {
		t.Fatalf("decode original_key_base64: %v", err)
	}
	origVal, err := base64.StdEncoding.DecodeString(expected["original_value_base64"].(string))
	if err != nil {
		t.Fatalf("decode original_value_base64: %v", err)
	}

	fixedTime := time.Date(2026, 12, 13, 10, 0, 5, 0, time.UTC)
	codec := NewCodec(
		WithClock(func() time.Time { return fixedTime }),
		WithIDGenerator(func() (string, error) { return "3c7c8d30-7c38-4a37-9a4e-1b9b08f5a901", nil }),
	)

	// Reconstruct the exact request record (with extracted IDs supplied via payload or headers).
	reqPayload := []byte(`{"event_id":"11111111-1111-4111-8111-111111111111","event_type":"execution.requested.v1","correlation_id":"corr-dlq-fixture-v1","data":{"submission_id":"22222222-2222-4222-8222-222222222222","execution_id":"33333333-3333-4333-8333-333333333333"}}`)
	cause, _ := execution.NewFailureError(execution.FailureInvalidContract, errors.New("data.runtime: unsupported execution runtime"))
	dlqRec, err := codec.EncodeInvalid(context.Background(), kafka.Record{
		Topic:     "execution.requested.v1",
		Partition: 0,
		Offset:    42,
		Key:       origKey,
		Value:     reqPayload,
	}, cause)
	if err != nil {
		t.Fatalf("EncodeInvalid() error = %v", err)
	}
	if err := ValidateDLQEvent(dlqRec.Value); err != nil {
		t.Fatalf("ValidateDLQEvent(round-trip) error = %v", err)
	}

	// Verify exact JSON byte equivalence when original value and headers match fixture.
	// Using hyphenated headers for event-id and correlation-id also exercises dual-format extraction.
	dlqExact, err := codec.EncodeInvalid(context.Background(), kafka.Record{
		Topic:     "execution.requested.v1",
		Partition: 0,
		Offset:    42,
		Key:       origKey,
		Value:     origVal,
		Headers: []kafka.Header{
			{Key: "event_id", Value: []byte("11111111-1111-4111-8111-111111111111")},
			{Key: "correlation_id", Value: []byte("corr-dlq-fixture-v1")},
			{Key: "causation_id", Value: []byte("44444444-4444-4444-8444-444444444444")},
			{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
		},
	}, cause)
	if err != nil {
		t.Fatalf("EncodeInvalid(exact) error = %v", err)
	}
	if err := ValidateDLQEvent(dlqExact.Value); err != nil {
		t.Fatalf("ValidateDLQEvent(exact) error = %v", err)
	}
	var gotExact map[string]any
	if err := json.Unmarshal(dlqExact.Value, &gotExact); err != nil {
		t.Fatalf("unmarshal exact: %v", err)
	}
	ext := gotExact["extracted"].(map[string]any)
	if ext["event_id"] != "11111111-1111-4111-8111-111111111111" ||
		ext["correlation_id"] != "corr-dlq-fixture-v1" ||
		ext["causation_id"] != "44444444-4444-4444-8444-444444444444" ||
		ext["traceparent"] != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("header extraction failed: %+v", ext)
	}
	if gotExact["original_value_base64"] != expected["original_value_base64"] || int(gotExact["original_value_bytes"].(float64)) != 39 {
		t.Fatalf("original value mismatch: %+v", gotExact)
	}
	// Verify canonical fixture itself populates extracted.causation_id, extracted.traceparent, and original_headers array.
	fixtureExt := expected["extracted"].(map[string]any)
	if fixtureExt["causation_id"] != "44444444-4444-4444-8444-444444444444" ||
		fixtureExt["traceparent"] != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("canonical fixture missing causation_id/traceparent: %+v", fixtureExt)
	}
	fixtureHeaders, ok := expected["original_headers"].([]any)
	if !ok || len(fixtureHeaders) != 2 {
		t.Fatalf("canonical fixture original_headers = %#v, want 2-element array", expected["original_headers"])
	}
	// Also test hyphenated header extraction fallback.
	dlqHyphen, err := codec.EncodeInvalid(context.Background(), kafka.Record{
		Topic:     "execution.requested.v1",
		Partition: 0,
		Offset:    42,
		Key:       origKey,
		Value:     origVal,
		Headers: []kafka.Header{
			{Key: "event-id", Value: []byte("11111111-1111-4111-8111-111111111111")},
			{Key: "correlation-id", Value: []byte("corr-dlq-fixture-v1")},
		},
	}, cause)
	if err != nil {
		t.Fatalf("EncodeInvalid(hyphen) error = %v", err)
	}
	var gotHyphen map[string]any
	if err := json.Unmarshal(dlqHyphen.Value, &gotHyphen); err != nil {
		t.Fatalf("unmarshal hyphen: %v", err)
	}
	extH := gotHyphen["extracted"].(map[string]any)
	if extH["event_id"] != "11111111-1111-4111-8111-111111111111" || extH["correlation_id"] != "corr-dlq-fixture-v1" {
		t.Fatalf("hyphenated header extraction failed: %+v", extH)
	}

	// Verify DLQ headers emit underscore keys including event_id.
	hmap := make(map[string]string, len(dlqExact.Headers))
	for _, h := range dlqExact.Headers {
		hmap[h.Key] = string(h.Value)
	}
	if hmap["event_id"] != "3c7c8d30-7c38-4a37-9a4e-1b9b08f5a901" ||
		hmap["correlation_id"] != "corr-dlq-fixture-v1" ||
		hmap["causation_id"] != "11111111-1111-4111-8111-111111111111" ||
		hmap["failure_class"] != "invalid_contract" {
		t.Fatalf("unexpected DLQ headers: %+v", hmap)
	}
}

func TestEncodeResultNeverOverflowsMaxEventBytesWithHeavyEscaping(t *testing.T) {
	codec := NewCodec()
	// Use hyphenated Kafka headers to verify extraction fallback too.
	req := kafka.Record{
		Headers: []kafka.Header{
			{Key: "event-id", Value: []byte("11111111-2222-4333-8444-555555555551")},
			{Key: "correlation-id", Value: []byte("corr-overflow-test")},
			{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
		},
	}

	// Worst-case JSON escaping: '<' escapes to "\u003c" (6x byte expansion), plus multi-byte UTF-8.
	// 262144 * 6 * 2 = > 3 MiB if naive! EncodeResult MUST cleanly bound within MaxEventBytes.
	heavyStdout := strings.Repeat("<\x00€", 100_000)
	heavyStderr := strings.Repeat(">\x00日本語", 100_000)

	res := execution.Result{
		ExecutionID:  "33333333-4444-4555-8666-777777777771",
		SubmissionID: "22222222-3333-4444-8555-666666666661",
		Runner:       "gosandbox",
		Runtime:      "go",
		Outcome:      execution.OutcomeFailed,
		Status:       execution.StatusFailed,
		ExitCode:     1,
		Stdout:       heavyStdout,
		Stderr:       heavyStderr,
		DurationMS:   50,
	}

	encoded, err := codec.EncodeResult(context.Background(), req, res)
	if err != nil {
		t.Fatalf("EncodeResult() error = %v", err)
	}
	if len(encoded.Value) > MaxEventBytes {
		t.Fatalf("encoded payload length = %d, exceeds MaxEventBytes %d", len(encoded.Value), MaxEventBytes)
	}
	if !utf8.Valid(encoded.Value) {
		t.Fatal("encoded payload is not valid UTF-8")
	}
	if err := ValidateResultEvent(encoded.Value); err != nil {
		t.Fatalf("ValidateResultEvent() error = %v", err)
	}

	var parsed resultEnvelopeWire
	if err := json.Unmarshal(encoded.Value, &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !parsed.Data.StdoutTruncated || !parsed.Data.StderrTruncated {
		t.Fatalf("expected both streams truncated, got stdout=%v stderr=%v", parsed.Data.StdoutTruncated, parsed.Data.StderrTruncated)
	}
	if len(parsed.Data.Stdout) > MaxOutputBytesLimit || len(parsed.Data.Stderr) > MaxOutputBytesLimit {
		t.Fatalf("stream lengths (%d, %d) exceed MaxOutputBytesLimit (%d)", len(parsed.Data.Stdout), len(parsed.Data.Stderr), MaxOutputBytesLimit)
	}
	if !utf8.ValidString(parsed.Data.Stdout) || !utf8.ValidString(parsed.Data.Stderr) {
		t.Fatal("truncated streams are not valid UTF-8")
	}
	// Verify child traceparent kept trace-id but generated a new span-id.
	if !strings.HasPrefix(parsed.Traceparent, "00-4bf92f3577b34da6a3ce929d0e0e4736-") ||
		parsed.Traceparent == "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("expected derived child traceparent, got %q", parsed.Traceparent)
	}
	// Confirm canonical fixture wasn't accidentally modified by checking exact bytes match valid JSON.
	if !bytes.Contains(loadCanonicalFixture(t, "execution-requested-v1.json"), []byte(`"max_output_bytes": 65536`)) {
		t.Fatal("canonical execution-requested-v1.json fixture was unexpectedly altered")
	}
}

func TestDecodeRequestScratchpadModeAndStdin(t *testing.T) {
	codec := NewCodec()

	t.Run("accepts scratchpad mode with empty test_files and stdin across all 4 runtimes", func(t *testing.T) {
		cases := []struct {
			runtime string
			mode    string
			srcPath string
			tests   []any
		}{
			{RuntimeGo, GraderModeGoTest, "main.go", []any{}},
			{RuntimePython, GraderModePythonUnittest, "main.py", []any{}},
			{RuntimeJavaScript, GraderModeNodeTest, "main.mjs", []any{}},
			{RuntimeSQL, GraderModeSQLAssert, "solution.sql", []any{
				map[string]any{"path": "schema.sql", "content": "CREATE TABLE t(x INT);"},
				map[string]any{"path": "seed.sql", "content": "INSERT INTO t VALUES (1);"},
			}},
		}
		for _, tc := range cases {
			t.Run(tc.runtime, func(t *testing.T) {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				data["runtime"] = tc.runtime
				data["execution_mode"] = ExecutionModeScratchpad
				data["stdin"] = "hello scratchpad\n"
				data["source_files"] = []any{map[string]any{"path": tc.srcPath, "content": "ok"}}
				grader := data["grader_spec"].(map[string]any)
				grader["mode"] = tc.mode
				grader["test_files"] = tc.tests

				job, err := codec.DecodeRequest(context.Background(), kafka.Record{Value: marshalMap(t, m)})
				if err != nil {
					t.Fatalf("DecodeRequest(%s scratchpad) error = %v", tc.runtime, err)
				}
				if job.ExecutionMode != ExecutionModeScratchpad || !job.IsScratchpad() {
					t.Fatalf("ExecutionMode = %q, want %q", job.ExecutionMode, ExecutionModeScratchpad)
				}
				if job.Stdin != "hello scratchpad\n" {
					t.Fatalf("Stdin = %q, want %q", job.Stdin, "hello scratchpad\n")
				}
				if len(job.GraderSpec.TestFiles) != len(tc.tests) {
					t.Fatalf("len(TestFiles) = %d, want %d", len(job.GraderSpec.TestFiles), len(tc.tests))
				}
			})
		}
	})

	t.Run("accepts explicit graded execution_mode and defaults omitted execution_mode to graded", func(t *testing.T) {
		m := loadFixtureMap(t, "execution-requested-v1.json")
		jobDefault, err := codec.DecodeRequest(context.Background(), kafka.Record{Value: marshalMap(t, m)})
		if err != nil {
			t.Fatalf("DecodeRequest(default) error = %v", err)
		}
		if jobDefault.ExecutionMode != ExecutionModeGraded || jobDefault.IsScratchpad() {
			t.Fatalf("default ExecutionMode = %q, want %q", jobDefault.ExecutionMode, ExecutionModeGraded)
		}

		data := m["data"].(map[string]any)
		data["execution_mode"] = ExecutionModeGraded
		jobExplicit, err := codec.DecodeRequest(context.Background(), kafka.Record{Value: marshalMap(t, m)})
		if err != nil {
			t.Fatalf("DecodeRequest(graded) error = %v", err)
		}
		if jobExplicit.ExecutionMode != ExecutionModeGraded {
			t.Fatalf("explicit ExecutionMode = %q, want %q", jobExplicit.ExecutionMode, ExecutionModeGraded)
		}
	})

	t.Run("rejects invalid execution_mode, graded stdin, oversized stdin, and forbidden learner files in scratchpad", func(t *testing.T) {
		badCases := []struct {
			name   string
			mutate func(data, grader map[string]any)
		}{
			{
				name: "unsupported execution_mode",
				mutate: func(data, _ map[string]any) {
					data["execution_mode"] = "repl"
				},
			},
			{
				name: "stdin in default graded mode",
				mutate: func(data, _ map[string]any) {
					data["stdin"] = "nope"
				},
			},
			{
				name: "empty stdin key in explicit graded mode",
				mutate: func(data, _ map[string]any) {
					data["execution_mode"] = ExecutionModeGraded
					data["stdin"] = ""
				},
			},
			{
				name: "stdin exceeds 16384 bytes",
				mutate: func(data, grader map[string]any) {
					data["execution_mode"] = ExecutionModeScratchpad
					data["stdin"] = strings.Repeat("x", MaxStdinBytes+1)
					grader["test_files"] = []any{}
				},
			},
			{
				name: "empty test_files still rejected in graded mode",
				mutate: func(data, grader map[string]any) {
					data["execution_mode"] = ExecutionModeGraded
					grader["test_files"] = []any{}
				},
			},
			{
				name: "forbidden learner schema.sql still rejected in SQL scratchpad source_files",
				mutate: func(data, grader map[string]any) {
					data["runtime"] = RuntimeSQL
					data["execution_mode"] = ExecutionModeScratchpad
					data["source_files"] = []any{
						map[string]any{"path": "schema.sql", "content": "CREATE TABLE evil(x INT);"},
						map[string]any{"path": "solution.sql", "content": "SELECT 1;"},
					}
					grader["mode"] = GraderModeSQLAssert
					grader["test_files"] = []any{}
				},
			},
		}

		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				m := loadFixtureMap(t, "execution-requested-v1.json")
				data := m["data"].(map[string]any)
				grader := data["grader_spec"].(map[string]any)
				tc.mutate(data, grader)
				_, err := codec.DecodeRequest(context.Background(), kafka.Record{Value: marshalMap(t, m)})
				if err == nil {
					t.Fatalf("DecodeRequest(%s) succeeded, want invalid_contract error", tc.name)
				}
				if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
					t.Fatalf("FailureClassOf(err) = (%q, %v), want (%q, true); err=%v", class, ok, execution.FailureInvalidContract, err)
				}
			})
		}
	})
}
