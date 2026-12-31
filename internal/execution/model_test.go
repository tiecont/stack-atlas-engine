package execution

import (
	"context"
	"strings"
	"testing"
)

func TestJobValidate(t *testing.T) {
	tests := []struct {
		name    string
		job     Job
		wantErr bool
	}{
		{
			name: "valid",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "go",
			},
		},
		{name: "missing execution ID", job: Job{SubmissionID: "sub-1", Runtime: "go"}, wantErr: true},
		{name: "blank submission ID", job: Job{ExecutionID: "exec-1", SubmissionID: "  ", Runtime: "go"}, wantErr: true},
		{name: "missing runtime", job: Job{ExecutionID: "exec-1", SubmissionID: "sub-1"}, wantErr: true},
		{
			name: "valid job with files and limits",
			job: Job{
				ExecutionID:     "exec-1",
				SubmissionID:    "sub-1",
				ExerciseID:      "go-two-sum",
				ExerciseVersion: "1.0.0",
				Runtime:         "go",
				SourceFiles:     []SourceFile{{Path: "solution.go", Content: "package exercise"}},
				GraderSpec:      GraderSpec{Mode: "go_test", EntryPackage: ".", TestFiles: []SourceFile{{Path: "solution_test.go", Content: "package exercise"}}},
				Limits:          Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 65536},
			},
		},
		{
			name: "colliding source and test path",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "go",
				SourceFiles:  []SourceFile{{Path: "solution.go"}},
				GraderSpec:   GraderSpec{Mode: "go_test", EntryPackage: ".", TestFiles: []SourceFile{{Path: "solution.go"}}},
			},
			wantErr: true,
		},
		{
			name: "path traversal in source file",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "go",
				SourceFiles:  []SourceFile{{Path: "../secret.go"}},
			},
			wantErr: true,
		},
		{
			name: "partial zero limits",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "go",
				Limits:       Limits{TimeoutMS: 5000},
			},
			wantErr: true,
		},
		{
			name: "forbidden learner go test file",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "go",
				SourceFiles:  []SourceFile{{Path: "evil_test.go", Content: "package ex"}},
			},
			wantErr: true,
		},
		{
			name: "forbidden learner python test file",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "python",
				SourceFiles:  []SourceFile{{Path: "pkg/test_hack.py", Content: "pass"}},
			},
			wantErr: true,
		},
		{
			name: "forbidden learner js spec file",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "javascript",
				SourceFiles:  []SourceFile{{Path: "hack.spec.js", Content: ""}},
			},
			wantErr: true,
		},
		{
			name: "forbidden learner cjs test file",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "javascript",
				SourceFiles:  []SourceFile{{Path: "hack.test.cjs", Content: ""}},
			},
			wantErr: true,
		},
		{
			name: "forbidden learner sql seed file",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "sql",
				SourceFiles:  []SourceFile{{Path: "seed.sql", Content: "INSERT INTO t VALUES (1);"}},
			},
			wantErr: true,
		},
		{
			name: "forbidden learner sql assertions.json",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "sql",
				SourceFiles:  []SourceFile{{Path: "assertions.json", Content: "{}"}},
			},
			wantErr: true,
		},
		{
			name: "mismatched runtime and grader mode",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "python",
				GraderSpec:   GraderSpec{Mode: "go_test"},
			},
			wantErr: true,
		},
		{
			name: "valid python runtime and mode",
			job: Job{
				ExecutionID:  "exec-1",
				SubmissionID: "sub-1",
				Runtime:      "python",
				SourceFiles:  []SourceFile{{Path: "solution.py", Content: "def f(): return 1"}},
				GraderSpec:   GraderSpec{Mode: "python_unittest", EntryPackage: ".", TestFiles: []SourceFile{{Path: "test_solution.py", Content: ""}}},
			},
		},
		{
			name: "valid scratchpad mode with stdin and empty test_files",
			job: Job{
				ExecutionID:   "exec-sp-1",
				SubmissionID:  "sub-sp-1",
				Runtime:       RuntimeGo,
				ExecutionMode: ExecutionModeScratchpad,
				Stdin:         "hello\nworld\n",
				SourceFiles:   []SourceFile{{Path: "main.go", Content: "package main\nfunc main(){}\n"}},
				GraderSpec:    GraderSpec{Mode: GraderModeGoTest, EntryPackage: ".", TestFiles: nil},
			},
		},
		{
			name: "unsupported execution_mode rejected",
			job: Job{
				ExecutionID:   "exec-sp-bad",
				SubmissionID:  "sub-sp-bad",
				Runtime:       RuntimeGo,
				ExecutionMode: "interactive",
			},
			wantErr: true,
		},
		{
			name: "stdin rejected in graded mode",
			job: Job{
				ExecutionID:   "exec-stdin-graded",
				SubmissionID:  "sub-stdin-graded",
				Runtime:       RuntimePython,
				ExecutionMode: ExecutionModeGraded,
				Stdin:         "abc",
			},
			wantErr: true,
		},
		{
			name: "stdin rejected when execution_mode omitted",
			job: Job{
				ExecutionID:  "exec-stdin-default",
				SubmissionID: "sub-stdin-default",
				Runtime:      RuntimePython,
				Stdin:        "abc",
			},
			wantErr: true,
		},
		{
			name: "stdin exceeding 16384 bytes rejected",
			job: Job{
				ExecutionID:   "exec-stdin-big",
				SubmissionID:  "sub-stdin-big",
				Runtime:       RuntimePython,
				ExecutionMode: ExecutionModeScratchpad,
				Stdin:         strings.Repeat("a", MaxStdinBytes+1),
			},
			wantErr: true,
		},
		{
			name: "stdin invalid UTF-8 rejected",
			job: Job{
				ExecutionID:   "exec-stdin-utf8",
				SubmissionID:  "sub-stdin-utf8",
				Runtime:       RuntimePython,
				ExecutionMode: ExecutionModeScratchpad,
				Stdin:         string([]byte{0xff, 0xfe}),
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.job.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestResultValidate(t *testing.T) {
	base := Result{
		ExecutionID:  "exec-1",
		SubmissionID: "sub-1",
		Runner:       "go",
		Runtime:      "go1.23",
		Outcome:      OutcomeSucceeded,
	}
	tests := []struct {
		name    string
		result  Result
		wantErr bool
	}{
		{name: "valid success", result: base},
		{name: "valid learner failure", result: func() Result { r := base; r.Outcome = OutcomeFailed; return r }()},
		{name: "missing execution ID", result: func() Result { r := base; r.ExecutionID = ""; return r }(), wantErr: true},
		{name: "missing runner", result: func() Result { r := base; r.Runner = ""; return r }(), wantErr: true},
		{name: "unknown outcome", result: func() Result { r := base; r.Outcome = "retry"; return r }(), wantErr: true},
		{name: "valid status passed", result: func() Result { r := base; r.Status = StatusPassed; return r }()},
		{name: "valid status compile error", result: func() Result { r := base; r.Outcome = OutcomeFailed; r.Status = StatusCompileError; return r }()},
		{name: "inconsistent status and outcome", result: func() Result { r := base; r.Outcome = OutcomeFailed; r.Status = StatusPassed; return r }(), wantErr: true},
		{name: "unsupported status", result: func() Result { r := base; r.Status = "UNKNOWN"; return r }(), wantErr: true},
		{name: "negative duration", result: func() Result { r := base; r.DurationMS = -1; return r }(), wantErr: true},
		{name: "test summary passed plus failed exceeds total", result: func() Result {
			r := base
			r.TestSummary = TestSummary{Total: 1, Passed: 1, Failed: 1}
			return r
		}(), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.result.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

type contractRunner struct{}

func (contractRunner) Run(_ context.Context, job Job) (Result, error) {
	return Result{
		ExecutionID:  job.ExecutionID,
		SubmissionID: job.SubmissionID,
		Runner:       "test",
		Runtime:      job.Runtime,
		Outcome:      OutcomeSucceeded,
	}, nil
}

var _ Runner = contractRunner{}

func TestRunnerContract(t *testing.T) {
	job := Job{ExecutionID: "exec-1", SubmissionID: "sub-1", Runtime: "go"}
	got, err := Runner(contractRunner{}).Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got.ExecutionID != job.ExecutionID || got.SubmissionID != job.SubmissionID {
		t.Fatalf("Run() did not preserve job IDs: %+v", got)
	}
}
