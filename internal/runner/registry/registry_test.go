package registry

import (
	"context"
	"testing"

	"stack-atlas-engine/internal/execution"
)

type stubRunner struct {
	name string
}

func (s stubRunner) Run(_ context.Context, job execution.Job) (execution.Result, error) {
	return execution.Result{
		ExecutionID:  job.ExecutionID,
		SubmissionID: job.SubmissionID,
		Runner:       s.name,
		Runtime:      job.Runtime,
		Outcome:      execution.OutcomeSucceeded,
		Status:       execution.StatusPassed,
		TestSummary:  execution.TestSummary{Total: 1, Passed: 1, Failed: 0},
	}, nil
}

func TestRegistryDispatchesByRuntimeAndRejectsUnknown(t *testing.T) {
	reg, err := New(map[string]execution.Runner{
		execution.RuntimeGo:         stubRunner{name: "go-stub"},
		execution.RuntimePython:     stubRunner{name: "py-stub"},
		execution.RuntimeJavaScript: stubRunner{name: "js-stub"},
		execution.RuntimeSQL:        stubRunner{name: "sql-stub"},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	for rt, wantRunner := range map[string]string{
		execution.RuntimeGo:         "go-stub",
		execution.RuntimePython:     "py-stub",
		execution.RuntimeJavaScript: "js-stub",
		execution.RuntimeSQL:        "sql-stub",
	} {
		res, runErr := reg.Run(context.Background(), execution.Job{
			ExecutionID:  "e-1",
			SubmissionID: "s-1",
			Runtime:      rt,
		})
		if runErr != nil {
			t.Fatalf("Run(%s) error = %v", rt, runErr)
		}
		if res.Runner != wantRunner {
			t.Errorf("Run(%s) runner = %q, want %q", rt, res.Runner, wantRunner)
		}
	}

	_, err = reg.Run(context.Background(), execution.Job{
		ExecutionID:  "e-2",
		SubmissionID: "s-2",
		Runtime:      "ruby",
	})
	if err == nil {
		t.Fatal("expected unsupported runtime to fail")
	}
	if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
		t.Fatalf("failure class = (%q, %v), want invalid_contract", class, ok)
	}
}

func TestNewDefaultRegistersAllFourRuntimes(t *testing.T) {
	reg := NewDefault(DefaultConfig{AllowHostProcessFallback: true})
	defer func() { _ = reg.Close() }()

	got := reg.Runtimes()
	want := []string{"go", "javascript", "python", "sql"}
	if len(got) != len(want) {
		t.Fatalf("Runtimes() = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Runtimes()[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}
