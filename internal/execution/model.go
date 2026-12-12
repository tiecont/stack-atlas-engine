package execution

import (
	"context"
	"fmt"
	"strings"
)

// SourceFile represents a named UTF-8 file in a job workspace or test suite.
type SourceFile struct {
	Path    string
	Content string
}

// GraderSpec describes how the runner invokes grading for a job.
type GraderSpec struct {
	Mode         string
	EntryPackage string
	TestFiles    []SourceFile
}

// Limits defines the execution resource and output bounds for a job.
type Limits struct {
	TimeoutMS      int
	MemoryMB       int
	CPUMillicores  int
	PIDsLimit      int
	MaxOutputBytes int
}

// Job contains the stable orchestration fields and bounded execution payload
// needed by a runtime runner.
type Job struct {
	ExecutionID     string
	SubmissionID    string
	ExerciseID      string
	ExerciseVersion string
	Runtime         string
	SourceFiles     []SourceFile
	GraderSpec      GraderSpec
	Limits          Limits
}

func (j Job) Validate() error {
	if strings.TrimSpace(j.ExecutionID) == "" {
		return fmt.Errorf("execution ID is required")
	}
	if strings.TrimSpace(j.SubmissionID) == "" {
		return fmt.Errorf("submission ID is required")
	}
	if strings.TrimSpace(j.Runtime) == "" {
		return fmt.Errorf("runtime is required")
	}
	if len(j.SourceFiles) > 0 || len(j.GraderSpec.TestFiles) > 0 || j.GraderSpec.Mode != "" || j.GraderSpec.EntryPackage != "" {
		if err := validateJobFiles(j.SourceFiles, j.GraderSpec.TestFiles); err != nil {
			return err
		}
	}
	if err := validateJobLimits(j.Limits); err != nil {
		return err
	}
	return nil
}

func validateJobFiles(sourceFiles, testFiles []SourceFile) error {
	seenSource := make(map[string]struct{}, len(sourceFiles))
	for _, f := range sourceFiles {
		if err := validateDomainFilePath(f.Path); err != nil {
			return fmt.Errorf("invalid source file path %q: %w", f.Path, err)
		}
		if _, exists := seenSource[f.Path]; exists {
			return fmt.Errorf("duplicate source file path %q", f.Path)
		}
		seenSource[f.Path] = struct{}{}
	}

	seenTest := make(map[string]struct{}, len(testFiles))
	for _, f := range testFiles {
		if err := validateDomainFilePath(f.Path); err != nil {
			return fmt.Errorf("invalid test file path %q: %w", f.Path, err)
		}
		if _, exists := seenTest[f.Path]; exists {
			return fmt.Errorf("duplicate test file path %q", f.Path)
		}
		if _, collides := seenSource[f.Path]; collides {
			return fmt.Errorf("test file path %q collides with source file", f.Path)
		}
		seenTest[f.Path] = struct{}{}
	}
	return nil
}

func validateDomainFilePath(path string) error {
	if path == "" || strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") {
		return fmt.Errorf("path must be a non-empty relative path")
	}
	if strings.ContainsAny(path, "\\:\x00") {
		return fmt.Errorf("path contains forbidden character")
	}
	for _, seg := range strings.Split(path, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("path contains forbidden segment %q", seg)
		}
	}
	return nil
}

func validateJobLimits(limits Limits) error {
	if limits == (Limits{}) {
		return nil
	}
	if limits.TimeoutMS <= 0 || limits.MemoryMB <= 0 || limits.CPUMillicores <= 0 || limits.PIDsLimit <= 0 || limits.MaxOutputBytes <= 0 {
		return fmt.Errorf("all resource limits must be positive when configured")
	}
	return nil
}

type Outcome string

const (
	// OutcomeSucceeded means execution and learner checks passed.
	OutcomeSucceeded Outcome = "succeeded"
	// OutcomeFailed is a deterministic learner failure such as a compile or test failure.
	OutcomeFailed Outcome = "failed"
)

// Status represents the fine-grained terminal execution status.
type Status string

const (
	StatusUnspecified  Status = ""
	StatusPassed       Status = "PASSED"
	StatusFailed       Status = "FAILED"
	StatusCompileError Status = "COMPILE_ERROR"
	StatusRuntimeError Status = "RUNTIME_ERROR"
	StatusTimeout      Status = "TIMEOUT"
	StatusSystemError  Status = "SYSTEM_ERROR"
)

// TestSummary reports counts from test execution.
type TestSummary struct {
	Total  int
	Passed int
	Failed int
}

// Result describes the normalized learner outcome. Platform failures are
// returned as errors and classified separately.
type Result struct {
	ExecutionID     string
	SubmissionID    string
	Runner          string
	Runtime         string
	Outcome         Outcome
	Status          Status
	ExitCode        int
	Stdout          string
	Stderr          string
	StdoutTruncated bool
	StderrTruncated bool
	DurationMS      int64
	TestSummary     TestSummary
}

func (r Result) Validate() error {
	if strings.TrimSpace(r.ExecutionID) == "" {
		return fmt.Errorf("execution ID is required")
	}
	if strings.TrimSpace(r.SubmissionID) == "" {
		return fmt.Errorf("submission ID is required")
	}
	if strings.TrimSpace(r.Runner) == "" {
		return fmt.Errorf("runner is required")
	}
	if strings.TrimSpace(r.Runtime) == "" {
		return fmt.Errorf("runtime is required")
	}
	switch r.Outcome {
	case OutcomeSucceeded, OutcomeFailed:
	default:
		return fmt.Errorf("unsupported outcome %q", r.Outcome)
	}
	switch r.Status {
	case StatusUnspecified:
	case StatusPassed:
		if r.Outcome == OutcomeFailed {
			return fmt.Errorf("status %q is inconsistent with outcome %q", r.Status, r.Outcome)
		}
	case StatusFailed, StatusCompileError, StatusRuntimeError, StatusTimeout, StatusSystemError:
		if r.Outcome == OutcomeSucceeded {
			return fmt.Errorf("status %q is inconsistent with outcome %q", r.Status, r.Outcome)
		}
	default:
		return fmt.Errorf("unsupported status %q", r.Status)
	}
	if r.DurationMS < 0 {
		return fmt.Errorf("duration_ms must be non-negative")
	}
	if r.TestSummary.Total < 0 || r.TestSummary.Passed < 0 || r.TestSummary.Failed < 0 {
		return fmt.Errorf("test summary counts must be non-negative")
	}
	if r.TestSummary.Passed+r.TestSummary.Failed > r.TestSummary.Total {
		return fmt.Errorf("test summary passed + failed exceeds total")
	}
	return nil
}

// Runner executes a validated job for its selected runtime.
type Runner interface {
	Run(ctx context.Context, job Job) (Result, error)
}
