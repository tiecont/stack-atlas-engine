package execution

import (
	"context"
	"fmt"
	"path"
	"strings"
	"unicode/utf8"
)

// Supported execution runtimes and grader modes (Execution Contract V1.1).
const (
	RuntimeGo         = "go"
	RuntimePython     = "python"
	RuntimeJavaScript = "javascript"
	RuntimeSQL        = "sql"

	GraderModeGoTest         = "go_test"
	GraderModePythonUnittest = "python_unittest"
	GraderModeNodeTest       = "node_test"
	GraderModeSQLAssert      = "sql_assert"

	ExecutionModeGraded     = "graded"
	ExecutionModeScratchpad = "scratchpad"

	MaxStdinBytes = 16 << 10 // 16,384 UTF-8 bytes (scratchpad-only)
)

// ValidExecutionMode reports whether mode is empty (defaults to graded) or a
// supported execution mode ("graded" | "scratchpad").
func ValidExecutionMode(mode string) bool {
	return mode == "" || mode == ExecutionModeGraded || mode == ExecutionModeScratchpad
}

// ValidRuntimeModePair reports whether (runtime, mode) is an allowed
// Execution Contract V1.1 runtime/grader pairing.
func ValidRuntimeModePair(runtime, mode string) bool {
	switch runtime {
	case RuntimeGo:
		return mode == GraderModeGoTest
	case RuntimePython:
		return mode == GraderModePythonUnittest
	case RuntimeJavaScript:
		return mode == GraderModeNodeTest
	case RuntimeSQL:
		return mode == GraderModeSQLAssert
	default:
		return false
	}
}

// IsForbiddenLearnerTestFile reports whether a learner source file path uses a
// grader/test/fixture filename pattern that could tamper with test discovery,
// database initialization, or grading across Go, Python, JavaScript, and SQL.
func IsForbiddenLearnerTestFile(filePath string) bool {
	base := path.Base(strings.ReplaceAll(filePath, "\\", "/"))
	lower := strings.ToLower(base)
	switch {
	case strings.HasSuffix(lower, "_test.go"):
		return true
	case strings.HasPrefix(lower, "test_") && strings.HasSuffix(lower, ".py"):
		return true
	case strings.HasSuffix(lower, "_test.py"):
		return true
	case strings.HasSuffix(lower, ".test.js"),
		strings.HasSuffix(lower, ".spec.js"),
		strings.HasSuffix(lower, ".test.mjs"),
		strings.HasSuffix(lower, ".spec.mjs"),
		strings.HasSuffix(lower, ".test.cjs"),
		strings.HasSuffix(lower, ".spec.cjs"):
		return true
	case lower == "schema.sql",
		lower == "seed.sql",
		lower == "tests.sql",
		lower == "assertions.json":
		return true
	default:
		return false
	}
}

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
	ExecutionMode   string
	Stdin           string
	SourceFiles     []SourceFile
	GraderSpec      GraderSpec
	Limits          Limits
}

// EffectiveExecutionMode returns the normalized execution mode ("graded" when omitted).
func (j Job) EffectiveExecutionMode() string {
	if j.ExecutionMode == "" {
		return ExecutionModeGraded
	}
	return j.ExecutionMode
}

// IsScratchpad reports whether the job runs in ungraded scratchpad mode.
func (j Job) IsScratchpad() bool {
	return j.ExecutionMode == ExecutionModeScratchpad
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
	if !ValidExecutionMode(j.ExecutionMode) {
		return fmt.Errorf("unsupported execution_mode %q", j.ExecutionMode)
	}
	if j.Stdin != "" {
		if !j.IsScratchpad() {
			return fmt.Errorf("stdin is only allowed when execution_mode is %q", ExecutionModeScratchpad)
		}
		if !utf8.ValidString(j.Stdin) {
			return fmt.Errorf("stdin must be valid UTF-8")
		}
		if len(j.Stdin) > MaxStdinBytes {
			return fmt.Errorf("stdin exceeds %d UTF-8 bytes", MaxStdinBytes)
		}
	}
	if len(j.SourceFiles) > 0 || len(j.GraderSpec.TestFiles) > 0 || j.GraderSpec.Mode != "" || j.GraderSpec.EntryPackage != "" {
		if j.GraderSpec.Mode != "" && !ValidRuntimeModePair(j.Runtime, j.GraderSpec.Mode) {
			return fmt.Errorf("invalid runtime/mode pair (%q, %q)", j.Runtime, j.GraderSpec.Mode)
		}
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
		if IsForbiddenLearnerTestFile(f.Path) {
			return fmt.Errorf("source file path %q matches forbidden test filename pattern", f.Path)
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

func validateDomainFilePath(p string) error {
	if !utf8.ValidString(p) {
		return fmt.Errorf("path must be valid UTF-8")
	}
	if p == "" || strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("path must be a non-empty relative path")
	}
	if strings.ContainsAny(p, "\\:\x00") {
		return fmt.Errorf("path contains forbidden character")
	}
	for _, seg := range strings.Split(p, "/") {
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
