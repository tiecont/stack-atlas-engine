package gosandbox

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/runner/isolation"
)

var _ execution.Runner = (*Runner)(nil)

func TestValidateJobForGoRejectsHostileInputs(t *testing.T) {
	base := execution.Job{
		ExecutionID:  "exec-1",
		SubmissionID: "sub-1",
		Runtime:      "go",
		SourceFiles:  []execution.SourceFile{{Path: "solution.go", Content: "package ex"}},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles:    []execution.SourceFile{{Path: "solution_test.go", Content: "package ex"}},
		},
	}

	cases := []struct {
		name   string
		mutate func(execution.Job) execution.Job
	}{
		{
			name: "unsupported runtime",
			mutate: func(j execution.Job) execution.Job {
				j.Runtime = "python"
				return j
			},
		},
		{
			name: "unsupported grader mode",
			mutate: func(j execution.Job) execution.Job {
				j.GraderSpec.Mode = "shell"
				return j
			},
		},
		{
			name: "learner test filename in source files",
			mutate: func(j execution.Job) execution.Job {
				j.SourceFiles = []execution.SourceFile{{Path: "hijack_test.go", Content: "package ex"}}
				return j
			},
		},
		{
			name: "go:embed directive in learner source",
			mutate: func(j execution.Job) execution.Job {
				j.SourceFiles = []execution.SourceFile{{Path: "solution.go", Content: "package ex\nimport _ \"embed\"\n//go:embed *_test.go\nvar leak string\n"}}
				return j
			},
		},
		{
			name: "go:linkname directive in learner source",
			mutate: func(j execution.Job) execution.Job {
				j.SourceFiles = []execution.SourceFile{{Path: "solution.go", Content: "package ex\n//go:linkname x runtime.exit\n"}}
				return j
			},
		},
		{
			name: "go:cgo directive in learner source",
			mutate: func(j execution.Job) execution.Job {
				j.SourceFiles = []execution.SourceFile{{Path: "solution.go", Content: "package ex\n//go:cgo_ldflag -evil\n"}}
				return j
			},
		},
		{
			name: "replace directive in learner go.mod",
			mutate: func(j execution.Job) execution.Job {
				j.SourceFiles = []execution.SourceFile{{Path: "go.mod", Content: "module ex\ngo 1.22\nreplace evil => /etc\n"}}
				return j
			},
		},
		{
			name: "path traversal in source",
			mutate: func(j execution.Job) execution.Job {
				j.SourceFiles = []execution.SourceFile{{Path: "a/../../escape.go", Content: "x"}}
				return j
			},
		},
		{
			name: "absolute path in test",
			mutate: func(j execution.Job) execution.Job {
				j.GraderSpec.TestFiles = []execution.SourceFile{{Path: "/etc/passwd", Content: "x"}}
				return j
			},
		},
		{
			name: "nul byte in path",
			mutate: func(j execution.Job) execution.Job {
				j.SourceFiles = []execution.SourceFile{{Path: "bad\x00.go", Content: "x"}}
				return j
			},
		},
		{
			name: "entry package flag injection",
			mutate: func(j execution.Job) execution.Job {
				j.GraderSpec.EntryPackage = "-exec=sh"
				return j
			},
		},
		{
			name: "entry package traversal",
			mutate: func(j execution.Job) execution.Job {
				j.GraderSpec.EntryPackage = "../other"
				return j
			},
		},
		{
			name: "entry package empty segment",
			mutate: func(j execution.Job) execution.Job {
				j.GraderSpec.EntryPackage = "a//b"
				return j
			},
		},
		{
			name: "entry package whitespace injection",
			mutate: func(j execution.Job) execution.Job {
				j.GraderSpec.EntryPackage = ". -v"
				return j
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := validateJobForGo(tc.mutate(base))
			if err == nil {
				t.Fatal("validateJobForGo() succeeded, want error")
			}
			class, ok := execution.FailureClassOf(err)
			if !ok || class != execution.FailureInvalidContract {
				t.Fatalf("failure class = (%q, %v), want %q", class, ok, execution.FailureInvalidContract)
			}
		})
	}
}

func TestWriteWorkspaceFileRejectsSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(workDir, "escape")); err != nil {
		t.Fatal(err)
	}

	err := isolation.WriteWorkspaceFile(workDir, "escape/pwn.go", "package pwn")
	if err == nil {
		t.Fatal("WriteWorkspaceFile() allowed writing through symlink")
	}
	class, ok := execution.FailureClassOf(err)
	if !ok || class != execution.FailureInvalidContract {
		t.Fatalf("failure class = (%q, %v), want %q", class, ok, execution.FailureInvalidContract)
	}
	if _, statErr := os.Stat(filepath.Join(outside, "pwn.go")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no file outside workspace, got stat err = %v", statErr)
	}
}

func TestResolveEntryPackageRejectsStdlibOrMissingDir(t *testing.T) {
	workDir := t.TempDir()
	if _, _, err := resolveEntryPackage(workDir, "net/http"); err == nil {
		t.Fatal("resolveEntryPackage() allowed non-workspace stdlib package")
	}
	if pkg, dir, err := resolveEntryPackage(workDir, "."); err != nil || pkg != "." || dir != workDir {
		t.Fatalf("resolveEntryPackage(.) = (%q, %q, %v), want (\".\", %q, nil)", pkg, dir, err, workDir)
	}
}

func TestSanitizedGoEnvStripsHostSecrets(t *testing.T) {
	t.Setenv("AWS_SECRET_ACCESS_KEY", "super-secret-aws-key")
	t.Setenv("DATABASE_URL", "postgres://user:pass@db:5432/prod")
	t.Setenv("GITHUB_TOKEN", "ghp_secret")

	env := sanitizedGoEnv("/usr/local/go/bin/go", "/tmp/home", "/tmp/gp", "/tmp/gc", "/tmp/gm", "/tmp/t", 256, 1)
	joined := strings.Join(env, "\n")

	for _, forbidden := range []string{"AWS_SECRET_ACCESS_KEY", "DATABASE_URL", "GITHUB_TOKEN", "super-secret-aws-key"} {
		if strings.Contains(joined, forbidden) {
			t.Errorf("sanitized env leaked %q", forbidden)
		}
	}
	for _, required := range []string{"GOPROXY=off", "GOSUMDB=off", "CGO_ENABLED=0", "GO111MODULE=on", "GOMEMLIMIT=256MiB", "GOMAXPROCS=1"} {
		if !strings.Contains(joined, required) {
			t.Errorf("sanitized env missing %q", required)
		}
	}
}

func TestBoundedUTF8BufferTruncatesSafelyOnRuneBoundary(t *testing.T) {
	buf := isolation.NewBoundedUTF8Buffer(5)
	buf.WriteString("ab€€")
	out, truncated := buf.Result()
	if !truncated {
		t.Fatal("expected truncated = true")
	}
	if len(out) > 5 {
		t.Fatalf("len(out) = %d, want <= 5", len(out))
	}
	if !utf8.ValidString(out) {
		t.Fatalf("output is not valid UTF-8: %q", out)
	}

	buf2 := isolation.NewBoundedUTF8Buffer(4)
	buf2.WriteString("ab€")
	out2, truncated2 := buf2.Result()
	if !truncated2 {
		t.Fatal("expected truncated2 = true")
	}
	if out2 != "ab" || !utf8.ValidString(out2) {
		t.Fatalf("out2 = %q (valid=%v), want %q", out2, utf8.ValidString(out2), "ab")
	}
}

func TestFramedAccumulatorDefeatsSpoofingSkipsAndMissingVerdict(t *testing.T) {
	t.Run("unframed spoofed stdout is ignored", func(t *testing.T) {
		expected := map[string]struct{}{"TestTwoSum": {}}
		acc := newFramedTestAccumulator(4096, expected)
		acc.processFramedLine([]byte(`{"Action":"pass","Test":"TestTwoSum"}` + "\n"))
		acc.processFramedLine([]byte("--- PASS: TestTwoSum (0.00s)\n"))
		acc.processFramedLine([]byte("PASS\n"))

		summary := acc.summary()
		if summary.Total != 0 || summary.Passed != 0 {
			t.Fatalf("spoofed stdout altered summary: %+v", summary)
		}
		outcome, status, diag := classifyStatus(0, false, false, true, acc, summary)
		if outcome != execution.OutcomeFailed || status != execution.StatusFailed {
			t.Fatalf("exit 0 with Total==0 got (%q, %q), want (failed, FAILED)", outcome, status)
		}
		if !strings.Contains(diag, "0 tests executed") {
			t.Errorf("expected diagnostic for 0 tests, got %q", diag)
		}
	})

	t.Run("raw 0x16 spoof without authenticated fd=3 verdict is rejected", func(t *testing.T) {
		expected := map[string]struct{}{"TestTwoSum": {}}
		acc := newFramedTestAccumulator(4096, expected)
		acc.processFramedLine([]byte("\x16--- PASS: TestTwoSum (0.00s)\n"))
		acc.processFramedLine([]byte("\x16PASS\n"))
		outcome, status, diag := classifyStatus(0, false, false, false, acc, acc.summary())
		if outcome != execution.OutcomeFailed || status != execution.StatusFailed {
			t.Fatalf("unverified verdict got (%q, %q), want (failed, FAILED)", outcome, status)
		}
		if !strings.Contains(diag, "nonce-authenticated") {
			t.Errorf("expected nonce verdict diagnostic, got %q", diag)
		}
	})

	t.Run("skipped test rejected (zero skips allowed for PASS)", func(t *testing.T) {
		expected := map[string]struct{}{"TestTwoSum": {}, "TestExtra": {}}
		acc := newFramedTestAccumulator(4096, expected)
		lines := []string{
			"\x16=== RUN   TestTwoSum\n",
			"\x16--- PASS: TestTwoSum (0.00s)\n",
			"\x16=== RUN   TestExtra\n",
			"\x16--- SKIP: TestExtra (0.00s)\n",
			"\x16PASS\n",
		}
		for _, l := range lines {
			acc.processFramedLine([]byte(l))
		}
		summary := acc.summary()
		if summary != (execution.TestSummary{Total: 2, Passed: 1, Failed: 0}) {
			t.Fatalf("summary = %+v", summary)
		}
		outcome, status, diag := classifyStatus(0, false, false, true, acc, summary)
		if outcome != execution.OutcomeFailed || status != execution.StatusFailed {
			t.Fatalf("skipped test got (%q, %q), want (failed, FAILED)", outcome, status)
		}
		if !strings.Contains(diag, "skipped") {
			t.Errorf("expected skipped diagnostic, got %q", diag)
		}
	})

	t.Run("all expected framed tests pass with verified verdict", func(t *testing.T) {
		expected := map[string]struct{}{"TestTwoSum": {}, "TestExtra": {}}
		acc := newFramedTestAccumulator(4096, expected)
		lines := []string{
			"\x16=== RUN   TestTwoSum\n",
			"\x16=== RUN   TestTwoSum/case1\n",
			"\x16--- PASS: TestTwoSum/case1 (0.00s)\n",
			"\x16--- PASS: TestTwoSum (0.00s)\n",
			"\x16=== RUN   TestExtra\n",
			"\x16--- PASS: TestExtra (0.00s)\n",
			"\x16PASS\n",
		}
		for _, l := range lines {
			acc.processFramedLine([]byte(l))
		}
		summary := acc.summary()
		if summary != (execution.TestSummary{Total: 2, Passed: 2, Failed: 0}) {
			t.Fatalf("summary = %+v", summary)
		}
		outcome, status, _ := classifyStatus(0, false, false, true, acc, summary)
		if outcome != execution.OutcomeSucceeded || status != execution.StatusPassed {
			t.Fatalf("got (%q, %q), want (succeeded, PASSED)", outcome, status)
		}
	})

	t.Run("learner printing panic substring in failing test stays FAILED not RUNTIME_ERROR", func(t *testing.T) {
		expected := map[string]struct{}{"TestLog": {}}
		acc := newFramedTestAccumulator(4096, expected)
		acc.processFramedLine([]byte("\x16=== RUN   TestLog\n"))
		acc.processFramedLine([]byte("panic: harmless learner log line\n"))
		acc.processFramedLine([]byte("\x16--- FAIL: TestLog (0.00s)\n"))
		acc.processFramedLine([]byte("\x16FAIL\n"))
		summary := acc.summary()
		outcome, status, _ := classifyStatus(1, false, false, true, acc, summary)
		if outcome != execution.OutcomeFailed || status != execution.StatusFailed {
			t.Fatalf("got (%q, %q), want (failed, FAILED)", outcome, status)
		}
	})

	t.Run("exit code 2 or OS signal classifies as RUNTIME_ERROR", func(t *testing.T) {
		acc := newFramedTestAccumulator(4096, nil)
		summary := acc.summary()
		outcome, status, _ := classifyStatus(2, false, false, false, acc, summary)
		if outcome != execution.OutcomeFailed || status != execution.StatusRuntimeError {
			t.Fatalf("exit 2 got (%q, %q), want (failed, RUNTIME_ERROR)", outcome, status)
		}
		outcome2, status2, _ := classifyStatus(-1, true, false, false, acc, summary)
		if outcome2 != execution.OutcomeFailed || status2 != execution.StatusRuntimeError {
			t.Fatalf("signaled got (%q, %q), want (failed, RUNTIME_ERROR)", outcome2, status2)
		}
	})

	t.Run("compile error and timeout", func(t *testing.T) {
		acc := newTestRunAccumulator(4096)
		acc.processLine([]byte(`{"Action":"build-output","Output":"./sol.go:2:1: syntax error\n"}`))
		acc.processLine([]byte(`{"Action":"build-fail"}`))
		outcome, status, _ := classifyStatus(1, false, false, false, acc, acc.summary())
		if outcome != execution.OutcomeFailed || status != execution.StatusCompileError {
			t.Fatalf("got (%q, %q), want (failed, COMPILE_ERROR)", outcome, status)
		}
		outcomeT, statusT, _ := classifyStatus(-1, true, true, false, acc, acc.summary())
		if outcomeT != execution.OutcomeFailed || statusT != execution.StatusTimeout {
			t.Fatalf("got (%q, %q), want (failed, TIMEOUT)", outcomeT, statusT)
		}
	})
}

func TestRunnerFailsClosedWhenNamespacesUnavailableAndFallbackDisabled(t *testing.T) {
	r := New(WithAllowHostProcessFallback(false))
	r.probeOnce.Do(func() {
		r.nsSupported = false
		r.nsProbeErr = errors.New("operation not permitted")
	})

	job := execution.Job{
		ExecutionID:  "exec-1",
		SubmissionID: "sub-1",
		Runtime:      "go",
		SourceFiles:  []execution.SourceFile{{Path: "go.mod", Content: "module ex\ngo 1.22\n"}},
		GraderSpec:   execution.GraderSpec{Mode: "go_test", EntryPackage: ".", TestFiles: []execution.SourceFile{{Path: "a_test.go", Content: "package ex"}}},
		Limits:       execution.Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 4096},
	}

	_, err := r.Run(context.Background(), job)
	if err == nil {
		t.Fatal("expected Runner.Run to fail closed when namespaces unavailable")
	}
	class, ok := execution.FailureClassOf(err)
	if !ok || class != execution.FailurePermanentPlatform {
		t.Fatalf("failure class = (%q, %v), want %q", class, ok, execution.FailurePermanentPlatform)
	}
}

func TestAsyncStdlibWarmupGatesReadyz(t *testing.T) {
	t.Run("pre-populated stdlibCacheDir is immediately ready", func(t *testing.T) {
		cacheDir := t.TempDir()
		r := New(WithStdlibCacheDir(cacheDir), WithAllowHostProcessFallback(true))
		defer func() { _ = r.Close() }()

		r.StartWarmup(context.Background())
		if got := r.WarmupStatus(); got != "ready" {
			t.Fatalf("WarmupStatus() = %q, want ready", got)
		}
		if err := r.ReadyStdlibCache(context.Background()); err != nil {
			t.Fatalf("ReadyStdlibCache() error = %v, want nil", err)
		}
		if err := r.Ready(context.Background()); err != nil {
			t.Fatalf("Ready() error = %v, want nil", err)
		}
	})

	t.Run("async warmup gates ReadyStdlibCache and Ready until complete", func(t *testing.T) {
		gate := make(chan struct{})
		started := make(chan struct{})
		cacheDir := t.TempDir()
		r := New(
			WithAllowHostProcessFallback(true),
			withWarmupFunc(func(ctx context.Context) (string, error) {
				close(started)
				select {
				case <-gate:
					return cacheDir, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}),
		)
		defer func() { _ = r.Close() }()

		// Before StartWarmup, stdlib cache is not ready yet.
		if err := r.ReadyStdlibCache(context.Background()); err == nil || !strings.Contains(err.Error(), "go stdlib cache warming") {
			t.Fatalf("ReadyStdlibCache() before warmup = %v, want 'go stdlib cache warming'", err)
		}

		r.StartWarmup(context.Background())
		<-started

		if got := r.WarmupStatus(); got != "warming" {
			t.Fatalf("WarmupStatus() = %q, want warming", got)
		}
		if err := r.ReadyStdlibCache(context.Background()); err == nil || !strings.Contains(err.Error(), "go stdlib cache warming") {
			t.Fatalf("ReadyStdlibCache() while warming = %v, want 'go stdlib cache warming'", err)
		}
		if err := r.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), "go stdlib cache warming") {
			t.Fatalf("Ready() while warming = %v, want 'go stdlib cache warming'", err)
		}

		close(gate)
		deadline := time.Now().Add(2 * time.Second)
		for r.WarmupStatus() != "ready" && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if got := r.WarmupStatus(); got != "ready" {
			t.Fatalf("WarmupStatus() after release = %q, want ready", got)
		}
		if err := r.ReadyStdlibCache(context.Background()); err != nil {
			t.Fatalf("ReadyStdlibCache() after warmup = %v, want nil", err)
		}
		if err := r.Ready(context.Background()); err != nil {
			t.Fatalf("Ready() after warmup = %v, want nil", err)
		}
	})

	t.Run("failed warmup transitions to failed state and reports error", func(t *testing.T) {
		r := New(
			WithAllowHostProcessFallback(true),
			withWarmupFunc(func(context.Context) (string, error) {
				return "", errors.New("disk full")
			}),
		)
		defer func() { _ = r.Close() }()

		r.StartWarmup(context.Background())
		deadline := time.Now().Add(2 * time.Second)
		for r.WarmupStatus() != "failed" && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if got := r.WarmupStatus(); got != "failed" {
			t.Fatalf("WarmupStatus() = %q, want failed", got)
		}
		if err := r.ReadyStdlibCache(context.Background()); err == nil || !strings.Contains(err.Error(), "disk full") {
			t.Fatalf("ReadyStdlibCache() = %v, want error containing 'disk full'", err)
		}
	})

	t.Run("Close cancels in-flight warmup cleanly without race", func(t *testing.T) {
		started := make(chan struct{})
		r := New(
			WithAllowHostProcessFallback(true),
			withWarmupFunc(func(ctx context.Context) (string, error) {
				close(started)
				<-ctx.Done()
				return "", ctx.Err()
			}),
		)
		r.StartWarmup(context.Background())
		<-started
		if err := r.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})

	t.Run("P2-1: Close before or concurrent with StartWarmup never spawns leaked goroutines", func(t *testing.T) {
		called := make(chan struct{}, 1)
		r := New(
			WithTempDirRoot(t.TempDir()),
			WithAllowHostProcessFallback(true),
			withWarmupFunc(func(ctx context.Context) (string, error) {
				select {
				case called <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return "", ctx.Err()
			}),
		)
		if err := r.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		r.StartWarmup(context.Background())
		select {
		case <-called:
			t.Fatal("StartWarmup() invoked warmupFunc after Close()")
		case <-time.After(30 * time.Millisecond):
		}
	})
}

func TestGoSandboxScratchpadModeAndStdin(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go binary not installed")
	}
	nsOK, _ := ProbeNamespaceSupport()
	r := New(WithTempDirRoot(t.TempDir()), WithAllowHostProcessFallback(!nsOK))
	defer func() { _ = r.Close() }()

	if _, err := r.WarmStdlibCache(context.Background()); err != nil {
		t.Fatalf("WarmStdlibCache() error = %v", err)
	}
	limits := execution.Limits{TimeoutMS: 8000, MemoryMB: 256, CPUMillicores: 1000, PIDsLimit: 32, MaxOutputBytes: 4096}

	t.Run("runs main package without go.mod and consumes stdin", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "go-sp-1",
			SubmissionID:  "go-sp-sub-1",
			Runtime:       execution.RuntimeGo,
			ExecutionMode: execution.ExecutionModeScratchpad,
			Stdin:         "Atlas\n21\n",
			SourceFiles: []execution.SourceFile{{
				Path: "main.go",
				Content: `package main
import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
)
func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Scan()
	name := strings.TrimSpace(sc.Text())
	sc.Scan()
	n, _ := strconv.Atoi(strings.TrimSpace(sc.Text()))
	fmt.Printf("hello %s: %d\n", name, n*2)
}
`,
			}},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModeGoTest, EntryPackage: "."},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeSucceeded || res.Status != execution.StatusPassed || res.ExitCode != 0 {
			t.Fatalf("got (%q, %q, exit=%d) stdout=%q stderr=%q", res.Outcome, res.Status, res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.TrimSpace(res.Stdout) != "hello Atlas: 42" {
			t.Fatalf("Stdout = %q, want %q", res.Stdout, "hello Atlas: 42\n")
		}
		if res.TestSummary != (execution.TestSummary{}) {
			t.Fatalf("TestSummary = %+v, want zero summary in scratchpad", res.TestSummary)
		}
	})

	t.Run("compile error and non-main package classified as COMPILE_ERROR", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "go-sp-compile",
			SubmissionID:  "go-sp-sub-compile",
			Runtime:       execution.RuntimeGo,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles:   []execution.SourceFile{{Path: "main.go", Content: "package main\nfunc main() { broken( }\n"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModeGoTest, EntryPackage: "."},
			Limits:        limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusCompileError {
			t.Fatalf("status = %q, want COMPILE_ERROR", res.Status)
		}

		resLib, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "go-sp-nonmain",
			SubmissionID:  "go-sp-sub-nonmain",
			Runtime:       execution.RuntimeGo,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles:   []execution.SourceFile{{Path: "lib.go", Content: "package lib\nfunc Add(a, b int) int { return a + b }\n"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModeGoTest, EntryPackage: "."},
			Limits:        limits,
		})
		if err != nil {
			t.Fatalf("Run(nonmain) error = %v", err)
		}
		if resLib.Status != execution.StatusCompileError || !strings.Contains(resLib.Stderr, "package main") {
			t.Fatalf("non-main got status=%q stderr=%q, want COMPILE_ERROR mentioning package main", resLib.Status, resLib.Stderr)
		}
	})

	t.Run("runtime exit non-zero classified as RUNTIME_ERROR", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "go-sp-rt",
			SubmissionID:  "go-sp-sub-rt",
			Runtime:       execution.RuntimeGo,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles:   []execution.SourceFile{{Path: "main.go", Content: "package main\nimport \"os\"\nfunc main() { os.Exit(3) }\n"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModeGoTest, EntryPackage: "."},
			Limits:        limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusRuntimeError || res.ExitCode != 3 {
			t.Fatalf("got status=%q exit=%d, want RUNTIME_ERROR exit=3", res.Status, res.ExitCode)
		}
	})
}
