package gosandbox

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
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

	err := writeWorkspaceFile(workDir, "escape/pwn.go", "package pwn")
	if err == nil {
		t.Fatal("writeWorkspaceFile() allowed writing through symlink")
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
	if _, err := resolveEntryPackage(workDir, "net/http"); err == nil {
		t.Fatal("resolveEntryPackage() allowed non-workspace stdlib package")
	}
	if pkg, err := resolveEntryPackage(workDir, "."); err != nil || pkg != "." {
		t.Fatalf("resolveEntryPackage(.) = (%q, %v), want (\".\", nil)", pkg, err)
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
	buf := newBoundedUTF8Buffer(5)
	// "ab" (2 bytes) + "€" (3 bytes) + "€" (3 bytes) -> total 8 bytes.
	// Slicing at 5 keeps "ab€" cleanly without splitting the second '€'.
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

	// Now force mid-rune byte cut: limit=4 on "ab€" (5 bytes).
	buf2 := newBoundedUTF8Buffer(4)
	buf2.WriteString("ab€")
	out2, truncated2 := buf2.Result()
	if !truncated2 {
		t.Fatal("expected truncated2 = true")
	}
	if out2 != "ab" || !utf8.ValidString(out2) {
		t.Fatalf("out2 = %q (valid=%v), want %q", out2, utf8.ValidString(out2), "ab")
	}
}

func TestGoTestJSONAccumulatorAndClassification(t *testing.T) {
	t.Run("passed with subtests and skip", func(t *testing.T) {
		acc := newTestRunAccumulator(4096)
		lines := []string{
			`{"Action":"start","Package":"ex"}`,
			`{"Action":"run","Package":"ex","Test":"TestTwoSum"}`,
			`{"Action":"run","Package":"ex","Test":"TestTwoSum/case1"}`,
			`{"Action":"pass","Package":"ex","Test":"TestTwoSum/case1"}`,
			`{"Action":"output","Package":"ex","Test":"TestTwoSum","Output":"=== RUN   TestTwoSum\n"}`,
			`{"Action":"pass","Package":"ex","Test":"TestTwoSum"}`,
			`{"Action":"run","Package":"ex","Test":"TestExtra"}`,
			`{"Action":"skip","Package":"ex","Test":"TestExtra"}`,
			`{"Action":"pass","Package":"ex"}`,
		}
		for _, l := range lines {
			acc.processLine([]byte(l + "\n"))
		}
		summary := acc.summary()
		if summary != (execution.TestSummary{Total: 2, Passed: 1, Failed: 0}) {
			t.Fatalf("summary = %+v", summary)
		}
		outcome, status := classifyStatus(0, false, acc, "", false, summary)
		if outcome != execution.OutcomeSucceeded || status != execution.StatusPassed {
			t.Fatalf("got (%q, %q)", outcome, status)
		}
	})

	t.Run("compile error", func(t *testing.T) {
		acc := newTestRunAccumulator(4096)
		acc.processLine([]byte(`{"Action":"build-output","Output":"./sol.go:2:1: syntax error\n"}`))
		acc.processLine([]byte(`{"Action":"build-fail"}`))
		summary := acc.summary()
		outcome, status := classifyStatus(1, false, acc, "", false, summary)
		if outcome != execution.OutcomeFailed || status != execution.StatusCompileError {
			t.Fatalf("got (%q, %q), want (failed, COMPILE_ERROR)", outcome, status)
		}
	})

	t.Run("runtime panic", func(t *testing.T) {
		acc := newTestRunAccumulator(4096)
		acc.processLine([]byte(`{"Action":"run","Package":"ex","Test":"TestPanic"}`))
		acc.processLine([]byte(`{"Action":"output","Package":"ex","Test":"TestPanic","Output":"panic: boom\n"}`))
		acc.processLine([]byte(`{"Action":"fail","Package":"ex","Test":"TestPanic"}`))
		summary := acc.summary()
		outcome, status := classifyStatus(2, false, acc, "", false, summary)
		if outcome != execution.OutcomeFailed || status != execution.StatusRuntimeError {
			t.Fatalf("got (%q, %q), want (failed, RUNTIME_ERROR)", outcome, status)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		acc := newTestRunAccumulator(4096)
		summary := acc.summary()
		outcome, status := classifyStatus(-1, true, acc, "", false, summary)
		if outcome != execution.OutcomeFailed || status != execution.StatusTimeout {
			t.Fatalf("got (%q, %q), want (failed, TIMEOUT)", outcome, status)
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
