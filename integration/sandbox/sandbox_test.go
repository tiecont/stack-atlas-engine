package sandbox_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"stack-atlas-engine/internal/contracts/executionv1"
	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/kafka"
	"stack-atlas-engine/internal/runner/gosandbox"
)

var (
	sharedStdlibCacheDir string
	hostNamespacesOK     bool
	hostNamespaceErr     error
)

func TestMain(m *testing.M) {
	hostNamespacesOK, hostNamespaceErr = gosandbox.ProbeNamespaceSupport()

	cacheDir, err := os.MkdirTemp("", "stack-atlas-sandbox-it-cache-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create integration stdlib cache dir: %v\n", err)
		os.Exit(1)
	}
	warmRunner := gosandbox.New()
	warmed, warmErr := warmRunner.WarmStdlibCache(context.Background())
	if warmErr == nil {
		// Reuse the warmed cache path and let TestMain clean it up on exit.
		_ = os.RemoveAll(cacheDir)
		sharedStdlibCacheDir = warmed
	} else {
		_ = warmRunner.Close()
		_ = os.RemoveAll(cacheDir)
		fmt.Fprintf(os.Stderr, "warm stdlib cache: %v\n", warmErr)
		os.Exit(1)
	}

	code := m.Run()
	_ = warmRunner.Close()
	os.Exit(code)
}

func newTestRunner(t *testing.T, tempRoot string) *gosandbox.Runner {
	t.Helper()
	return gosandbox.New(
		gosandbox.WithTempDirRoot(tempRoot),
		gosandbox.WithStdlibCacheDir(sharedStdlibCacheDir),
		gosandbox.WithAllowHostProcessFallback(!hostNamespacesOK),
	)
}

func defaultLimits() execution.Limits {
	return execution.Limits{
		TimeoutMS:      8000,
		MemoryMB:       256,
		CPUMillicores:  1000,
		PIDsLimit:      32,
		MaxOutputBytes: 65536,
	}
}

func TestSandboxCanonicalFixturePassedAndValidatesV1Result(t *testing.T) {
	rawReq, err := os.ReadFile(filepath.Join("..", "..", "test", "fixtures", "contracts", "execution-requested-v1.json"))
	if err != nil {
		t.Fatalf("read canonical fixture: %v", err)
	}

	codec := executionv1.NewCodec()
	reqRecord := kafka.Record{
		Topic:     "execution.requested.v1",
		Partition: 0,
		Offset:    1,
		Value:     rawReq,
	}
	job, err := codec.DecodeRequest(context.Background(), reqRecord)
	if err != nil {
		t.Fatalf("DecodeRequest() error = %v", err)
	}

	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Outcome != execution.OutcomeSucceeded || res.Status != execution.StatusPassed {
		t.Fatalf("got outcome=%q status=%q stderr=%q stdout=%q", res.Outcome, res.Status, res.Stderr, res.Stdout)
	}
	if res.ExitCode != 0 {
		t.Errorf("ExitCode = %d, want 0", res.ExitCode)
	}
	if res.TestSummary != (execution.TestSummary{Total: 1, Passed: 1, Failed: 0}) {
		t.Errorf("TestSummary = %+v, want {1 1 0}", res.TestSummary)
	}
	if !strings.Contains(res.Stdout, "TestTwoSum") {
		t.Errorf("expected TestTwoSum in stdout, got %q", res.Stdout)
	}

	encoded, err := codec.EncodeResult(context.Background(), reqRecord, res)
	if err != nil {
		t.Fatalf("EncodeResult() error = %v", err)
	}
	if err := executionv1.ValidateResultEvent(encoded.Value); err != nil {
		t.Fatalf("ValidateResultEvent() error = %v", err)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxFailingTestClassifiedAsLearnerFailed(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	job := execution.Job{
		ExecutionID:  "exec-fail-1",
		SubmissionID: "sub-fail-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
			{Path: "calc.go", Content: "package exercise\nfunc Add(a, b int) int { return a - b }\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "calc_test.go", Content: `package exercise
import "testing"
func TestAddPositive(t *testing.T) {
	if Add(2, 3) != 5 { t.Fatalf("wrong sum") }
}
func TestAddZero(t *testing.T) {
	if Add(0, 0) != 0 { t.Fatalf("wrong zero") }
}
`},
			},
		},
		Limits: defaultLimits(),
	}

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() returned platform error for learner test failure: %v", err)
	}
	if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed {
		t.Fatalf("got (%q, %q), want (failed, FAILED)", res.Outcome, res.Status)
	}
	if res.ExitCode == 0 {
		t.Errorf("ExitCode = 0, want non-zero")
	}
	if res.TestSummary != (execution.TestSummary{Total: 2, Passed: 1, Failed: 1}) {
		t.Errorf("TestSummary = %+v, want {2 1 1}", res.TestSummary)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxCompileErrorClassifiedCleanly(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	job := execution.Job{
		ExecutionID:  "exec-compile-1",
		SubmissionID: "sub-compile-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
			{Path: "bad.go", Content: "package exercise\nfunc Broken( int { return \"nope\" }\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "bad_test.go", Content: "package exercise\nimport \"testing\"\nfunc TestBroken(t *testing.T) {}\n"},
			},
		},
		Limits: defaultLimits(),
	}

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusCompileError {
		t.Fatalf("got (%q, %q), want (failed, COMPILE_ERROR); stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxRuntimePanicClassifiedCleanly(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	job := execution.Job{
		ExecutionID:  "exec-panic-1",
		SubmissionID: "sub-panic-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
			{Path: "panic.go", Content: "package exercise\nfunc Crash() { panic(\"learner boom\") }\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "panic_test.go", Content: "package exercise\nimport \"testing\"\nfunc TestCrash(t *testing.T) { Crash() }\n"},
			},
		},
		Limits: defaultLimits(),
	}

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusRuntimeError {
		t.Fatalf("got (%q, %q), want (failed, RUNTIME_ERROR)", res.Outcome, res.Status)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxTimeoutKillsProcessGroupAndChildren(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	pidDir := t.TempDir()
	pidFile := filepath.Join(pidDir, "child.pid")

	// Wait: inside the test, spawn a child sleep process and record its PID in a
	// file so we can assert after timeout that the process group kill terminated
	// descendants too. (Note: pidFile is passed via test source since host paths
	// inside workspace are reachable unless mount-namespaced, allowing direct PID verification.)
	testSrc := strings.ReplaceAll(`package exercise
import (
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"
)
func TestHang(t *testing.T) {
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	_ = os.WriteFile(__PID_FILE__, []byte(fmt.Sprintf("%d", cmd.Process.Pid)), 0o600)
	for {
		time.Sleep(50 * time.Millisecond)
	}
}
`, "__PID_FILE__", strconv.Quote(pidFile))

	limits := defaultLimits()
	limits.TimeoutMS = 1200

	job := execution.Job{
		ExecutionID:  "exec-timeout-1",
		SubmissionID: "sub-timeout-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles:    []execution.SourceFile{{Path: "hang_test.go", Content: testSrc}},
		},
		Limits: limits,
	}

	start := time.Now()
	res, err := runner.Run(context.Background(), job)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusTimeout {
		t.Fatalf("got (%q, %q), want (failed, TIMEOUT); stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
	}
	if elapsed > 6*time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}

	// Verify spawned child process was killed by process-group SIGKILL.
	if rawPID, readErr := os.ReadFile(pidFile); readErr == nil {
		childPID, convErr := strconv.Atoi(strings.TrimSpace(string(rawPID)))
		if convErr == nil && childPID > 0 {
			// Give kernel brief moment to reap killed process.
			deadline := time.Now().Add(500 * time.Millisecond)
			for time.Now().Before(deadline) {
				if killErr := syscall.Kill(childPID, 0); errors.Is(killErr, syscall.ESRCH) {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if killErr := syscall.Kill(childPID, 0); !errors.Is(killErr, syscall.ESRCH) {
				_ = syscall.Kill(childPID, syscall.SIGKILL)
				t.Fatalf("descendant PID %d survived sandbox timeout (kill(0) = %v)", childPID, killErr)
			}
		}
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxOutputFloodIsBounded(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	limits := defaultLimits()
	limits.MaxOutputBytes = 4096

	job := execution.Job{
		ExecutionID:  "exec-flood-1",
		SubmissionID: "sub-flood-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "flood_test.go", Content: `package exercise
import (
	"fmt"
	"strings"
	"testing"
)
func TestFlood(t *testing.T) {
	line := strings.Repeat("A", 1024)
	for i := 0; i < 1500; i++ {
		fmt.Println(line)
	}
}
`},
			},
		},
		Limits: limits,
	}

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Status != execution.StatusPassed {
		t.Fatalf("status = %q, want PASSED; stderr=%q", res.Status, res.Stderr)
	}
	if !res.StdoutTruncated {
		t.Fatal("expected StdoutTruncated = true on output flood")
	}
	if len(res.Stdout) > limits.MaxOutputBytes {
		t.Fatalf("len(Stdout) = %d, exceeds MaxOutputBytes %d", len(res.Stdout), limits.MaxOutputBytes)
	}
	if !utf8.ValidString(res.Stdout) {
		t.Fatal("Stdout is not valid UTF-8 after truncation")
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxPathTraversalRejected(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)
	outsideTarget := filepath.Join(t.TempDir(), "pwned.go")

	job := execution.Job{
		ExecutionID:  "exec-trav-1",
		SubmissionID: "sub-trav-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "../../" + filepath.Base(outsideTarget), Content: "package pwn"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles:    []execution.SourceFile{{Path: "a_test.go", Content: "package pwn"}},
		},
		Limits: defaultLimits(),
	}

	_, err := runner.Run(context.Background(), job)
	if err == nil {
		t.Fatal("expected traversal job to be rejected")
	}
	class, ok := execution.FailureClassOf(err)
	if !ok || class != execution.FailureInvalidContract {
		t.Fatalf("failure class = (%q, %v), want %q", class, ok, execution.FailureInvalidContract)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxSanitizedEnvAndOfflineGOPROXY(t *testing.T) {
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret-aws-token")
	t.Setenv("DATABASE_URL", "postgres://admin:secret@db/prod")
	t.Setenv("GITHUB_TOKEN", "ghp_secret_value")

	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	// 1. Verify host credentials are stripped from sandbox env.
	envJob := execution.Job{
		ExecutionID:  "exec-env-1",
		SubmissionID: "sub-env-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "env_test.go", Content: `package exercise
import (
	"os"
	"testing"
)
func TestNoSecretsInEnv(t *testing.T) {
	for _, key := range []string{"AWS_SECRET_ACCESS_KEY", "DATABASE_URL", "GITHUB_TOKEN"} {
		if val := os.Getenv(key); val != "" {
			t.Fatalf("leaked host secret %s", key)
		}
	}
	if os.Getenv("GOPROXY") != "off" {
		t.Fatalf("GOPROXY = %q, want off", os.Getenv("GOPROXY"))
	}
}
`},
			},
		},
		Limits: defaultLimits(),
	}
	res, err := runner.Run(context.Background(), envJob)
	if err != nil {
		t.Fatalf("env Run() error = %v", err)
	}
	if res.Status != execution.StatusPassed {
		t.Fatalf("env test failed: status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
	}

	// 2. Verify remote module download is blocked by GOPROXY=off.
	modJob := execution.Job{
		ExecutionID:  "exec-mod-1",
		SubmissionID: "sub-mod-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n\nrequire github.com/example/nonexistent v1.0.0\n"},
			{Path: "sol.go", Content: "package exercise\nimport _ \"github.com/example/nonexistent\"\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles:    []execution.SourceFile{{Path: "sol_test.go", Content: "package exercise\nimport \"testing\"\nfunc TestMod(t *testing.T) {}\n"}},
		},
		Limits: defaultLimits(),
	}
	modRes, err := runner.Run(context.Background(), modJob)
	if err != nil {
		t.Fatalf("mod Run() error = %v", err)
	}
	if modRes.Outcome != execution.OutcomeFailed || modRes.Status != execution.StatusCompileError {
		t.Fatalf("offline module job got (%q, %q), want (failed, COMPILE_ERROR)", modRes.Outcome, modRes.Status)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxMemoryAbuseIsBounded(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	limits := defaultLimits()
	limits.MemoryMB = 128

	job := execution.Job{
		ExecutionID:  "exec-oom-1",
		SubmissionID: "sub-oom-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "oom_test.go", Content: `package exercise
import "testing"
func TestOOM(t *testing.T) {
	// Exceeds 128MB + Go runtime AS ceiling (~1152MB).
	b := make([]byte, 3<<30)
	b[0] = 1
	_ = b
}
`},
			},
		},
		Limits: limits,
	}

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusRuntimeError {
		t.Fatalf("OOM job got (%q, %q), want (failed, RUNTIME_ERROR); stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxNetworkNamespaceIsolation(t *testing.T) {
	tempRoot := t.TempDir()

	if !hostNamespacesOK {
		// On AppArmor-restricted CI kernels, verify strict runner fails closed
		// rather than claiming network isolation without CLONE_NEWNET.
		strictRunner := gosandbox.New(
			gosandbox.WithTempDirRoot(tempRoot),
			gosandbox.WithStdlibCacheDir(sharedStdlibCacheDir),
			gosandbox.WithAllowHostProcessFallback(false),
		)
		job := execution.Job{
			ExecutionID:  "exec-net-strict",
			SubmissionID: "sub-net-strict",
			Runtime:      "go",
			SourceFiles:  []execution.SourceFile{{Path: "go.mod", Content: "module ex\ngo 1.22\n"}},
			GraderSpec:   execution.GraderSpec{Mode: "go_test", EntryPackage: ".", TestFiles: []execution.SourceFile{{Path: "a_test.go", Content: "package ex\nimport \"testing\"\nfunc TestOK(t *testing.T){}\n"}}},
			Limits:       defaultLimits(),
		}
		if _, err := strictRunner.Run(context.Background(), job); err == nil {
			t.Fatal("expected strict runner to fail closed when user/net namespaces are blocked")
		}
		t.Skipf("CLONE_NEWUSER/CLONE_NEWNET blocked by host kernel (%v); strict fail-closed verified", hostNamespaceErr)
	}

	runner := gosandbox.New(
		gosandbox.WithTempDirRoot(tempRoot),
		gosandbox.WithStdlibCacheDir(sharedStdlibCacheDir),
		gosandbox.WithAllowHostProcessFallback(false),
	)
	if !runner.NetworkNamespaceActive() {
		t.Fatal("expected NetworkNamespaceActive() == true")
	}

	job := execution.Job{
		ExecutionID:  "exec-net-1",
		SubmissionID: "sub-net-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "net_test.go", Content: `package exercise
import (
	"net"
	"testing"
	"time"
)
func TestNetworkIsolated(t *testing.T) {
	ifaces, err := net.Interfaces()
	if err != nil {
		t.Fatalf("net.Interfaces: %v", err)
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagLoopback == 0 {
			t.Fatalf("unexpected non-loopback interface in netns: %+v", iface)
		}
		if iface.Flags&net.FlagUp != 0 {
			t.Fatalf("expected loopback interface down in fresh netns, got UP: %+v", iface)
		}
	}
	conn, err := net.DialTimeout("tcp", "1.1.1.1:80", 300*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		t.Fatal("outbound TCP connection unexpectedly succeeded inside netns")
	}
}
`},
			},
		},
		Limits: defaultLimits(),
	}

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Status != execution.StatusPassed {
		t.Fatalf("netns test failed: status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxCleansWorkspaceOnContextCancellation(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	job := execution.Job{
		ExecutionID:  "exec-cancel-1",
		SubmissionID: "sub-cancel-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{
				{Path: "sleep_test.go", Content: "package exercise\nimport (\n\"testing\"\n\"time\"\n)\nfunc TestSleep(t *testing.T) { time.Sleep(5 * time.Second) }\n"},
			},
		},
		Limits: defaultLimits(),
	}

	_, err := runner.Run(ctx, job)
	if err == nil {
		t.Fatal("expected error when parent context canceled")
	}
	class, ok := execution.FailureClassOf(err)
	if !ok || class != execution.FailureTransientPlatform {
		t.Fatalf("failure class = (%q, %v), want %q", class, ok, execution.FailureTransientPlatform)
	}
	assertEmptyDir(t, tempRoot)
}

func assertEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s) error = %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected %s to be cleaned up, leftover entries: %v", dir, names)
	}
}
