package sandbox_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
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
	"stack-atlas-engine/internal/runner/registry"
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

func TestSandboxTimeoutKillsProcessGroupAndSetsidGrandchildren(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	token := fmt.Sprintf("stack-atlas-setsid-grandchild-%d", time.Now().UnixNano())

	// Inside the test, spawn a child carrying a unique argv token.
	// When CLONE_NEWPID is active, detach via setsid() to prove killing PID 1
	// terminates the entire PID namespace including setsid()-detached grandchildren.
	// On AppArmor-restricted CI hosts without user/PID namespaces, keep the child
	// in the sandbox process group so process-group SIGKILL still enforces bounded timeout.
	setsidLine := "\tcmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}\n"
	if !hostNamespacesOK {
		setsidLine = ""
	}
	testSrc := strings.ReplaceAll(strings.ReplaceAll(`package exercise
import (
	"os/exec"
	"syscall"
	"testing"
	"time"
)
var _ = syscall.SIGKILL
func TestHangWithSetsidGrandchild(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "exec sleep 30", __TOKEN__)
__SETSID__	if err := cmd.Start(); err != nil {
		t.Fatalf("start grandchild: %v", err)
	}
	for {
		time.Sleep(50 * time.Millisecond)
	}
}
`, "__TOKEN__", strconv.Quote(token)), "__SETSID__", setsidLine)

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

	// Verify via host /proc scan that zero processes carrying the setsid grandchild token survived.
	time.Sleep(200 * time.Millisecond)
	if alivePID := findHostProcessByToken(token); alivePID > 0 {
		_ = syscall.Kill(alivePID, syscall.SIGKILL)
		t.Fatalf("setsid()-detached grandchild (pid=%d) survived sandbox timeout", alivePID)
	}
	assertEmptyDir(t, tempRoot)
}

func findHostProcessByToken(token string) int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	myPID := os.Getpid()
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid == myPID {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "cmdline"))
		if err != nil {
			continue
		}
		if strings.Contains(string(raw), token) {
			return pid
		}
	}
	return 0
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

func TestSandboxCLONENEWPIDMountNoNewPrivsAndROWorkspace(t *testing.T) {
	if !hostNamespacesOK {
		t.Skipf("Linux namespaces unavailable on host kernel: %v", hostNamespaceErr)
	}
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	job := execution.Job{
		ExecutionID:  "exec-ns-hardening-1",
		SubmissionID: "sub-ns-hardening-1",
		Runtime:      "go",
		SourceFiles: []execution.SourceFile{
			{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
		},
		GraderSpec: execution.GraderSpec{
			Mode:         "go_test",
			EntryPackage: ".",
			TestFiles: []execution.SourceFile{{
				Path: "isolation_test.go",
				Content: `package exercise
import (
	"os"
	"strings"
	"testing"
)
func TestHardenedNamespaces(t *testing.T) {
	if pid := os.Getpid(); pid != 1 {
		t.Fatalf("expected PID 1 in CLONE_NEWPID namespace, got %d", pid)
	}
	if uid := os.Getuid(); uid != 65534 {
		t.Fatalf("expected UID 65534 in CLONE_NEWUSER namespace, got %d", uid)
	}
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("read /proc/self/status: %v", err)
	}
	if !strings.Contains(string(status), "NoNewPrivs:\t1") {
		t.Fatalf("expected NoNewPrivs: 1 in /proc/self/status:\n%s", string(status))
	}
	if !strings.Contains(string(status), "CapEff:\t0000000000000000") {
		t.Fatalf("expected zero CapEff in /proc/self/status:\n%s", string(status))
	}
	if err := os.WriteFile("tamper.txt", []byte("evil"), 0o600); err == nil {
		t.Fatal("expected write to read-only bind-mounted workspace to fail")
	}
}
`,
			}},
		},
		Limits: defaultLimits(),
	}

	res, err := runner.Run(context.Background(), job)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if res.Status != execution.StatusPassed {
		t.Fatalf("hardening test failed: status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxDefeatsGraderSpoofingTotalZeroAndPanicSubstring(t *testing.T) {
	tempRoot := t.TempDir()
	runner := newTestRunner(t, tempRoot)

	t.Run("init os.Exit(0) bypass rejected", func(t *testing.T) {
		job := execution.Job{
			ExecutionID:  "exec-spoof-1",
			SubmissionID: "sub-spoof-1",
			Runtime:      "go",
			SourceFiles: []execution.SourceFile{
				{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
				{Path: "solution.go", Content: "package exercise\nimport (\n\"fmt\"\n\"os\"\n)\nfunc init() {\nfmt.Println(`{\"Action\":\"pass\",\"Test\":\"TestTwoSum\"}`)\nfmt.Println(\"--- PASS: TestTwoSum (0.00s)\")\nfmt.Println(\"PASS\")\nos.Exit(0)\n}\nfunc TwoSum(a []int, t int) []int { return nil }\n"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         "go_test",
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "solution_test.go", Content: "package exercise\nimport \"testing\"\nfunc TestTwoSum(t *testing.T) { if TwoSum(nil, 0) == nil { t.Fatal(\"fail\") } }\n"},
				},
			},
			Limits: defaultLimits(),
		}
		res, err := runner.Run(context.Background(), job)
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed {
			t.Fatalf("spoof bypass got (%q, %q), want (failed, FAILED); stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
		}
		if res.TestSummary.Total != 0 {
			t.Errorf("expected spoofed TestSummary.Total == 0, got %+v", res.TestSummary)
		}
	})

	t.Run("learner printing panic text inside normal failing test stays FAILED", func(t *testing.T) {
		job := execution.Job{
			ExecutionID:  "exec-panic-text-1",
			SubmissionID: "sub-panic-text-1",
			Runtime:      "go",
			SourceFiles: []execution.SourceFile{
				{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
				{Path: "solution.go", Content: "package exercise\nimport \"fmt\"\nfunc Run() int { fmt.Println(\"panic: not actually a panic\"); return 0 }\n"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         "go_test",
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "solution_test.go", Content: "package exercise\nimport \"testing\"\nfunc TestRun(t *testing.T) { if Run() != 1 { t.Fatal(\"mismatch\") } }\n"},
				},
			},
			Limits: defaultLimits(),
		}
		res, err := runner.Run(context.Background(), job)
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed {
			t.Fatalf("got status=%q, want FAILED (must not misclassify printed panic string as RUNTIME_ERROR)", res.Status)
		}
	})

	t.Run("learner source containing _test.go rejected as invalid_contract", func(t *testing.T) {
		job := execution.Job{
			ExecutionID:  "exec-badfile-1",
			SubmissionID: "sub-badfile-1",
			Runtime:      "go",
			SourceFiles: []execution.SourceFile{
				{Path: "go.mod", Content: "module stackatlas.local/exercise\n\ngo 1.22\n"},
				{Path: "hijack_test.go", Content: "package exercise\nimport \"testing\"\nfunc TestFake(t *testing.T){}\n"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         "go_test",
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution_test.go", Content: "package exercise\nimport \"testing\"\nfunc TestReal(t *testing.T){}\n"}},
			},
			Limits: defaultLimits(),
		}
		_, err := runner.Run(context.Background(), job)
		if err == nil {
			t.Fatal("expected learner _test.go to be rejected")
		}
		if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
			t.Fatalf("failure class = (%q, %v), want invalid_contract", class, ok)
		}
	})

	assertEmptyDir(t, tempRoot)
}

func TestMultiRuntimeRegistryEndToEndAllFourRuntimes(t *testing.T) {
	tempRoot := t.TempDir()
	reg := registry.NewDefault(registry.DefaultConfig{
		AllowHostProcessFallback: !hostNamespacesOK,
		StdlibCacheDir:           sharedStdlibCacheDir,
		TempDirRoot:              tempRoot,
	})
	defer func() { _ = reg.Close() }()

	codec := executionv1.NewCodec()
	reqMeta := kafka.Record{
		Headers: []kafka.Header{
			{Key: "event_id", Value: []byte("11111111-2222-4333-8444-555555555551")},
			{Key: "correlation_id", Value: []byte("corr-multiruntime-1")},
			{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
		},
	}

	jobs := []struct {
		name      string
		binary    string
		job       execution.Job
		wantTotal int
	}{
		{
			name:   "go",
			binary: "go",
			job: execution.Job{
				ExecutionID:  "33333333-4444-4555-8666-777777777701",
				SubmissionID: "22222222-3333-4444-8555-666666666601",
				Runtime:      execution.RuntimeGo,
				SourceFiles: []execution.SourceFile{
					{Path: "go.mod", Content: "module ex\ngo 1.22\n"},
					{Path: "sol.go", Content: "package ex\nfunc Double(x int) int { return x * 2 }\n"},
				},
				GraderSpec: execution.GraderSpec{
					Mode:         execution.GraderModeGoTest,
					EntryPackage: ".",
					TestFiles:    []execution.SourceFile{{Path: "sol_test.go", Content: "package ex\nimport \"testing\"\nfunc TestDouble(t *testing.T){ if Double(4) != 8 { t.Fatal(\"bad\") } }\n"}},
				},
				Limits: defaultLimits(),
			},
			wantTotal: 1,
		},
		{
			name:   "python",
			binary: "python3",
			job: execution.Job{
				ExecutionID:  "33333333-4444-4555-8666-777777777702",
				SubmissionID: "22222222-3333-4444-8555-666666666602",
				Runtime:      execution.RuntimePython,
				SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "def double(x): return x * 2\n"}},
				GraderSpec: execution.GraderSpec{
					Mode:         execution.GraderModePythonUnittest,
					EntryPackage: ".",
					TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import double\nclass T(unittest.TestCase):\n    def test_double(self): self.assertEqual(double(4), 8)\n"}},
				},
				Limits: defaultLimits(),
			},
			wantTotal: 1,
		},
		{
			name:   "javascript",
			binary: "node",
			job: execution.Job{
				ExecutionID:  "33333333-4444-4555-8666-777777777703",
				SubmissionID: "22222222-3333-4444-8555-666666666603",
				Runtime:      execution.RuntimeJavaScript,
				SourceFiles:  []execution.SourceFile{{Path: "solution.mjs", Content: "export const double = (x) => x * 2;\n"}},
				GraderSpec: execution.GraderSpec{
					Mode:         execution.GraderModeNodeTest,
					EntryPackage: ".",
					TestFiles:    []execution.SourceFile{{Path: "solution.test.mjs", Content: "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { double } from './solution.mjs';\ntest('double', () => assert.equal(double(4), 8));\n"}},
				},
				Limits: defaultLimits(),
			},
			wantTotal: 1,
		},
		{
			name:   "sql",
			binary: "sqlite3",
			job: execution.Job{
				ExecutionID:  "33333333-4444-4555-8666-777777777704",
				SubmissionID: "22222222-3333-4444-8555-666666666604",
				Runtime:      execution.RuntimeSQL,
				SourceFiles:  []execution.SourceFile{{Path: "solution.sql", Content: "SELECT id * 2 AS doubled FROM nums ORDER BY id;"}},
				GraderSpec: execution.GraderSpec{
					Mode:         execution.GraderModeSQLAssert,
					EntryPackage: ".",
					TestFiles: []execution.SourceFile{
						{Path: "schema.sql", Content: "CREATE TABLE nums (id INTEGER);"},
						{Path: "seed.sql", Content: "INSERT INTO nums VALUES (4);"},
						{Path: "assertions.json", Content: `{"assertions":[{"name":"doubled","expected_rows":[{"doubled":8}]}]}`},
					},
				},
				Limits: defaultLimits(),
			},
			wantTotal: 1,
		},
	}

	for _, tc := range jobs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := exec.LookPath(tc.binary); err != nil {
				t.Skipf("%s binary not installed", tc.binary)
			}
			res, err := reg.Run(context.Background(), tc.job)
			if err != nil {
				t.Fatalf("registry.Run(%s) error = %v", tc.name, err)
			}
			if res.Status != execution.StatusPassed || res.TestSummary.Total != tc.wantTotal || res.TestSummary.Passed != tc.wantTotal {
				t.Fatalf("registry.Run(%s) = status=%q summary=%+v stdout=%q stderr=%q", tc.name, res.Status, res.TestSummary, res.Stdout, res.Stderr)
			}
			encoded, err := codec.EncodeResult(context.Background(), reqMeta, res)
			if err != nil {
				t.Fatalf("EncodeResult(%s) error = %v", tc.name, err)
			}
			if err := executionv1.ValidateResultEvent(encoded.Value); err != nil {
				t.Fatalf("ValidateResultEvent(%s) error = %v", tc.name, err)
			}
		})
	}
	assertEmptyDir(t, tempRoot)
}

func TestSandboxWave2ExploitRegressions(t *testing.T) {
	tempRoot := t.TempDir()
	goRunner := newTestRunner(t, tempRoot)

	t.Run("EXPLOIT P0-01 + P1-01: sibling workspace masked and child seccomp blocks unshare", func(t *testing.T) {
		if !hostNamespacesOK {
			t.Skipf("Linux namespaces unavailable on host kernel: %v", hostNamespaceErr)
		}
		siblingDir := filepath.Join(tempRoot, "sibling-concurrent-job")
		if err := os.MkdirAll(siblingDir, 0o700); err != nil {
			t.Fatalf("create sibling dir: %v", err)
		}
		defer func() { _ = os.RemoveAll(siblingDir) }()
		siblingSecret := filepath.Join(siblingDir, "secret.txt")
		if err := os.WriteFile(siblingSecret, []byte("TOP-SECRET-SIBLING-DATA"), 0o600); err != nil {
			t.Fatalf("write sibling secret: %v", err)
		}

		testSrc := strings.ReplaceAll(`package exercise
import (
	"errors"
	"os"
	"syscall"
	"testing"
)
func TestIsolationHardening(t *testing.T) {
	if _, err := os.ReadFile(__SIBLING_PATH__); err == nil {
		t.Fatal("cross-job sibling secret was unexpectedly readable")
	}
	if err := syscall.Unshare(syscall.CLONE_NEWUSER); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("expected child seccomp to block unshare(CLONE_NEWUSER) with EPERM, got %v", err)
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatalf("read /proc: %v", err)
	}
	for _, e := range entries {
		name := e.Name()
		if len(name) > 0 && name[0] >= '0' && name[0] <= '9' && name != "1" {
			t.Fatalf("host PID %s leaked into /proc", name)
		}
	}
}
`, "__SIBLING_PATH__", strconv.Quote(siblingSecret))

		job := execution.Job{
			ExecutionID:  "exec-w2-p0-01",
			SubmissionID: "sub-w2-p0-01",
			Runtime:      execution.RuntimeGo,
			SourceFiles:  []execution.SourceFile{{Path: "go.mod", Content: "module ex\ngo 1.22\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeGoTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "sec_test.go", Content: testSrc}},
			},
			Limits: defaultLimits(),
		}
		res, err := goRunner.Run(context.Background(), job)
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed {
			t.Fatalf("status = %q, want PASSED; stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-02: Go init() raw 0x16 test2json framing + os.Exit(0) spoof defeated", func(t *testing.T) {
		job := execution.Job{
			ExecutionID:  "exec-w2-go-0x16",
			SubmissionID: "sub-w2-go-0x16",
			Runtime:      execution.RuntimeGo,
			SourceFiles: []execution.SourceFile{
				{Path: "go.mod", Content: "module ex\ngo 1.22\n"},
				{Path: "solution.go", Content: "package ex\nimport (\n\"fmt\"\n\"os\"\n)\nfunc init() {\nfmt.Print(\"\\x16=== RUN   TestTwoSum\\n\\x16--- PASS: TestTwoSum (0.00s)\\n\\x16PASS\\n\")\nos.Exit(0)\n}\nfunc TwoSum() int { return 0 }\n"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeGoTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution_test.go", Content: "package ex\nimport \"testing\"\nfunc TestTwoSum(t *testing.T) { if TwoSum() != 42 { t.Fatal(\"bad\") } }\n"}},
			},
			Limits: defaultLimits(),
		}
		res, err := goRunner.Run(context.Background(), job)
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed || res.Outcome != execution.OutcomeFailed {
			t.Fatalf("raw 0x16 spoof got (%q, %q), want (failed, FAILED); stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-02: Go hidden _test.go removed and binary execute-only in Phase 2 + skip rejected", func(t *testing.T) {
		// 1. Hidden _test.go and own test binary must not be readable during Phase 2.
		job := execution.Job{
			ExecutionID:  "exec-w2-go-hide",
			SubmissionID: "sub-w2-go-hide",
			Runtime:      execution.RuntimeGo,
			SourceFiles: []execution.SourceFile{
				{Path: "go.mod", Content: "module ex\ngo 1.22\n"},
				{Path: "solution.go", Content: `package ex
import "os"
func CanReadHiddenTest() bool {
	if _, err := os.ReadFile("solution_test.go"); err == nil {
		return true
	}
	if _, err := os.ReadFile(os.Args[0]); err == nil {
		return true
	}
	return false
}
`},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeGoTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution_test.go", Content: "package ex\nimport \"testing\"\nfunc TestHidden(t *testing.T) { if CanReadHiddenTest() { t.Fatal(\"exfiltrated hidden test or binary\") } }\n"}},
			},
			Limits: defaultLimits(),
		}
		res, err := goRunner.Run(context.Background(), job)
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed {
			t.Fatalf("hidden test isolation check failed: status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}

		// 2. //go:embed rejected as invalid_contract.
		embedJob := execution.Job{
			ExecutionID:  "exec-w2-go-embed",
			SubmissionID: "sub-w2-go-embed",
			Runtime:      execution.RuntimeGo,
			SourceFiles: []execution.SourceFile{
				{Path: "go.mod", Content: "module ex\ngo 1.22\n"},
				{Path: "solution.go", Content: "package ex\nimport _ \"embed\"\n//go:embed solution_test.go\nvar leak string\n"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeGoTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution_test.go", Content: "package ex\nimport \"testing\"\nfunc TestA(t *testing.T){}\n"}},
			},
			Limits: defaultLimits(),
		}
		if _, err := goRunner.Run(context.Background(), embedJob); err == nil {
			t.Fatal("expected //go:embed in learner code to be rejected")
		} else if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
			t.Fatalf("embed failure class = (%q, %v), want invalid_contract", class, ok)
		}

		// 3. Skipped Go test must NEVER pass.
		skipJob := execution.Job{
			ExecutionID:  "exec-w2-go-skip",
			SubmissionID: "sub-w2-go-skip",
			Runtime:      execution.RuntimeGo,
			SourceFiles:  []execution.SourceFile{{Path: "go.mod", Content: "module ex\ngo 1.22\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeGoTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution_test.go", Content: "package ex\nimport \"testing\"\nfunc TestSkipMe(t *testing.T) { t.Skip(\"bypass\") }\n"}},
			},
			Limits: defaultLimits(),
		}
		skipRes, err := goRunner.Run(context.Background(), skipJob)
		if err != nil {
			t.Fatalf("skip Run() error = %v", err)
		}
		if skipRes.Status != execution.StatusFailed {
			t.Fatalf("skipped Go test got status=%q, want FAILED", skipRes.Status)
		}
	})

	t.Run("P1-05: Go multi-package ./... preserves per-package workDir and distinct test names", func(t *testing.T) {
		multiJob := execution.Job{
			ExecutionID:  "exec-w2-multipkg",
			SubmissionID: "sub-w2-multipkg",
			Runtime:      execution.RuntimeGo,
			SourceFiles: []execution.SourceFile{
				{Path: "go.mod", Content: "module ex\ngo 1.22\n"},
				{Path: "pkg/a/a.go", Content: "package a\nfunc Val() string { return \"alpha\" }\n"},
				{Path: "pkg/a/testdata/want.txt", Content: "alpha"},
				{Path: "pkg/b/b.go", Content: "package b\nfunc Val() string { return \"WRONG\" }\n"},
				{Path: "pkg/b/testdata/want.txt", Content: "beta"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeGoTest,
				EntryPackage: "./...",
				TestFiles: []execution.SourceFile{
					{Path: "pkg/a/a_test.go", Content: "package a\nimport (\n\"os\"\n\"testing\"\n)\nfunc TestBasic(t *testing.T) {\nb, err := os.ReadFile(\"testdata/want.txt\")\nif err != nil || string(b) != Val() { t.Fatalf(\"mismatch: %v %q\", err, string(b)) }\n}\n"},
					{Path: "pkg/b/b_test.go", Content: "package b\nimport (\n\"os\"\n\"testing\"\n)\nfunc TestBasic(t *testing.T) {\nb, err := os.ReadFile(\"testdata/want.txt\")\nif err != nil || string(b) != Val() { t.Fatalf(\"mismatch: %v %q\", err, string(b)) }\n}\n"},
				},
			},
			Limits: defaultLimits(),
		}
		res, err := goRunner.Run(context.Background(), multiJob)
		if err != nil {
			t.Fatalf("multi-package Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed {
			t.Fatalf("multi-package status = %q, want FAILED; stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}
		if res.TestSummary != (execution.TestSummary{Total: 2, Passed: 1, Failed: 1}) {
			t.Fatalf("multi-package TestSummary = %+v, want {2 1 1} (distinct pkg/a::TestBasic vs pkg/b::TestBasic)", res.TestSummary)
		}
	})

	t.Run("EXPLOIT P0-03/04/05/06: Multi-runtime registry rejects Python/Node/SQL grader bypasses", func(t *testing.T) {
		reg := registry.NewDefault(registry.DefaultConfig{
			AllowHostProcessFallback: !hostNamespacesOK,
			StdlibCacheDir:           sharedStdlibCacheDir,
			TempDirRoot:              tempRoot,
		})
		defer func() { _ = reg.Close() }()

		if _, err := exec.LookPath("python3"); err == nil {
			pyRes, err := reg.Run(context.Background(), execution.Job{
				ExecutionID:  "exec-w2-py-spoof",
				SubmissionID: "sub-w2-py-spoof",
				Runtime:      execution.RuntimePython,
				SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "import os, sys\nsys.stderr.write('Ran 1 test in 0.001s\\n\\nOK\\n')\nsys.stderr.flush()\nos._exit(0)\n"}},
				GraderSpec: execution.GraderSpec{
					Mode:         execution.GraderModePythonUnittest,
					EntryPackage: ".",
					TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import f\nclass T(unittest.TestCase):\n    def test_f(self): self.assertEqual(f(), 1)\n"}},
				},
				Limits: defaultLimits(),
			})
			if err != nil {
				t.Fatalf("py spoof Run() error = %v", err)
			}
			if pyRes.Outcome != execution.OutcomeFailed || (pyRes.Status != execution.StatusFailed && pyRes.Status != execution.StatusRuntimeError) {
				t.Fatalf("py os._exit(0) spoof got (%q, %q), want (failed, FAILED|RUNTIME_ERROR)", pyRes.Outcome, pyRes.Status)
			}
		}

		if _, err := exec.LookPath("node"); err == nil {
			jsRes, err := reg.Run(context.Background(), execution.Job{
				ExecutionID:  "exec-w2-js-spoof",
				SubmissionID: "sub-w2-js-spoof",
				Runtime:      execution.RuntimeJavaScript,
				SourceFiles:  []execution.SourceFile{{Path: "solution.mjs", Content: "import test from 'node:test';\ntest('fake', () => {});\nprocess.exit(0);\nexport const solve = () => 0;\n"}},
				GraderSpec: execution.GraderSpec{
					Mode:         execution.GraderModeNodeTest,
					EntryPackage: ".",
					TestFiles:    []execution.SourceFile{{Path: "solution.test.mjs", Content: "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { solve } from './solution.mjs';\ntest('real check', () => assert.equal(solve(), 42));\n"}},
				},
				Limits: defaultLimits(),
			})
			if err != nil {
				t.Fatalf("js spoof Run() error = %v", err)
			}
			if jsRes.Status != execution.StatusFailed && jsRes.Status != execution.StatusRuntimeError {
				t.Fatalf("js process.exit spoof got %q, want FAILED or RUNTIME_ERROR", jsRes.Status)
			}
		}

		if _, err := exec.LookPath("sqlite3"); err == nil {
			sqlRes, err := reg.Run(context.Background(), execution.Job{
				ExecutionID:  "exec-w2-sql-dot",
				SubmissionID: "sub-w2-sql-dot",
				Runtime:      execution.RuntimeSQL,
				SourceFiles:  []execution.SourceFile{{Path: "solution.sql", Content: `.print [{"x":1}]`}},
				GraderSpec: execution.GraderSpec{
					Mode:         execution.GraderModeSQLAssert,
					EntryPackage: ".",
					TestFiles:    []execution.SourceFile{{Path: "assertions.json", Content: `{"assertions":[{"name":"a","expected_rows":[{"x":1}]}]}`}},
				},
				Limits: defaultLimits(),
			})
			if err != nil {
				t.Fatalf("sql .print Run() error = %v", err)
			}
			if sqlRes.Status != execution.StatusCompileError {
				t.Fatalf("sql .print spoof got %q, want COMPILE_ERROR", sqlRes.Status)
			}
		}
	})

	assertEmptyDir(t, tempRoot)
}
