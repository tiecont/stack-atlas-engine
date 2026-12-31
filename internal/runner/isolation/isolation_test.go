package isolation

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
)

func TestValidateEntryPackageAndRelativePath(t *testing.T) {
	invalidPkgs := []string{
		"",
		"/",
		"/abs",
		"-exec=sh",
		"a//b",
		"a/",
		"a/../b",
		"a/./b",
		"pkg with space",
		string([]byte{0xff, 0xfe}),
	}
	for _, pkg := range invalidPkgs {
		if err := ValidateEntryPackage(pkg); err == nil {
			t.Errorf("ValidateEntryPackage(%q) succeeded, want error", pkg)
		}
	}

	validPkgs := []string{".", "./...", "pkg/sub", "./pkg/sub", "pkg/sub/..."}
	for _, pkg := range validPkgs {
		if err := ValidateEntryPackage(pkg); err != nil {
			t.Errorf("ValidateEntryPackage(%q) error = %v", pkg, err)
		}
	}

	if err := ValidateSafeRelativePath(string([]byte{0xff, 'a'})); err == nil {
		t.Error("ValidateSafeRelativePath accepted invalid UTF-8")
	}
}

func TestValidateJobFilesRejectsForbiddenLearnerTestFilenames(t *testing.T) {
	forbidden := []string{
		"foo_test.go",
		"pkg/bar_test.go",
		"test_solution.py",
		"solution_test.py",
		"solution.test.js",
		"solution.spec.js",
		"solution.test.mjs",
		"solution.spec.mjs",
		"solution.test.cjs",
		"solution.spec.cjs",
		"schema.sql",
		"seed.sql",
		"tests.sql",
		"assertions.json",
	}
	for _, name := range forbidden {
		err := ValidateJobFiles(
			[]execution.SourceFile{{Path: name, Content: "x"}},
			[]execution.SourceFile{{Path: "grader.txt", Content: "y"}},
		)
		if err == nil {
			t.Errorf("ValidateJobFiles accepted forbidden learner source file %q", name)
			continue
		}
		class, ok := execution.FailureClassOf(err)
		if !ok || class != execution.FailureInvalidContract {
			t.Errorf("ValidateJobFiles(%q) class = (%q, %v), want invalid_contract", name, class, ok)
		}
	}
}

func TestPrepareJobCgroupAndCheckCgroupRootRejectsNonCgroup2(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only cgroup v2 test")
	}
	root := t.TempDir()
	// Plain temp dir is NOT cgroup2fs: CheckCgroupRoot MUST fail closed!
	if err := CheckCgroupRoot(root); err == nil {
		t.Fatal("CheckCgroupRoot() accepted non-cgroup2 filesystem, want error")
	}

	// PrepareJobCgroup still writes control files cleanly in synthetic dir tests.
	cg, err := PrepareJobCgroup(root, execution.Limits{
		TimeoutMS:      5000,
		MemoryMB:       256,
		CPUMillicores:  500,
		PIDsLimit:      32,
		MaxOutputBytes: 65536,
	})
	if err != nil {
		t.Fatalf("PrepareJobCgroup() error = %v", err)
	}
	cgDir := cg.Dir()
	if cgDir == "" {
		t.Fatal("expected non-empty cgroup dir")
	}

	wantFiles := map[string]string{
		"memory.max":      "268435456\n",
		"memory.swap.max": "0\n",
		"pids.max":        "32\n",
		"cpu.max":         "50000 100000\n",
	}
	for file, want := range wantFiles {
		got, readErr := os.ReadFile(filepath.Join(cgDir, file))
		if readErr != nil {
			t.Fatalf("read %s: %v", file, readErr)
		}
		if string(got) != want {
			t.Errorf("%s = %q, want %q", file, string(got), want)
		}
	}

	if err := cg.Close(); err != nil {
		t.Fatalf("cg.Close() error = %v", err)
	}
	if _, err := os.Stat(cgDir); !os.IsNotExist(err) {
		t.Fatalf("expected cgroup dir %q to be deleted, stat err = %v", cgDir, err)
	}
}

func TestLinuxNamespacesPIDMountSeccompSiblingMaskingAndResultPipe(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only namespace test")
	}
	ok, probeErr := ProbeNamespaceSupport()
	if !ok {
		t.Skipf("unprivileged namespaces unavailable on host kernel: %v", probeErr)
	}

	pythonBin, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}

	baseTemp := t.TempDir()
	// Create a sibling job directory with secret file that MUST be invisible!
	siblingDir := filepath.Join(baseTemp, "stack-atlas-exec-sibling")
	if err := os.MkdirAll(siblingDir, 0o700); err != nil {
		t.Fatal(err)
	}
	siblingSecret := filepath.Join(siblingDir, "secret.txt")
	if err := os.WriteFile(siblingSecret, []byte("TOP-SECRET-SIBLING"), 0o600); err != nil {
		t.Fatal(err)
	}

	ws, err := MaterializeWorkspace(baseTemp, []execution.SourceFile{{Path: "seed.txt", Content: "immutable"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Cleanup() }()

	nonce, err := GenerateNonce()
	if err != nil {
		t.Fatal(err)
	}

	script := `
import ctypes, errno, os, sys
pid = os.getpid()
uid = os.getuid()
status = open("/proc/self/status").read()
nnp = [l for l in status.splitlines() if l.startswith("NoNewPrivs:")][0]
cap_eff = [l for l in status.splitlines() if l.startswith("CapEff:")][0]
cap_amb = [l for l in status.splitlines() if l.startswith("CapAmb:")][0]
proc_pids = [e for e in os.listdir("/proc") if e.isdigit()]
ro_write_blocked = False
try:
    with open("tamper.txt", "w") as f:
        f.write("pwn")
except OSError:
    ro_write_blocked = True

sibling_hidden = not os.path.exists(sys.argv[1])

libc = ctypes.CDLL(None, use_errno=True)
# CLONE_NEWUSER = 0x10000000; child seccomp-BPF MUST return EPERM.
rc = libc.unshare(0x10000000)
unshare_eperm = (rc == -1 and ctypes.get_errno() == errno.EPERM)

# Write authenticated payload to out-of-band fd=3.
os.write(3, (sys.argv[2] + "\n").encode("utf-8"))

print(f"PID={pid}")
print(f"UID={uid}")
print(nnp)
print(cap_eff)
print(cap_amb)
print(f"PROC_PIDS={','.join(sorted(proc_pids))}")
print(f"RO_BLOCKED={ro_write_blocked}")
print(f"SIBLING_HIDDEN={sibling_hidden}")
print(f"UNSHARE_EPERM={unshare_eperm}")
`
	limits := NormalizeLimits(execution.Limits{
		TimeoutMS:      5000,
		MemoryMB:       256,
		CPUMillicores:  500,
		PIDsLimit:      32,
		MaxOutputBytes: 16384,
	})
	res, err := Execute(context.Background(), ExecuteRequest{
		Binary:           pythonBin,
		Args:             []string{"-I", "-B", "-c", script, siblingSecret, nonce},
		WorkDir:          ws.WorkDir,
		SessionDir:       ws.SessionDir,
		BaseTempDir:      baseTemp,
		Env:              SanitizedBaseEnv(pythonBin, ws.HomeDir, ws.TmpDir),
		Limits:           limits,
		RLimits:          ComputeRLimits(limits, 1, 512),
		UseNamespaces:    true,
		ROBindPaths:      []string{ws.WorkDir},
		EnableResultPipe: true,
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if res.ExitCode != 0 {
		t.Fatalf("exit=%d stderr=%q stdout=%q", res.ExitCode, res.Stderr, res.Stdout)
	}
	for _, want := range []string{
		"PID=1",
		"UID=65534",
		"NoNewPrivs:\t1",
		"CapEff:\t0000000000000000",
		"CapAmb:\t0000000000000000",
		"PROC_PIDS=1",
		"RO_BLOCKED=True",
		"SIBLING_HIDDEN=True",
		"UNSHARE_EPERM=True",
	} {
		if !strings.Contains(res.Stdout, want) {
			t.Errorf("expected %q in stdout:\n%s", want, res.Stdout)
		}
	}
	if gotPipe := strings.TrimSpace(string(res.ResultPipeOutput)); gotPipe != nonce {
		t.Errorf("ResultPipeOutput = %q, want %q", gotPipe, nonce)
	}
}

func TestLinuxPIDNamespaceKillsSetsidDetachedGrandchildOnTimeout(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux-only PID namespace test")
	}
	ok, probeErr := ProbeNamespaceSupport()
	if !ok {
		t.Skipf("unprivileged namespaces unavailable on host kernel: %v", probeErr)
	}

	pythonBin, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not installed")
	}

	baseTemp := t.TempDir()
	ws, err := MaterializeWorkspace(baseTemp, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Cleanup() }()

	markerToken := fmt.Sprintf("stack-atlas-setsid-probe-%d", time.Now().UnixNano())
	script := `
import os, subprocess, sys, time
token = sys.argv[1]
grandchild_code = "import os, time; os.setsid(); time.sleep(60)"
subprocess.Popen([sys.executable, "-I", "-B", "-c", grandchild_code, token], start_new_session=True)
time.sleep(30)
`
	limits := NormalizeLimits(execution.Limits{
		TimeoutMS:      700,
		MemoryMB:       256,
		CPUMillicores:  500,
		PIDsLimit:      32,
		MaxOutputBytes: 16384,
	})
	res, err := Execute(context.Background(), ExecuteRequest{
		Binary:        pythonBin,
		Args:          []string{"-I", "-B", "-c", script, markerToken},
		WorkDir:       ws.WorkDir,
		SessionDir:    ws.SessionDir,
		BaseTempDir:   baseTemp,
		Env:           SanitizedBaseEnv(pythonBin, ws.HomeDir, ws.TmpDir),
		Limits:        limits,
		RLimits:       ComputeRLimits(limits, 1, 512),
		UseNamespaces: true,
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if !res.TimedOut {
		t.Fatalf("expected TimedOut=true, got %+v", res)
	}

	time.Sleep(150 * time.Millisecond)
	if hostProcContainsToken(markerToken) {
		t.Fatalf("setsid()-detached grandchild %q survived PID namespace kill!", markerToken)
	}
}

func hostProcContainsToken(token string) bool {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() || e.Name() == "" || e.Name()[0] < '0' || e.Name()[0] > '9' {
			continue
		}
		raw, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err == nil && strings.Contains(string(raw), token) {
			return true
		}
	}
	return false
}

func TestBoundedUTF8BufferTruncatesSafely(t *testing.T) {
	buf := NewBoundedUTF8Buffer(4)
	buf.WriteString("ab€")
	out, truncated := buf.Result()
	if !truncated || out != "ab" || !utf8.ValidString(out) {
		t.Fatalf("got (%q, %v), want (\"ab\", true)", out, truncated)
	}
}
