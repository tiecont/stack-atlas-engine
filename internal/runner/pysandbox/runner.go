package pysandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/isolation"
)

// RunnerName identifies the Python sandbox runner in normalized results.
const RunnerName = "pysandbox"

const minPythonASMB = 512

// Option configures a pysandbox Runner.
type Option func(*Runner)

// WithPythonBinary overrides the python3 binary path (defaults to "python3").
func WithPythonBinary(path string) Option {
	return func(r *Runner) {
		if path != "" {
			r.pythonBinary = path
		}
	}
}

// WithTempDirRoot overrides the parent directory used for ephemeral per-job workspaces.
func WithTempDirRoot(dir string) Option {
	return func(r *Runner) {
		r.tempDirRoot = dir
	}
}

// WithCgroupRoot enables optional per-job cgroups v2 sub-cgroup enforcement.
func WithCgroupRoot(dir string) Option {
	return func(r *Runner) {
		r.cgroupRoot = dir
	}
}

// WithAllowHostProcessFallback permits non-namespaced process-group fallback
// only when the host kernel blocks unprivileged user namespaces.
func WithAllowHostProcessFallback(allow bool) Option {
	return func(r *Runner) {
		r.allowHostProcessFallback = allow
	}
}

// WithMetrics attaches an observability Metrics collector.
func WithMetrics(metrics *observability.Metrics) Option {
	return func(r *Runner) {
		r.metrics = metrics
	}
}

// WithLogger attaches a structured logger.
func WithLogger(logger *slog.Logger) Option {
	return func(r *Runner) {
		r.logger = logger
	}
}

// Runner executes Python learner submissions using a hardened parent-supervisor
// / child-worker split inside Linux namespace, mount, seccomp, PR_SET_DUMPABLE=0,
// and rlimit isolation. Nonce and hidden tests are delivered once over fd=4
// (never in environment variables or learner-readable disk files), and fd=3 is
// held exclusively by the non-dumpable parent supervisor.
type Runner struct {
	pythonBinary             string
	tempDirRoot              string
	cgroupRoot               string
	allowHostProcessFallback bool
	metrics                  *observability.Metrics
	logger                   *slog.Logger

	probeOnce   sync.Once
	nsSupported bool
	nsProbeErr  error
	warnOnce    sync.Once
}

// New constructs a hardened Python sandbox runner.
func New(opts ...Option) *Runner {
	r := &Runner{pythonBinary: "python3"}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

func (r *Runner) checkNamespaces() (bool, error) {
	r.probeOnce.Do(func() {
		r.nsSupported, r.nsProbeErr = isolation.ProbeNamespaceSupport()
	})
	return r.nsSupported, r.nsProbeErr
}

// Ready verifies that python3, namespace isolation, and optional cgroups are ready.
func (r *Runner) Ready(_ context.Context) error {
	if _, err := exec.LookPath(r.pythonBinary); err != nil {
		return fmt.Errorf("python binary %q unavailable: %w", r.pythonBinary, err)
	}
	useNS, probeErr := r.checkNamespaces()
	if !useNS && !r.allowHostProcessFallback {
		return fmt.Errorf("sandbox namespace isolation unavailable: %w", probeErr)
	}
	return isolation.CheckCgroupRoot(r.cgroupRoot)
}

type pyControlFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

type pyControlPayload struct {
	Nonce      string          `json:"nonce"`
	WorkDir    string          `json:"work_dir"`
	WorkerPath string          `json:"worker_path"`
	TestFiles  []pyControlFile `json:"test_files"`
}

type pyHarnessVerdict struct {
	Nonce            string `json:"nonce"`
	Total            int    `json:"total"`
	Passed           int    `json:"passed"`
	Failed           int    `json:"failed"`
	Errors           int    `json:"errors"`
	Skipped          int    `json:"skipped"`
	Expected         int    `json:"expected"`
	CompileError     bool   `json:"compile_error"`
	AssertionFailure bool   `json:"assertion_failure"`
	RuntimeError     bool   `json:"runtime_error"`
	Diagnostic       string `json:"diagnostic,omitempty"`
}

func parsePyHarnessVerdict(raw []byte, expectedNonce string) (pyHarnessVerdict, bool) {
	for _, line := range bytes.Split(raw, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		var v pyHarnessVerdict
		if err := json.Unmarshal(trimmed, &v); err != nil {
			continue
		}
		if v.Nonce != "" && v.Nonce == expectedNonce {
			return v, true
		}
	}
	return pyHarnessVerdict{}, false
}

// Run executes a Python job in a fresh ephemeral sandbox.
func (r *Runner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	if err := ctx.Err(); err != nil {
		return execution.Result{}, isolation.TransientPlatformErr(err)
	}
	entryPkg, limits, err := validateJobForPython(job)
	if err != nil {
		return execution.Result{}, err
	}

	useNamespaces, probeErr := r.checkNamespaces()
	if !useNamespaces {
		if !r.allowHostProcessFallback {
			return execution.Result{}, isolation.PermanentPlatformErr(
				fmt.Errorf("sandbox namespace isolation unavailable and host fallback disabled: %w", probeErr),
			)
		}
		r.warnOnce.Do(func() {
			if r.logger != nil {
				r.logger.Warn("pysandbox running without Linux namespaces (host fallback active)", "error", probeErr)
			}
		})
	}

	pyBin, err := exec.LookPath(r.pythonBinary)
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("resolve python binary %q: %w", r.pythonBinary, err))
	}

	if job.IsScratchpad() {
		return r.runScratchpad(ctx, job, pyBin, entryPkg, limits, useNamespaces)
	}

	selectedTests, err := selectPythonGraderFiles(job.GraderSpec.TestFiles, entryPkg)
	if err != nil {
		return execution.Result{}, err
	}

	nonce, err := isolation.GenerateNonce()
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}

	setupStart := time.Now()
	// Materialize ONLY learner source files into ws.WorkDir.
	// Grader test files are NEVER written to disk — delivered once over fd=4.
	ws, err := isolation.MaterializeWorkspace(r.tempDirRoot, job.SourceFiles, nil)
	if err != nil {
		if _, ok := execution.FailureClassOf(err); ok {
			return execution.Result{}, err
		}
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}
	defer func() {
		if cleanErr := ws.Cleanup(); cleanErr != nil {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("pysandbox workspace cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		}
	}()

	harnessDir := filepath.Join(ws.SessionDir, "harness")
	if err := os.MkdirAll(harnessDir, 0o700); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("create pysandbox harness dir: %w", err))
	}
	supervisorPath := filepath.Join(harnessDir, "_stackatlas_supervisor.py")
	workerPath := filepath.Join(harnessDir, "_stackatlas_worker.py")
	if err := os.WriteFile(supervisorPath, []byte(pythonSupervisorScript), 0o600); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("write python supervisor: %w", err))
	}
	if err := os.WriteFile(workerPath, []byte(pythonWorkerScript), 0o600); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("write python worker: %w", err))
	}

	controlJSON, err := json.Marshal(pyControlPayload{
		Nonce:      nonce,
		WorkDir:    ws.WorkDir,
		WorkerPath: workerPath,
		TestFiles:  selectedTests,
	})
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("marshal python control payload: %w", err))
	}

	cpuCount := (limits.CPUMillicores + 999) / 1000
	if cpuCount < 1 {
		cpuCount = 1
	}
	// Zero secrets or test data in environment variables (/proc/self/environ is clean).
	env := append(
		isolation.SanitizedBaseEnv(pyBin, ws.HomeDir, ws.TmpDir),
		"PYTHONDONTWRITEBYTECODE=1",
		"PYTHONNOUSERSITE=1",
		"PYTHONUNBUFFERED=1",
	)

	r.metrics.ObserveSandboxStartup(time.Since(setupStart))
	execRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
		Binary:           pyBin,
		Args:             []string{"-I", "-B", supervisorPath},
		WorkDir:          ws.WorkDir,
		SessionDir:       ws.SessionDir,
		BaseTempDir:      r.tempDirRoot,
		Env:              env,
		Limits:           limits,
		RLimits:          isolation.ComputeRLimits(limits, cpuCount, minPythonASMB),
		UseNamespaces:    useNamespaces,
		ROBindPaths:      []string{ws.WorkDir, harnessDir},
		CgroupRoot:       r.cgroupRoot,
		EnableResultPipe: true,
		ControlPayload:   controlJSON,
		OnCleanupError: func(cleanErr error) {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("pysandbox cgroup cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		},
	})
	if err != nil {
		return execution.Result{}, err
	}

	verdict, ok := parsePyHarnessVerdict(execRes.ResultPipeOutput, nonce)
	summary, outcome, status, diag := classifyPythonVerdict(execRes, verdict, ok)

	stderrText := execRes.Stderr
	if diag != "" {
		if stderrText != "" && !strings.HasSuffix(stderrText, "\n") {
			stderrText += "\n"
		}
		stderrText += diag + "\n"
	}

	res := execution.Result{
		ExecutionID:     job.ExecutionID,
		SubmissionID:    job.SubmissionID,
		Runner:          RunnerName,
		Runtime:         job.Runtime,
		Outcome:         outcome,
		Status:          status,
		ExitCode:        execRes.ExitCode,
		Stdout:          execRes.Stdout,
		Stderr:          stderrText,
		StdoutTruncated: execRes.StdoutTruncated,
		StderrTruncated: execRes.StderrTruncated,
		DurationMS:      execRes.DurationMS,
		TestSummary:     summary,
	}
	if err := res.Validate(); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("invalid pysandbox result: %w", err))
	}
	return res, nil
}

func (r *Runner) runScratchpad(
	ctx context.Context,
	job execution.Job,
	pyBin string,
	entryPkg string,
	limits execution.Limits,
	useNamespaces bool,
) (execution.Result, error) {
	entryRel, ok := selectPythonScratchpadEntry(job.SourceFiles, entryPkg)
	if !ok {
		return execution.Result{}, isolation.InvalidContractErr(fmt.Errorf("missing learner Python source file for scratchpad execution"))
	}

	setupStart := time.Now()
	ws, err := isolation.MaterializeWorkspace(r.tempDirRoot, job.SourceFiles, nil)
	if err != nil {
		if _, ok := execution.FailureClassOf(err); ok {
			return execution.Result{}, err
		}
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}
	defer func() {
		if cleanErr := ws.Cleanup(); cleanErr != nil {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("pysandbox workspace cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		}
	}()

	harnessDir := filepath.Join(ws.SessionDir, "harness")
	if err := os.MkdirAll(harnessDir, 0o700); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("create pysandbox scratchpad harness dir: %w", err))
	}
	scratchpadPath := filepath.Join(harnessDir, "_stackatlas_scratchpad.py")
	if err := os.WriteFile(scratchpadPath, []byte(pythonScratchpadScript), 0o600); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("write python scratchpad runner: %w", err))
	}

	cpuCount := (limits.CPUMillicores + 999) / 1000
	if cpuCount < 1 {
		cpuCount = 1
	}
	env := append(
		isolation.SanitizedBaseEnv(pyBin, ws.HomeDir, ws.TmpDir),
		"PYTHONDONTWRITEBYTECODE=1",
		"PYTHONNOUSERSITE=1",
		"PYTHONUNBUFFERED=1",
	)

	var stdinBytes []byte
	if job.Stdin != "" {
		stdinBytes = []byte(job.Stdin)
	}

	r.metrics.ObserveSandboxStartup(time.Since(setupStart))
	execRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
		Binary:        pyBin,
		Args:          []string{"-I", "-B", scratchpadPath, ws.WorkDir, entryRel},
		WorkDir:       ws.WorkDir,
		SessionDir:    ws.SessionDir,
		BaseTempDir:   r.tempDirRoot,
		Env:           env,
		Stdin:         stdinBytes,
		Limits:        limits,
		RLimits:       isolation.ComputeRLimits(limits, cpuCount, minPythonASMB),
		UseNamespaces: useNamespaces,
		ROBindPaths:   []string{ws.WorkDir, harnessDir},
		CgroupRoot:    r.cgroupRoot,
		OnCleanupError: func(cleanErr error) {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("pysandbox cgroup cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		},
	})
	if err != nil {
		return execution.Result{}, err
	}

	outcome := execution.OutcomeFailed
	status := execution.StatusRuntimeError
	switch {
	case execRes.TimedOut:
		status = execution.StatusTimeout
	case execRes.Signaled:
		status = execution.StatusRuntimeError
	case execRes.ExitCode == 0:
		outcome = execution.OutcomeSucceeded
		status = execution.StatusPassed
	case execRes.ExitCode == 65 || strings.Contains(execRes.Stderr, "SyntaxError:") || strings.Contains(execRes.Stderr, "IndentationError:"):
		status = execution.StatusCompileError
	default:
		status = execution.StatusRuntimeError
	}

	res := execution.Result{
		ExecutionID:     job.ExecutionID,
		SubmissionID:    job.SubmissionID,
		Runner:          RunnerName,
		Runtime:         job.Runtime,
		Outcome:         outcome,
		Status:          status,
		ExitCode:        execRes.ExitCode,
		Stdout:          execRes.Stdout,
		Stderr:          execRes.Stderr,
		StdoutTruncated: execRes.StdoutTruncated,
		StderrTruncated: execRes.StderrTruncated,
		DurationMS:      execRes.DurationMS,
	}
	if err := res.Validate(); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("invalid pysandbox scratchpad result: %w", err))
	}
	return res, nil
}

func selectPythonScratchpadEntry(sourceFiles []execution.SourceFile, entryPkg string) (string, bool) {
	if strings.HasSuffix(strings.ToLower(entryPkg), ".py") {
		for _, f := range sourceFiles {
			if f.Path == entryPkg {
				return f.Path, true
			}
		}
	}
	for _, preferred := range []string{"main.py", "solution.py"} {
		for _, f := range sourceFiles {
			if f.Path == preferred || filepath.Base(f.Path) == preferred {
				return f.Path, true
			}
		}
	}
	for _, f := range sourceFiles {
		if strings.HasSuffix(strings.ToLower(f.Path), ".py") {
			return f.Path, true
		}
	}
	return "", false
}

func validateJobForPython(job execution.Job) (string, execution.Limits, error) {
	if err := job.Validate(); err != nil {
		return "", execution.Limits{}, isolation.InvalidContractErr(err)
	}
	if job.Runtime != execution.RuntimePython {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported runtime %q for pysandbox", job.Runtime))
	}
	if job.GraderSpec.Mode != "" && job.GraderSpec.Mode != execution.GraderModePythonUnittest {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported grader mode %q for pysandbox", job.GraderSpec.Mode))
	}
	if err := isolation.ValidateJobFiles(job.SourceFiles, job.GraderSpec.TestFiles); err != nil {
		return "", execution.Limits{}, err
	}
	entryPkg := job.GraderSpec.EntryPackage
	if entryPkg == "" {
		entryPkg = "."
	}
	if err := isolation.ValidateEntryPackage(entryPkg); err != nil {
		return "", execution.Limits{}, isolation.InvalidContractErr(err)
	}
	return entryPkg, isolation.NormalizeLimits(job.Limits), nil
}

func selectPythonGraderFiles(testFiles []execution.SourceFile, entryPkg string) ([]pyControlFile, error) {
	prefix := ""
	if entryPkg != "." && entryPkg != "./..." {
		rel := strings.TrimPrefix(entryPkg, "./")
		rel = strings.TrimSuffix(rel, "/...")
		if rel != "" {
			prefix = rel + "/"
		}
	}
	out := make([]pyControlFile, 0, len(testFiles))
	for _, tf := range testFiles {
		if prefix != "" && !strings.HasPrefix(tf.Path, prefix) && tf.Path != strings.TrimSuffix(prefix, "/") {
			continue
		}
		out = append(out, pyControlFile{Path: tf.Path, Content: tf.Content})
	}
	if prefix != "" && len(out) == 0 {
		return nil, isolation.InvalidContractErr(fmt.Errorf("entry_package %q matched no grader test files", entryPkg))
	}
	return out, nil
}

func classifyPythonVerdict(
	res isolation.ExecuteResult,
	v pyHarnessVerdict,
	verified bool,
) (execution.TestSummary, execution.Outcome, execution.Status, string) {
	if res.TimedOut {
		return execution.TestSummary{}, execution.OutcomeFailed, execution.StatusTimeout, ""
	}
	if res.Signaled || (!verified && (res.ExitCode < 0 || res.ExitCode >= 2)) {
		return execution.TestSummary{}, execution.OutcomeFailed, execution.StatusRuntimeError, ""
	}
	if !verified {
		return execution.TestSummary{}, execution.OutcomeFailed, execution.StatusFailed, "grader error: missing nonce-authenticated python verdict (possible early exit/spoofing)"
	}

	failed := v.Failed + v.Errors
	total := v.Total
	if total < v.Passed+failed {
		total = v.Passed + failed
	}
	summary := execution.TestSummary{
		Total:  total,
		Passed: v.Passed,
		Failed: failed,
	}

	if v.CompileError {
		return summary, execution.OutcomeFailed, execution.StatusCompileError, v.Diagnostic
	}
	if v.Total == 0 {
		diag := v.Diagnostic
		if diag == "" {
			diag = "grader error: 0 python tests executed (passing requires at least one verified unittest)"
		}
		if v.RuntimeError {
			return summary, execution.OutcomeFailed, execution.StatusRuntimeError, diag
		}
		return summary, execution.OutcomeFailed, execution.StatusFailed, diag
	}
	if v.Skipped > 0 {
		return summary, execution.OutcomeFailed, execution.StatusFailed, fmt.Sprintf("grader error: %d python test(s) skipped (zero skipped tests allowed for PASS)", v.Skipped)
	}
	if v.Expected > 0 && v.Total < v.Expected {
		return summary, execution.OutcomeFailed, execution.StatusFailed, fmt.Sprintf("grader error: only %d of %d expected python tests executed", v.Total, v.Expected)
	}
	if v.Failed == 0 && v.Errors == 0 && v.Passed == v.Total && res.ExitCode == 0 {
		return summary, execution.OutcomeSucceeded, execution.StatusPassed, ""
	}
	if v.RuntimeError && !v.AssertionFailure && v.Failed == 0 {
		return summary, execution.OutcomeFailed, execution.StatusRuntimeError, v.Diagnostic
	}
	return summary, execution.OutcomeFailed, execution.StatusFailed, v.Diagnostic
}

// pythonSupervisorScript runs as trusted PID 1 inside the sandbox:
//  1. Sets PR_SET_DUMPABLE=0 so untrusted children cannot open /proc/1/{mem,environ,fd}.
//  2. Reads nonce + hidden test bundle once from fd=4 and immediately closes fd=4.
//  3. Keeps Go's nonce and fd=3 exclusively inside PID 1 (never passed to child).
//  4. Spawns _stackatlas_worker.py with close_fds=True (only passing a private
//     internal report pipe) and feeds test files + a separate child token via stdin.
//  5. Validates child report token, exit code, and AST expected test count before
//     signing the final verdict with Go's nonce onto fd=3.
const pythonSupervisorScript = `import ast
import ctypes
import json
import os
import secrets
import subprocess
import sys

PR_SET_DUMPABLE = 4


def _set_non_dumpable():
    try:
        ctypes.CDLL(None).prctl(PR_SET_DUMPABLE, 0, 0, 0, 0)
    except Exception:
        pass


def _read_fd_all(fd, max_bytes=4 * 1024 * 1024):
    chunks = []
    total = 0
    while True:
        chunk = os.read(fd, 65536)
        if not chunk:
            break
        if total < max_bytes:
            chunks.append(chunk[: max_bytes - total])
            total += len(chunk)
    return b"".join(chunks)


def _is_test_py(path):
    base = os.path.basename(path)
    return base.endswith(".py") and (base.startswith("test_") or base.endswith("_test.py"))


def _count_expected_tests(test_files):
    expected = 0
    for tf in test_files:
        path = tf.get("path", "")
        if not _is_test_py(path):
            continue
        try:
            tree = ast.parse(tf.get("content", ""), filename=path)
        except Exception:
            continue
        for node in tree.body:
            if isinstance(node, ast.ClassDef):
                for item in node.body:
                    if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name.startswith("test"):
                        expected += 1
    return expected


def _write_verdict(nonce, payload):
    payload["nonce"] = nonce
    data = (json.dumps(payload) + "\n").encode("utf-8")
    try:
        os.write(3, data)
    except OSError:
        pass


def main():
    _set_non_dumpable()

    raw_ctrl = _read_fd_all(4)
    try:
        os.close(4)
    except OSError:
        pass

    ctrl = json.loads(raw_ctrl.decode("utf-8"))
    nonce = ctrl.get("nonce", "")
    work_dir = ctrl.get("work_dir", "")
    worker_path = ctrl.get("worker_path", "")
    test_files = ctrl.get("test_files") or []
    expected = _count_expected_tests(test_files)

    child_token = secrets.token_hex(32)
    rep_r, rep_w = os.pipe()
    os.set_inheritable(rep_w, True)

    child_payload = json.dumps({
        "work_dir": work_dir,
        "test_files": test_files,
        "child_token": child_token,
        "report_fd": rep_w,
    }).encode("utf-8")

    proc = subprocess.Popen(
        [sys.executable, "-I", "-B", worker_path],
        stdin=subprocess.PIPE,
        stdout=None,
        stderr=None,
        cwd=work_dir or None,
        close_fds=True,
        pass_fds=(rep_w,),
    )
    try:
        os.close(rep_w)
    except OSError:
        pass

    try:
        if proc.stdin is not None:
            proc.stdin.write(child_payload)
            proc.stdin.close()
    except OSError:
        pass

    raw_rep = _read_fd_all(rep_r, max_bytes=256 * 1024)
    try:
        os.close(rep_r)
    except OSError:
        pass

    rc = proc.wait()

    parsed = None
    non_empty_lines = 0
    matching_lines = 0
    for line in raw_rep.splitlines():
        trimmed = line.strip()
        if not trimmed:
            continue
        non_empty_lines += 1
        if not trimmed.startswith(b"{"):
            continue
        try:
            obj = json.loads(trimmed.decode("utf-8"))
        except Exception:
            continue
        if isinstance(obj, dict) and obj.get("token") == child_token:
            matching_lines += 1
            parsed = obj

    if non_empty_lines != 1 or matching_lines != 1 or parsed is None:
        parsed = None

    if parsed is None:
        _write_verdict(nonce, {
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 0,
            "skipped": 0,
            "expected": expected,
            "compile_error": False,
            "assertion_failure": False,
            "runtime_error": rc < 0 or rc >= 2,
            "diagnostic": "grader error: child python worker exited without emitting an authenticated report (possible ctypes._exit/early-exit bypass)",
        })
        os._exit(1)

    total = int(parsed.get("total", 0))
    passed = int(parsed.get("passed", 0))
    failed = int(parsed.get("failed", 0))
    errors = int(parsed.get("errors", 0))
    skipped = int(parsed.get("skipped", 0))
    compile_error = bool(parsed.get("compile_error", False))
    assertion_failure = bool(parsed.get("assertion_failure", False))
    runtime_error = bool(parsed.get("runtime_error", False))
    diag = str(parsed.get("diagnostic", ""))

    ok = (
        rc == 0
        and not compile_error
        and not runtime_error
        and total > 0
        and (expected == 0 or total >= expected)
        and failed == 0
        and errors == 0
        and skipped == 0
        and passed == total
    )

    _write_verdict(nonce, {
        "total": total,
        "passed": passed,
        "failed": failed,
        "errors": errors,
        "skipped": skipped,
        "expected": expected,
        "compile_error": compile_error,
        "assertion_failure": assertion_failure,
        "runtime_error": runtime_error,
        "diagnostic": diag,
    })
    os._exit(0 if ok else 1)


if __name__ == "__main__":
    main()
`

// pythonScratchpadScript runs a learner Python program in scratchpad mode with
// stdlib kept ahead of work_dir on sys.path while preserving sys.stdin verbatim.
const pythonScratchpadScript = `import os
import sys
import traceback


def _main():
    if len(sys.argv) < 3:
        sys.stderr.write("scratchpad error: missing entry script\n")
        sys.exit(2)
    work_dir = sys.argv[1]
    entry_rel = sys.argv[2]
    if work_dir and work_dir not in sys.path:
        sys.path.append(work_dir)
    entry_abs = os.path.join(work_dir, entry_rel)
    with open(entry_abs, "r", encoding="utf-8") as fh:
        src = fh.read()
    try:
        code = compile(src, entry_rel, "exec")
    except (SyntaxError, IndentationError):
        traceback.print_exc(file=sys.stderr)
        sys.exit(65)
    sys.argv = [entry_rel]
    globs = {"__name__": "__main__", "__file__": entry_abs}
    exec(code, globs)


if __name__ == "__main__":
    _main()
`

// pythonWorkerScript executes inside the isolated child subprocess:
//   - Never receives Go's nonce or fd=3 (closed via close_fds=True).
//   - Pre-compiles all hidden grader tests into code objects on the main thread
//     and deletes raw source strings (test_files) before any learner code runs.
//   - Captures unittest classes/methods (TextTestRunner, TextTestResult, TestLoader,
//     TestSuite, TestCase.run/__call__) and defines StrictResult BEFORE learner code
//     imports, defeating import-time unittest hijacking (P0-1).
//   - Freezes orig_asserts as an immutable tuple and records test events into an
//     append-only C queue.SimpleQueue with main-thread monotonic per-test-ID tracking (P0-2).
//   - Clears ctypes from sys.modules and installs a permanent PEP 578 sys.addaudithook
//     blocking sys._getframe, sys._current_frames, gc.get_objects, gc.get_referents,
//     ctypes.dlopen/dlsym, object.__getattr__ on tb_frame/f_locals/f_globals/f_back/
//     gi_frame/cr_frame/ag_frame, and os/posix fd operations targeting report_fd (P1-2).
//   - Runs grader/learner code in an isolated worker thread off _run_worker's stack.
const pythonWorkerScript = `def _execute_grader_suite(
    test_queue,
    orig_asserts_tuple,
    orig_tc_cls,
    sealed_tc_cls,
    orig_tc_run,
    orig_tc_call,
    orig_loader_cls,
    orig_suite_cls,
    orig_suite_run,
    orig_runner_cls,
    strict_result_cls,
    audit_err_cls,
    event_q,
    safe_print_exc,
    real_exec,
    real_type_setattr,
    register_suite_snapshot,
):
    import sys
    import types

    def restore_unittest_invariants():
        for name, fn, _ in orig_asserts_tuple:
            real_type_setattr(orig_tc_cls, name, fn)
            real_type_setattr(sealed_tc_cls, name, fn)
        real_type_setattr(orig_tc_cls, "run", orig_tc_run)
        real_type_setattr(orig_tc_cls, "__call__", orig_tc_call)
        real_type_setattr(sealed_tc_cls, "run", orig_tc_run)
        real_type_setattr(sealed_tc_cls, "__call__", orig_tc_call)
        real_type_setattr(orig_suite_cls, "run", orig_suite_run)

    loader = orig_loader_cls()
    suite = orig_suite_cls()
    compile_error = False
    import_runtime_error = False
    import_audit_blocked = False
    diag = ""

    while True:
        try:
            item = test_queue.get_nowait()
        except Exception:
            break
        kind, mod_name, code_obj = item
        del item
        if kind == "helper":
            if mod_name and mod_name not in sys.modules:
                helper_mod = types.ModuleType(mod_name)
                try:
                    real_exec(code_obj, helper_mod.__dict__)
                    sys.modules[mod_name] = helper_mod
                except Exception:
                    pass
            del code_obj
            continue
        if kind == "test":
            try:
                mod = types.ModuleType(mod_name)
                real_exec(code_obj, mod.__dict__)
                del code_obj
                restore_unittest_invariants()
                suite.addTests(loader.loadTestsFromModule(mod))
            except (SyntaxError, IndentationError) as exc:
                compile_error = True
                diag = f"{type(exc).__name__}: {exc}"
                safe_print_exc()
            except audit_err_cls as exc:
                import_audit_blocked = True
                diag = f"security audit blocked: {exc}"
                safe_print_exc()
            except Exception as exc:
                import_runtime_error = True
                diag = f"{type(exc).__name__}: {exc}"
                safe_print_exc()

    if compile_error:
        event_q.put(("compile_error", diag))
        return

    if import_audit_blocked:
        event_q.put(("import_audit_blocked", diag))
        return

    if import_runtime_error and suite.countTestCases() == 0:
        event_q.put(("import_runtime_error", diag))
        return

    restore_unittest_invariants()
    register_suite_snapshot(suite)
    runner = orig_runner_cls(stream=sys.stderr, verbosity=2, resultclass=strict_result_cls)
    result = runner.run(suite)
    if type(result) is not strict_result_cls:
        event_q.put(("tampered_runner", "grader error: unexpected test result type (possible runner hijack)"))
        return

    event_q.put(("done", bool(import_runtime_error), diag))


def _run_worker():
    import json
    import operator
    import os
    import queue
    import sys
    import threading
    import traceback
    import types
    import unittest
    import unittest.case as _unittest_case

    try:
        import posix as _posix_mod
    except ImportError:
        _posix_mod = None

    real_os_write = os.write
    real_os_close = os.close
    real_os_closerange = getattr(os, "closerange", None)
    real_os_dup = os.dup
    real_os_dup2 = os.dup2
    real_os_fdopen = os.fdopen
    real_os_fspath = os.fspath
    real_os_pwrite = getattr(os, "pwrite", None)
    real_os_writev = getattr(os, "writev", None)
    real_os_pwritev = getattr(os, "pwritev", None)
    real_os_sendfile = getattr(os, "sendfile", None)
    real_os_splice = getattr(os, "splice", None)
    real_os_copy_file_range = getattr(os, "copy_file_range", None)
    real_os_exit = os._exit
    real_op_index = operator.index
    real_json_dumps = json.dumps
    real_sys_audit = sys.audit
    real_traceback_print_exc = traceback.print_exc
    real_exec = exec
    real_type_setattr = type.__setattr__
    real_obj_setattr = object.__setattr__
    real_obj_getattribute = object.__getattribute__
    real_method_type = types.MethodType
    real_mapping_proxy = types.MappingProxyType
    os_path = os.path
    exec_suite_fn = _execute_grader_suite

    # Capture immutable unittest classes & methods BEFORE any learner code can import (P0-1).
    orig_TestCase = unittest.TestCase
    orig_TestCase_run = unittest.TestCase.run
    orig_TestCase_run_code = getattr(orig_TestCase_run, "__code__", None)
    orig_TestCase_call = unittest.TestCase.__call__
    orig_TestCase_call_code = getattr(orig_TestCase_call, "__code__", None)
    orig_TestCase_failure_exc = orig_TestCase.failureException
    orig_TestLoader = unittest.TestLoader
    orig_TestSuite = unittest.TestSuite
    orig_TestSuite_run = unittest.TestSuite.run
    orig_TextTestRunner = unittest.TextTestRunner
    orig_TextTestResult = unittest.TextTestResult

    orig_asserts_tuple = tuple(
        (name, fn, getattr(fn, "__code__", None))
        for name in dir(orig_TestCase)
        if (name.startswith("assert") or name in ("fail", "skipTest"))
        for fn in (getattr(orig_TestCase, name),)
    )
    sealed_bound_asserts = real_mapping_proxy(
        {name: fn for name, fn, _ in orig_asserts_tuple}
    )
    protected_tc_attrs = frozenset(name for name, _, _ in orig_asserts_tuple) | frozenset(
        ("run", "__call__", "debug", "subTest", "failureException", "__getattribute__")
    )

    raw = sys.stdin.buffer.read()
    try:
        sys.stdin.close()
    except Exception:
        pass

    cfg = json.loads(raw.decode("utf-8"))
    del raw

    work_dir = cfg.get("work_dir", "")
    test_files = cfg.get("test_files") or []
    child_token = cfg.get("child_token", "")
    report_fd = int(cfg.get("report_fd", -1))
    del cfg

    # Keep stdlib strictly ahead of learner workspace so learner files cannot shadow stdlib.
    if work_dir and work_dir not in sys.path:
        sys.path.append(work_dir)

    def is_test_py(path):
        base = os_path.basename(path)
        return base.endswith(".py") and (base.startswith("test_") or base.endswith("_test.py"))

    # Pre-compile all hidden grader tests on the main thread and immediately delete
    # raw source strings so plaintext hidden tests never exist on the worker thread stack (P0-2).
    test_queue = queue.SimpleQueue()
    precompile_error = None
    mod_idx = 0
    for tf in test_files:
        path = tf.get("path", "")
        content = tf.get("content", "")
        if not path.endswith(".py") or is_test_py(path):
            continue
        mod_name = os_path.splitext(os_path.basename(path))[0]
        if mod_name:
            try:
                test_queue.put(("helper", mod_name, compile(content, f"<grader:{path}>", "exec")))
            except Exception:
                pass
    for tf in test_files:
        path = tf.get("path", "")
        if not is_test_py(path):
            continue
        content = tf.get("content", "")
        mod_idx += 1
        mod_name = f"_stackatlas_grader_mod_{mod_idx}"
        try:
            test_queue.put(("test", mod_name, compile(content, f"<grader:{path}>", "exec")))
        except (SyntaxError, IndentationError) as exc:
            precompile_error = f"{type(exc).__name__}: {exc}"
    del test_files

    class ForbiddenExitError(RuntimeError):
        pass

    class AuditBlockedError(PermissionError):
        pass

    class _SealedTestCaseMeta(type):
        def __setattr__(cls, name, value):
            if name in protected_tc_attrs:
                raise AuditBlockedError(f"mutating unittest.TestCase.{name} is forbidden during grading")
            real_type_setattr(cls, name, value)

        def __delattr__(cls, name):
            if name in protected_tc_attrs:
                raise AuditBlockedError(f"deleting unittest.TestCase.{name} is forbidden during grading")
            type.__delattr__(cls, name)

    _sealed_ns = {name: fn for name, fn, _ in orig_asserts_tuple}
    _sealed_ns["run"] = orig_TestCase_run
    _sealed_ns["__call__"] = orig_TestCase_call

    def _sealed_instance_setattr(self, name, value):
        if name in protected_tc_attrs:
            raise AuditBlockedError(f"mutating TestCase instance attribute {name} is forbidden during grading")
        real_obj_setattr(self, name, value)

    def _sealed_getattribute(self, name):
        if name in sealed_bound_asserts:
            inst_dict = real_obj_getattribute(self, "__dict__")
            if name in inst_dict:
                raise AuditBlockedError(f"tampered TestCase instance attribute {name}")
            for cls in type(self).__mro__:
                if cls is _SealedTestCase or cls is orig_TestCase:
                    break
                if name in cls.__dict__:
                    raise AuditBlockedError(f"tampered TestCase subclass attribute {name}")
            return real_method_type(sealed_bound_asserts[name], self)
        return real_obj_getattribute(self, name)

    _sealed_ns["__setattr__"] = _sealed_instance_setattr
    _sealed_ns["__getattribute__"] = _sealed_getattribute
    _SealedTestCase = _SealedTestCaseMeta("TestCase", (orig_TestCase,), _sealed_ns)
    del _sealed_ns
    unittest.TestCase = _SealedTestCase
    _unittest_case.TestCase = _SealedTestCase

    def blocked_exit(*args, **kwargs):
        raise ForbiddenExitError("calling sys.exit/os._exit is forbidden during grading")

    os._exit = blocked_exit
    sys.exit = blocked_exit
    if _posix_mod is not None and hasattr(_posix_mod, "_exit"):
        _posix_mod._exit = blocked_exit

    # Lock Python 3.12+ sys.monitoring (which emits zero PEP 578 audit events) at C level
    # by claiming all 6 tool IDs 0..5, blocking its APIs, and clearing sys.monitoring (R5-PY-P0-1).
    _mon = getattr(sys, "monitoring", None)
    if _mon is not None:
        _use_tool_id = getattr(_mon, "use_tool_id", None)
        if callable(_use_tool_id):
            for _tid in range(6):
                try:
                    _use_tool_id(_tid, f"_sa_lock_{_tid}")
                except Exception:
                    pass

        def _blocked_monitoring(*args, **kwargs):
            raise AuditBlockedError("sys.monitoring is forbidden during grading")

        for _mname in (
            "use_tool_id",
            "free_tool_id",
            "clear_tool_id",
            "register_callback",
            "set_events",
            "set_local_events",
            "restart_events",
        ):
            if hasattr(_mon, _mname):
                try:
                    setattr(_mon, _mname, _blocked_monitoring)
                except Exception:
                    pass
        try:
            sys.monitoring = None
        except Exception:
            pass
    del _mon

    in_trusted_emit = False
    in_trusted_tb = False

    def _is_report_fd(val):
        if isinstance(val, bool):
            return False
        if isinstance(val, int):
            return val == report_fd
        try:
            return real_op_index(val) == report_fd
        except TypeError:
            return False

    protected_fd_paths = frozenset((
        f"/proc/self/fd/{report_fd}",
        f"/proc/{os.getpid()}/fd/{report_fd}",
        f"/dev/fd/{report_fd}",
    ))
    blocked_audit_events = frozenset((
        "sys._getframe",
        "sys._getframemodulename",
        "sys._current_frames",
        "sys._current_exceptions",
        "sys.settrace",
        "sys.setprofile",
        "sys.set_asyncgen_hooks_firstiter",
        "sys.set_asyncgen_hooks_finalizer",
        "gc.get_objects",
        "gc.get_referents",
        "gc.get_referrers",
        "ctypes.dlopen",
        "ctypes.dlsym",
        "ctypes.dlsym/handle",
        "ctypes.call_function",
        "ctypes.call_function/pointer",
    ))
    blocked_frame_attrs = frozenset((
        "tb_frame",
        "f_locals",
        "f_globals",
        "f_builtins",
        "f_back",
        "gi_frame",
        "cr_frame",
        "ag_frame",
    ))
    blocked_setattr_names = frozenset((
        "__code__",
    ))

    def _audit_hook(event, args):
        if event in blocked_audit_events:
            raise AuditBlockedError(f"forbidden audit event: {event}")
        if event == "object.__getattr__" and len(args) >= 2:
            if not in_trusted_tb and args[1] in blocked_frame_attrs:
                raise AuditBlockedError(f"forbidden frame inspection via {args[1]}")
        if event == "object.__setattr__" and len(args) >= 2:
            if args[1] in blocked_setattr_names:
                raise AuditBlockedError(f"forbidden function bytecode mutation via {args[1]}")
        if not in_trusted_emit and report_fd >= 0:
            if event in ("os.write", "os.pwrite", "os.writev", "os.pwritev", "os.dup", "os.dup2", "os.close"):
                if args and (_is_report_fd(args[0]) or (event == "os.dup2" and len(args) > 1 and _is_report_fd(args[1]))):
                    raise AuditBlockedError(f"forbidden report_fd access via {event}")
            elif event == "open" and args:
                target = args[0]
                if _is_report_fd(target):
                    raise AuditBlockedError("forbidden open of report_fd")
                if not isinstance(target, (str, bytes)):
                    try:
                        target = real_os_fspath(target)
                    except TypeError:
                        target = None
                if isinstance(target, (str, bytes)):
                    t_str = target.decode("utf-8", "ignore") if isinstance(target, bytes) else target
                    norm = os_path.normpath(t_str)
                    if norm in protected_fd_paths or norm.endswith(f"/fd/{report_fd}"):
                        raise AuditBlockedError("forbidden open of report_fd path")

    def _guard_fd_op(op_name, fd, extra_fd=None):
        if not in_trusted_emit and report_fd >= 0:
            if _is_report_fd(fd) or (extra_fd is not None and _is_report_fd(extra_fd)):
                real_sys_audit(op_name, fd)
                raise AuditBlockedError(f"forbidden report_fd access via {op_name}")

    def guarded_write(fd, data):
        _guard_fd_op("os.write", fd)
        return real_os_write(fd, data)

    def guarded_dup(fd):
        _guard_fd_op("os.dup", fd)
        return real_os_dup(fd)

    def guarded_dup2(fd, fd2, inheritable=True):
        _guard_fd_op("os.dup2", fd, fd2)
        return real_os_dup2(fd, fd2, inheritable)

    def guarded_close(fd):
        _guard_fd_op("os.close", fd)
        return real_os_close(fd)

    guarded_closerange = None
    if real_os_closerange is not None:
        def guarded_closerange(fd_low, fd_high):
            if not in_trusted_emit and report_fd >= 0:
                try:
                    lo = real_op_index(fd_low)
                    hi = real_op_index(fd_high)
                except TypeError:
                    lo, hi = 0, 0
                if lo <= report_fd < hi:
                    real_sys_audit("os.close", report_fd)
                    raise AuditBlockedError("forbidden report_fd access via os.closerange")
            return real_os_closerange(fd_low, fd_high)

    def guarded_fdopen(fd, *args, **kwargs):
        _guard_fd_op("os.write", fd)
        return real_os_fdopen(fd, *args, **kwargs)

    guarded_pwrite = None
    if real_os_pwrite is not None:
        def guarded_pwrite(fd, data, offset):
            _guard_fd_op("os.pwrite", fd)
            return real_os_pwrite(fd, data, offset)

    guarded_writev = None
    if real_os_writev is not None:
        def guarded_writev(fd, buffers):
            _guard_fd_op("os.writev", fd)
            return real_os_writev(fd, buffers)

    guarded_pwritev = None
    if real_os_pwritev is not None:
        def guarded_pwritev(fd, buffers, offset, flags=0):
            _guard_fd_op("os.pwritev", fd)
            return real_os_pwritev(fd, buffers, offset, flags)

    guarded_sendfile = None
    if real_os_sendfile is not None:
        def guarded_sendfile(out_fd, in_fd, offset, count, *args, **kwargs):
            _guard_fd_op("os.write", out_fd, in_fd)
            return real_os_sendfile(out_fd, in_fd, offset, count, *args, **kwargs)

    guarded_splice = None
    if real_os_splice is not None:
        def guarded_splice(src, dst, count, *args, **kwargs):
            _guard_fd_op("os.write", dst, src)
            return real_os_splice(src, dst, count, *args, **kwargs)

    guarded_copy_file_range = None
    if real_os_copy_file_range is not None:
        def guarded_copy_file_range(src, dst, count, *args, **kwargs):
            _guard_fd_op("os.write", dst, src)
            return real_os_copy_file_range(src, dst, count, *args, **kwargs)

    # Guard BOTH os and underlying posix C module against report_fd smuggling (P1-2).
    for _target_mod in (os, _posix_mod):
        if _target_mod is None:
            continue
        _target_mod.write = guarded_write
        _target_mod.dup = guarded_dup
        _target_mod.dup2 = guarded_dup2
        _target_mod.close = guarded_close
        if guarded_closerange is not None and hasattr(_target_mod, "closerange"):
            _target_mod.closerange = guarded_closerange
        if guarded_pwrite is not None and hasattr(_target_mod, "pwrite"):
            _target_mod.pwrite = guarded_pwrite
        if guarded_writev is not None and hasattr(_target_mod, "writev"):
            _target_mod.writev = guarded_writev
        if guarded_pwritev is not None and hasattr(_target_mod, "pwritev"):
            _target_mod.pwritev = guarded_pwritev
        if guarded_sendfile is not None and hasattr(_target_mod, "sendfile"):
            _target_mod.sendfile = guarded_sendfile
        if guarded_splice is not None and hasattr(_target_mod, "splice"):
            _target_mod.splice = guarded_splice
        if guarded_copy_file_range is not None and hasattr(_target_mod, "copy_file_range"):
            _target_mod.copy_file_range = guarded_copy_file_range
    os.fdopen = guarded_fdopen

    def emit_report(payload):
        nonlocal in_trusted_emit
        payload["token"] = child_token
        data = (real_json_dumps(payload) + "\n").encode("utf-8")
        in_trusted_emit = True
        try:
            real_os_write(report_fd, data)
            real_os_close(report_fd)
        except OSError:
            pass
        finally:
            in_trusted_emit = False

    def safe_print_exc():
        nonlocal in_trusted_tb
        in_trusted_tb = True
        try:
            real_traceback_print_exc(file=sys.stderr)
        finally:
            in_trusted_tb = False

    if precompile_error is not None:
        emit_report({
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 0,
            "skipped": 0,
            "compile_error": True,
            "assertion_failure": False,
            "runtime_error": False,
            "diagnostic": precompile_error,
        })
        real_os_exit(1)

    event_q = queue.SimpleQueue()
    expected_tests_snapshot = None

    def register_suite_snapshot(suite):
        nonlocal expected_tests_snapshot
        snap = {}
        def _walk(s):
            for item in s:
                if isinstance(item, orig_TestSuite):
                    _walk(item)
                else:
                    cls = type(item)
                    mname = getattr(item, "_testMethodName", "")
                    mfn = getattr(cls, mname, None) if mname else None
                    mcode = getattr(mfn, "__code__", None)
                    snap[id(item)] = (
                        cls,
                        mname,
                        mfn,
                        mcode,
                        getattr(cls, "failureException", orig_TestCase_failure_exc),
                        getattr(cls, "setUp", None),
                        getattr(cls, "tearDown", None),
                    )
        _walk(suite)
        expected_tests_snapshot = real_mapping_proxy(snap)

    def _restore_asserts():
        for name, fn, _ in orig_asserts_tuple:
            real_type_setattr(orig_TestCase, name, fn)
            real_type_setattr(_SealedTestCase, name, fn)
        real_type_setattr(orig_TestCase, "run", orig_TestCase_run)
        real_type_setattr(orig_TestCase, "__call__", orig_TestCase_call)
        real_type_setattr(_SealedTestCase, "run", orig_TestCase_run)
        real_type_setattr(_SealedTestCase, "__call__", orig_TestCase_call)
        real_type_setattr(_SealedTestCase, "__getattribute__", _sealed_getattribute)

    def _asserts_intact(test):
        tcls = type(test)
        if orig_TestCase.run is not orig_TestCase_run or _SealedTestCase.run is not orig_TestCase_run:
            return False
        if getattr(orig_TestCase_run, "__code__", None) is not orig_TestCase_run_code:
            return False
        if orig_TestCase.__call__ is not orig_TestCase_call or _SealedTestCase.__call__ is not orig_TestCase_call:
            return False
        if getattr(orig_TestCase_call, "__code__", None) is not orig_TestCase_call_code:
            return False
        if getattr(tcls, "run", None) is not orig_TestCase_run:
            return False
        if getattr(tcls, "__call__", None) is not orig_TestCase_call:
            return False
        if getattr(tcls, "__getattribute__", None) is not _sealed_getattribute:
            return False
        inst_dict = real_obj_getattribute(test, "__dict__")
        # Check every subclass in type(test).__mro__ above _SealedTestCase against type.__setattr__ overrides (R5-PY-P0-1).
        for cls in tcls.__mro__:
            if cls is _SealedTestCase or cls is orig_TestCase:
                break
            cls_dict = cls.__dict__
            if "__getattribute__" in cls_dict or "run" in cls_dict or "__call__" in cls_dict:
                return False
            for name, _, _ in orig_asserts_tuple:
                if name in cls_dict:
                    return False
        for name, fn, orig_code in orig_asserts_tuple:
            if name in inst_dict:
                return False
            if getattr(orig_TestCase, name, None) is not fn:
                return False
            if getattr(_SealedTestCase, name, None) is not fn:
                return False
            if getattr(tcls, name, None) is not fn:
                return False
            if getattr(fn, "__code__", None) is not orig_code:
                return False
        if expected_tests_snapshot is not None:
            exp = expected_tests_snapshot.get(id(test))
            if exp is None:
                return False
            exp_cls, exp_mname, exp_mfn, exp_mcode, exp_fail_exc, exp_setup, exp_teardown = exp
            if tcls is not exp_cls:
                return False
            if getattr(test, "_testMethodName", "") != exp_mname:
                return False
            if exp_mname in inst_dict:
                return False
            cur_mfn = getattr(tcls, exp_mname, None)
            if cur_mfn is not exp_mfn or getattr(cur_mfn, "__code__", None) is not exp_mcode:
                return False
            if getattr(tcls, "failureException", None) is not exp_fail_exc:
                return False
            if getattr(tcls, "setUp", None) is not exp_setup or getattr(tcls, "tearDown", None) is not exp_teardown:
                return False
        return True

    # Define StrictResult upfront before learner code can run (P0-1 + P0-2 + R5-PY-P0-1).
    class StrictResult(orig_TextTestResult):
        def __init__(self, stream, descriptions, verbosity):
            super().__init__(stream, descriptions, verbosity)

        def _exc_info_to_string(self, err, test):
            nonlocal in_trusted_tb
            in_trusted_tb = True
            try:
                return super()._exc_info_to_string(err, test)
            finally:
                in_trusted_tb = False

        def startTest(self, test):
            tid = str(test.id())
            if not _asserts_intact(test):
                event_q.put(("tampered_runner", f"grader error: unittest class/method tampered before {tid}"))
            _restore_asserts()
            inst_dict = real_obj_getattribute(test, "__dict__")
            for name, _, _ in orig_asserts_tuple:
                if name in inst_dict:
                    del inst_dict[name]
            event_q.put(("start", id(test), tid))
            super().startTest(test)

        def addSuccess(self, test):
            tid = str(test.id())
            if not _asserts_intact(test):
                _restore_asserts()
                event_q.put(("tampered_runner", f"grader error: unittest.TestCase assertions or test method tampered during {tid}"))
                super().addFailure(test, (AssertionError, AssertionError("unittest assertions tampered"), None))
                return
            _restore_asserts()
            event_q.put(("pass", id(test), tid))
            super().addSuccess(test)

        def addFailure(self, test, err):
            event_q.put(("fail", id(test), str(test.id())))
            super().addFailure(test, err)

        def addError(self, test, err):
            tid = str(test.id())
            if err and isinstance(err[1], AuditBlockedError):
                event_q.put(("error_audit", id(test), tid, f"security audit blocked: {err[1]}"))
            elif err and isinstance(err[1], AssertionError):
                event_q.put(("fail", id(test), tid))
            else:
                event_q.put(("error_runtime", id(test), tid, f"{type(err[1]).__name__}: {err[1]}" if err and err[1] else ""))
            super().addError(test, err)

        def addSkip(self, test, reason):
            event_q.put(("skip", id(test), str(test.id())))
            super().addSkip(test, reason)

        def addUnexpectedSuccess(self, test):
            event_q.put(("fail", id(test), str(test.id())))
            super().addUnexpectedSuccess(test)

    # Clear ctypes from sys.modules and scrub __main__ BEFORE loading any learner/grader code.
    for _mod_name in list(sys.modules):
        if _mod_name == "ctypes" or _mod_name == "_ctypes" or _mod_name.startswith("ctypes."):
            sys.modules.pop(_mod_name, None)

    main_mod = sys.modules.get("__main__")
    if main_mod is not None:
        main_mod.__dict__.clear()

    # Install permanent PEP 578 audit hook before importing learner or grader code.
    sys.addaudithook(_audit_hook)

    worker_thread = threading.Thread(
        target=exec_suite_fn,
        args=(
            test_queue,
            orig_asserts_tuple,
            orig_TestCase,
            _SealedTestCase,
            orig_TestCase_run,
            orig_TestCase_call,
            orig_TestLoader,
            orig_TestSuite,
            orig_TestSuite_run,
            orig_TextTestRunner,
            StrictResult,
            AuditBlockedError,
            event_q,
            safe_print_exc,
            real_exec,
            real_type_setattr,
            register_suite_snapshot,
        ),
        daemon=False,
    )
    worker_thread.start()
    worker_thread.join()

    # Monotonically aggregate append-only event_q on the main thread (P0-2).
    started_keys = set()
    passed_keys = set()
    failed_keys = set()
    error_keys = set()
    skipped_keys = set()
    compile_error = False
    import_runtime_error = False
    audit_blocked = False
    tampered = False
    saw_done = False
    diag = ""

    while True:
        try:
            ev = event_q.get_nowait()
        except Exception:
            break
        if type(ev) is not tuple or not ev:
            continue
        kind = ev[0]
        if kind == "compile_error":
            compile_error = True
            diag = str(ev[1])
        elif kind == "import_audit_blocked":
            audit_blocked = True
            diag = str(ev[1])
        elif kind == "import_runtime_error":
            import_runtime_error = True
            diag = str(ev[1])
        elif kind == "tampered_runner":
            tampered = True
            diag = str(ev[1])
        elif kind == "start" and len(ev) == 3:
            started_keys.add((ev[1], ev[2]))
        elif kind == "pass" and len(ev) == 3:
            key = (ev[1], ev[2])
            if key in started_keys and key not in failed_keys and key not in error_keys and key not in skipped_keys:
                passed_keys.add(key)
        elif kind == "fail" and len(ev) == 3:
            key = (ev[1], ev[2])
            passed_keys.discard(key)
            failed_keys.add(key)
        elif kind == "error_audit" and len(ev) == 4:
            key = (ev[1], ev[2])
            passed_keys.discard(key)
            error_keys.add(key)
            audit_blocked = True
            if not diag:
                diag = str(ev[3])
        elif kind == "error_runtime" and len(ev) == 4:
            key = (ev[1], ev[2])
            passed_keys.discard(key)
            error_keys.add(key)
            if not diag and ev[3]:
                diag = str(ev[3])
        elif kind == "skip" and len(ev) == 3:
            key = (ev[1], ev[2])
            passed_keys.discard(key)
            skipped_keys.add(key)
        elif kind == "done" and len(ev) == 3:
            saw_done = True
            if ev[1]:
                import_runtime_error = True
            if not diag and ev[2]:
                diag = str(ev[2])

    if compile_error:
        emit_report({
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 0,
            "skipped": 0,
            "compile_error": True,
            "assertion_failure": False,
            "runtime_error": False,
            "diagnostic": diag,
        })
        real_os_exit(1)

    if tampered or (audit_blocked and len(started_keys) == 0):
        emit_report({
            "total": 0,
            "passed": 0,
            "failed": 1,
            "errors": 0,
            "skipped": 0,
            "compile_error": False,
            "assertion_failure": True,
            "runtime_error": False,
            "diagnostic": diag or "security policy violation",
        })
        real_os_exit(1)

    if import_runtime_error and len(started_keys) == 0:
        emit_report({
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 1,
            "skipped": 0,
            "compile_error": False,
            "assertion_failure": False,
            "runtime_error": True,
            "diagnostic": diag,
        })
        real_os_exit(1)

    if not saw_done:
        emit_report({
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 0,
            "skipped": 0,
            "compile_error": False,
            "assertion_failure": False,
            "runtime_error": True,
            "diagnostic": "grader error: python test execution thread terminated without producing a verdict",
        })
        real_os_exit(1)

    passed = len(passed_keys)
    failed = len(failed_keys)
    errors = len(error_keys)
    skipped = len(skipped_keys)
    total = len(started_keys)
    if total < passed + failed + errors + skipped:
        total = passed + failed + errors + skipped
    assertion_failure = failed > 0 or audit_blocked
    runtime_error = (errors > 0 or import_runtime_error) and not audit_blocked

    emit_report({
        "total": total,
        "passed": passed,
        "failed": failed,
        "errors": errors,
        "skipped": skipped,
        "compile_error": False,
        "assertion_failure": assertion_failure,
        "runtime_error": runtime_error,
        "diagnostic": diag,
    })
    ok = (
        not runtime_error
        and not assertion_failure
        and total > 0
        and failed == 0
        and errors == 0
        and skipped == 0
        and passed == total
    )
    real_os_exit(0 if ok else 1)


if __name__ == "__main__":
    _run_worker()
`
