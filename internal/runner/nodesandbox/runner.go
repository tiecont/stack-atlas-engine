package nodesandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/isolation"
)

// RunnerName identifies the Node.js sandbox runner in normalized results.
const RunnerName = "nodesandbox"

// V8 reserves a multi-GiB virtual address cage; combine with --max-old-space-size
// so RSS stays bounded while V8 startup succeeds cleanly.
const minNodeASMB = 4096

var staticNodeTestNameRegex = regexp.MustCompile(`(?:^|[^.\w$])(?:test|it)\s*\(\s*(?:'([^'\\\r\n]+)'|"([^"\\\r\n]+)")`)

// Option configures a nodesandbox Runner.
type Option func(*Runner)

// WithNodeBinary overrides the node binary path (defaults to "node").
func WithNodeBinary(path string) Option {
	return func(r *Runner) {
		if path != "" {
			r.nodeBinary = path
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

// Runner executes JavaScript learner submissions via a hardened parent-supervisor
// / child-worker node:test split inside Linux namespace, mount, seccomp, and
// rlimit isolation. Hidden grader test files are NEVER written to ws.WorkDir or
// disk; nonce and tests are delivered once over fd=4 (zero secrets in env), and
// fd=3 is held exclusively by the parent supervisor while tests load in-memory
// via node:module registerHooks.
type Runner struct {
	nodeBinary               string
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

// New constructs a hardened Node.js sandbox runner.
func New(opts ...Option) *Runner {
	r := &Runner{nodeBinary: "node"}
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

// Ready verifies that node, namespace isolation, and optional cgroups are ready.
func (r *Runner) Ready(_ context.Context) error {
	if _, err := exec.LookPath(r.nodeBinary); err != nil {
		return fmt.Errorf("node binary %q unavailable: %w", r.nodeBinary, err)
	}
	useNS, probeErr := r.checkNamespaces()
	if !useNS && !r.allowHostProcessFallback {
		return fmt.Errorf("sandbox namespace isolation unavailable: %w", probeErr)
	}
	return isolation.CheckCgroupRoot(r.cgroupRoot)
}

type nodeControlFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

type nodeControlPayload struct {
	Nonce         string            `json:"nonce"`
	WorkDir       string            `json:"work_dir"`
	WorkerPath    string            `json:"worker_path"`
	MaxOldSpaceMB int               `json:"max_old_space_mb"`
	TestFiles     []nodeControlFile `json:"test_files"`
}

type nodeHarnessVerdict struct {
	Nonce           string   `json:"nonce"`
	Total           int      `json:"total"`
	Passed          int      `json:"passed"`
	Failed          int      `json:"failed"`
	Skipped         int      `json:"skipped"`
	Cancelled       int      `json:"cancelled"`
	PassedNames     []string `json:"passed_names"`
	SyntaxError     bool     `json:"syntax_error"`
	FileLoadFailure bool     `json:"file_load_failure"`
	RuntimeError    bool     `json:"runtime_error"`
	Diagnostic      string   `json:"diagnostic,omitempty"`
}

func parseNodeHarnessVerdict(raw []byte, expectedNonce string) (nodeHarnessVerdict, bool) {
	for _, line := range bytes.Split(raw, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		var v nodeHarnessVerdict
		if err := json.Unmarshal(trimmed, &v); err != nil {
			continue
		}
		if v.Nonce != "" && v.Nonce == expectedNonce {
			return v, true
		}
	}
	return nodeHarnessVerdict{}, false
}

// Run executes a JavaScript job in a fresh ephemeral sandbox.
func (r *Runner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	if err := ctx.Err(); err != nil {
		return execution.Result{}, isolation.TransientPlatformErr(err)
	}
	entryPkg, limits, err := validateJobForNode(job)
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
				r.logger.Warn("nodesandbox running without Linux namespaces (host fallback active)", "error", probeErr)
			}
		})
	}

	nodeBin, err := exec.LookPath(r.nodeBinary)
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("resolve node binary %q: %w", r.nodeBinary, err))
	}

	if job.IsScratchpad() {
		return r.runScratchpad(ctx, job, nodeBin, entryPkg, limits, useNamespaces)
	}

	testFiles := selectGraderTestFiles(job.GraderSpec.TestFiles, entryPkg)
	if len(testFiles) == 0 {
		return execution.Result{}, isolation.InvalidContractErr(fmt.Errorf("no runnable JavaScript grader test files found"))
	}

	nonce, err := isolation.GenerateNonce()
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}

	setupStart := time.Now()
	// Materialize ONLY learner SourceFiles into ws.WorkDir.
	// Grader test files are NEVER written to disk — delivered once over fd=4 and
	// loaded in-memory via node:module registerHooks!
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
				r.logger.Error("nodesandbox workspace cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		}
	}()

	harnessDir := filepath.Join(ws.SessionDir, "harness")
	if err := os.MkdirAll(harnessDir, 0o700); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("create node harness dir: %w", err))
	}
	supervisorPath := filepath.Join(harnessDir, "_stackatlas_supervisor.mjs")
	workerPath := filepath.Join(harnessDir, "_stackatlas_worker.mjs")
	if err := os.WriteFile(supervisorPath, []byte(nodeSupervisorScript), 0o600); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("write node supervisor: %w", err))
	}
	if err := os.WriteFile(workerPath, []byte(nodeWorkerScript), 0o600); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("write node worker: %w", err))
	}

	selectedSet := make(map[string]struct{}, len(testFiles))
	for _, tf := range testFiles {
		selectedSet[tf] = struct{}{}
	}
	controlFiles := make([]nodeControlFile, 0, len(testFiles))
	for _, tf := range job.GraderSpec.TestFiles {
		if _, ok := selectedSet[tf.Path]; !ok {
			continue
		}
		controlFiles = append(controlFiles, nodeControlFile{
			Path:    tf.Path,
			Content: tf.Content,
		})
	}
	expectedNames := extractStaticNodeTestNames(job.GraderSpec.TestFiles, selectedSet)

	controlJSON, err := json.Marshal(nodeControlPayload{
		Nonce:         nonce,
		WorkDir:       ws.WorkDir,
		WorkerPath:    workerPath,
		MaxOldSpaceMB: limits.MemoryMB,
		TestFiles:     controlFiles,
	})
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("marshal node control payload: %w", err))
	}

	cpuCount := (limits.CPUMillicores + 999) / 1000
	if cpuCount < 1 {
		cpuCount = 1
	}

	args := []string{
		"--max-old-space-size=64",
		supervisorPath,
	}

	// Zero secrets or hidden test metadata in environment variables (/proc/self/environ is clean).
	env := append(
		isolation.SanitizedBaseEnv(nodeBin, ws.HomeDir, ws.TmpDir),
		"NO_COLOR=1",
		"NODE_NO_WARNINGS=1",
	)

	r.metrics.ObserveSandboxStartup(time.Since(setupStart))
	execRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
		Binary:           nodeBin,
		Args:             args,
		WorkDir:          ws.WorkDir,
		SessionDir:       ws.SessionDir,
		BaseTempDir:      r.tempDirRoot,
		Env:              env,
		Limits:           limits,
		RLimits:          isolation.ComputeRLimits(limits, cpuCount, minNodeASMB),
		UseNamespaces:    useNamespaces,
		ROBindPaths:      []string{ws.WorkDir, harnessDir},
		CgroupRoot:       r.cgroupRoot,
		EnableResultPipe: true,
		ControlPayload:   controlJSON,
		OnCleanupError: func(cleanErr error) {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("nodesandbox cgroup cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		},
	})
	if err != nil {
		return execution.Result{}, err
	}

	verdict, ok := parseNodeHarnessVerdict(execRes.ResultPipeOutput, nonce)
	summary, outcome, status, diag := classifyNodeVerdict(execRes, verdict, ok, expectedNames)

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
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("invalid nodesandbox result: %w", err))
	}
	return res, nil
}

func (r *Runner) runScratchpad(
	ctx context.Context,
	job execution.Job,
	nodeBin string,
	entryPkg string,
	limits execution.Limits,
	useNamespaces bool,
) (execution.Result, error) {
	entryRel, ok := selectNodeScratchpadEntry(job.SourceFiles, entryPkg)
	if !ok {
		return execution.Result{}, isolation.InvalidContractErr(fmt.Errorf("missing learner JavaScript source file for scratchpad execution"))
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
				r.logger.Error("nodesandbox workspace cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		}
	}()

	entryAbs := filepath.Join(ws.WorkDir, filepath.FromSlash(entryRel))
	if err := isolation.AssertWithinRoot(ws.WorkDir, entryAbs); err != nil {
		return execution.Result{}, isolation.InvalidContractErr(err)
	}

	cpuCount := (limits.CPUMillicores + 999) / 1000
	if cpuCount < 1 {
		cpuCount = 1
	}
	args := []string{
		fmt.Sprintf("--max-old-space-size=%d", limits.MemoryMB),
		entryAbs,
	}
	env := append(
		isolation.SanitizedBaseEnv(nodeBin, ws.HomeDir, ws.TmpDir),
		"NO_COLOR=1",
		"NODE_NO_WARNINGS=1",
	)

	var stdinBytes []byte
	if job.Stdin != "" {
		stdinBytes = []byte(job.Stdin)
	}

	r.metrics.ObserveSandboxStartup(time.Since(setupStart))
	execRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
		Binary:        nodeBin,
		Args:          args,
		WorkDir:       ws.WorkDir,
		SessionDir:    ws.SessionDir,
		BaseTempDir:   r.tempDirRoot,
		Env:           env,
		Stdin:         stdinBytes,
		Limits:        limits,
		RLimits:       isolation.ComputeRLimits(limits, cpuCount, minNodeASMB),
		UseNamespaces: useNamespaces,
		ROBindPaths:   []string{ws.WorkDir},
		CgroupRoot:    r.cgroupRoot,
		OnCleanupError: func(cleanErr error) {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("nodesandbox cgroup cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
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
	case strings.Contains(execRes.Stderr, "SyntaxError:"):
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
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("invalid nodesandbox scratchpad result: %w", err))
	}
	return res, nil
}

func selectNodeScratchpadEntry(sourceFiles []execution.SourceFile, entryPkg string) (string, bool) {
	lowerPkg := strings.ToLower(entryPkg)
	if strings.HasSuffix(lowerPkg, ".mjs") || strings.HasSuffix(lowerPkg, ".js") || strings.HasSuffix(lowerPkg, ".cjs") {
		for _, f := range sourceFiles {
			if f.Path == entryPkg {
				return f.Path, true
			}
		}
	}
	for _, preferred := range []string{"main.mjs", "main.js", "main.cjs", "index.mjs", "index.js", "solution.mjs", "solution.js", "solution.cjs"} {
		for _, f := range sourceFiles {
			if f.Path == preferred || filepath.Base(f.Path) == preferred {
				return f.Path, true
			}
		}
	}
	for _, f := range sourceFiles {
		lower := strings.ToLower(f.Path)
		if strings.HasSuffix(lower, ".mjs") || strings.HasSuffix(lower, ".js") || strings.HasSuffix(lower, ".cjs") {
			return f.Path, true
		}
	}
	return "", false
}

func validateJobForNode(job execution.Job) (string, execution.Limits, error) {
	if err := job.Validate(); err != nil {
		return "", execution.Limits{}, isolation.InvalidContractErr(err)
	}
	if job.Runtime != execution.RuntimeJavaScript {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported runtime %q for nodesandbox", job.Runtime))
	}
	if job.GraderSpec.Mode != "" && job.GraderSpec.Mode != execution.GraderModeNodeTest {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported grader mode %q for nodesandbox", job.GraderSpec.Mode))
	}
	if err := isolation.ValidateJobFiles(job.SourceFiles, job.GraderSpec.TestFiles); err != nil {
		return "", execution.Limits{}, err
	}
	for _, sf := range job.SourceFiles {
		if strings.EqualFold(filepath.Base(sf.Path), "package.json") {
			return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("learner source file %q is forbidden in javascript runtime", sf.Path))
		}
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

func selectGraderTestFiles(testFiles []execution.SourceFile, entryPkg string) []string {
	prefix := ""
	if entryPkg != "." && entryPkg != "./..." {
		trimmed := strings.TrimPrefix(entryPkg, "./")
		trimmed = strings.TrimSuffix(trimmed, "/...")
		if trimmed != "" {
			prefix = trimmed + "/"
		}
	}

	var explicit, fallback []string
	for _, tf := range testFiles {
		if prefix != "" && !strings.HasPrefix(tf.Path, prefix) && tf.Path != strings.TrimSuffix(prefix, "/") {
			continue
		}
		lower := strings.ToLower(tf.Path)
		switch {
		case strings.HasSuffix(lower, ".test.js"),
			strings.HasSuffix(lower, ".spec.js"),
			strings.HasSuffix(lower, ".test.mjs"),
			strings.HasSuffix(lower, ".spec.mjs"),
			strings.HasSuffix(lower, ".test.cjs"),
			strings.HasSuffix(lower, ".spec.cjs"):
			explicit = append(explicit, tf.Path)
		case strings.HasSuffix(lower, ".js"),
			strings.HasSuffix(lower, ".mjs"),
			strings.HasSuffix(lower, ".cjs"):
			fallback = append(fallback, tf.Path)
		}
	}
	if len(explicit) > 0 {
		return explicit
	}
	return fallback
}

func extractStaticNodeTestNames(testFiles []execution.SourceFile, selected map[string]struct{}) []string {
	seen := make(map[string]struct{})
	var names []string
	for _, tf := range testFiles {
		if _, ok := selected[tf.Path]; !ok {
			continue
		}
		for _, rawLine := range strings.Split(tf.Content, "\n") {
			trimmed := strings.TrimSpace(rawLine)
			if strings.HasPrefix(trimmed, "//") || strings.HasPrefix(trimmed, "*") || strings.HasPrefix(trimmed, "/*") {
				continue
			}
			for _, m := range staticNodeTestNameRegex.FindAllStringSubmatch(rawLine, -1) {
				name := strings.TrimSpace(m[1])
				if name == "" {
					name = strings.TrimSpace(m[2])
				}
				if name == "" {
					continue
				}
				if _, dup := seen[name]; !dup {
					seen[name] = struct{}{}
					names = append(names, name)
				}
			}
		}
	}
	return names
}

func classifyNodeVerdict(
	res isolation.ExecuteResult,
	v nodeHarnessVerdict,
	verified bool,
	expectedNames []string,
) (execution.TestSummary, execution.Outcome, execution.Status, string) {
	if res.TimedOut {
		return execution.TestSummary{}, execution.OutcomeFailed, execution.StatusTimeout, ""
	}
	if res.Signaled || (!verified && (res.ExitCode < 0 || res.ExitCode >= 2)) {
		return execution.TestSummary{}, execution.OutcomeFailed, execution.StatusRuntimeError, ""
	}
	if !verified {
		return execution.TestSummary{}, execution.OutcomeFailed, execution.StatusFailed, "grader error: missing nonce-authenticated node verdict (possible early process.exit bypass)"
	}

	failedTotal := v.Failed + v.Cancelled
	total := v.Total
	if total < v.Passed+failedTotal+v.Skipped {
		total = v.Passed + failedTotal + v.Skipped
	}
	summary := execution.TestSummary{
		Total:  total,
		Passed: v.Passed,
		Failed: failedTotal,
	}

	if v.SyntaxError && v.Passed == 0 {
		return summary, execution.OutcomeFailed, execution.StatusCompileError, v.Diagnostic
	}
	if v.FileLoadFailure && v.Total == 0 {
		return summary, execution.OutcomeFailed, execution.StatusRuntimeError, v.Diagnostic
	}
	if v.Total == 0 {
		diag := v.Diagnostic
		if diag == "" {
			diag = "grader error: 0 node tests executed (passing requires at least one verified test)"
		}
		return summary, execution.OutcomeFailed, execution.StatusFailed, diag
	}
	if v.Skipped > 0 {
		return summary, execution.OutcomeFailed, execution.StatusFailed, fmt.Sprintf("grader error: %d node test(s) skipped (zero skipped tests allowed for PASS)", v.Skipped)
	}
	if v.Failed > 0 || v.Cancelled > 0 || v.FileLoadFailure {
		return summary, execution.OutcomeFailed, execution.StatusFailed, v.Diagnostic
	}
	if len(expectedNames) > 0 {
		passedSet := make(map[string]struct{}, len(v.PassedNames))
		for _, name := range v.PassedNames {
			passedSet[name] = struct{}{}
		}
		for _, exp := range expectedNames {
			if _, ok := passedSet[exp]; !ok {
				return summary, execution.OutcomeFailed, execution.StatusFailed, fmt.Sprintf("grader error: expected grader test %q did not execute and pass", exp)
			}
		}
	}
	if res.ExitCode == 0 && v.Passed == v.Total {
		return summary, execution.OutcomeSucceeded, execution.StatusPassed, ""
	}
	if v.RuntimeError {
		return summary, execution.OutcomeFailed, execution.StatusRuntimeError, v.Diagnostic
	}
	return summary, execution.OutcomeFailed, execution.StatusFailed, v.Diagnostic
}

// nodeSupervisorScript runs as trusted PID 1 inside the sandbox:
//  1. Reads nonce + hidden test files once from fd=4 and immediately closes fd=4.
//  2. Keeps Go's nonce and fd=3 exclusively inside PID 1 (child fd=3 is /dev/null).
//  3. Spawns _stackatlas_worker.mjs with a fresh child token and feeds test source
//     via stdin (closing stdin immediately).
//  4. Reads child's structured report from internal fd=4, verifies child token and
//     exit code, and writes Go's nonce-authenticated verdict onto Parent's fd=3.
const nodeSupervisorScript = `import crypto from 'node:crypto';
import fs from 'node:fs';
import { spawn } from 'node:child_process';

const rawCtrl = fs.readFileSync(4, 'utf8');
try {
  fs.closeSync(4);
} catch {
  // already closed
}

const ctrl = JSON.parse(rawCtrl);
const nonce = String(ctrl.nonce || '');
const workDir = String(ctrl.work_dir || '');
const workerPath = String(ctrl.worker_path || '');
const maxOldSpaceMB = Number(ctrl.max_old_space_mb || 256);
const testFiles = Array.isArray(ctrl.test_files) ? ctrl.test_files : [];

const childToken = crypto.randomBytes(32).toString('hex');

function writeVerdict(verdict) {
  verdict.nonce = nonce;
  try {
    fs.writeSync(3, JSON.stringify(verdict) + '\n');
  } catch {
    // ignore broken pipe
  }
}

const child = spawn(
  process.execPath,
  ['--frozen-intrinsics', '--max-old-space-size=' + String(maxOldSpaceMB), workerPath],
  {
    cwd: workDir || undefined,
    env: process.env,
    // fd 0 = control stdin, fd 1/2 = inherit stdout/stderr,
    // fd 3 = /dev/null (child NEVER gets Go's fd=3!), fd 4 = internal parent-child report pipe.
    stdio: ['pipe', 'inherit', 'inherit', 'ignore', 'pipe'],
  }
);

const reportChunks = [];
let reportBytes = 0;
const maxReportBytes = 256 * 1024;
const reportStream = child.stdio[4];
reportStream.on('data', (chunk) => {
  if (reportBytes < maxReportBytes) {
    const slice = chunk.subarray(0, maxReportBytes - reportBytes);
    reportChunks.push(slice);
    reportBytes += slice.length;
  }
});

const reportEnded = new Promise((resolve) => {
  reportStream.on('end', resolve);
  reportStream.on('error', resolve);
});

const childClosed = new Promise((resolve) => {
  child.on('close', (code, signal) => resolve({ code, signal }));
  child.on('error', (err) => resolve({ code: 1, signal: null, err }));
});

child.stdin.on('error', () => {});
child.stdin.end(
  JSON.stringify({
    work_dir: workDir,
    test_files: testFiles,
    child_token: childToken,
  })
);

const [, exitInfo] = await Promise.all([reportEnded, childClosed]);
const rawReport = Buffer.concat(reportChunks).toString('utf8');

let parsed = null;
let nonEmptyLines = 0;
let matchedLines = 0;
for (const line of rawReport.split('\n')) {
  const trimmed = line.trim();
  if (!trimmed) continue;
  nonEmptyLines += 1;
  if (!trimmed.startsWith('{')) continue;
  try {
    const obj = JSON.parse(trimmed);
    if (obj && obj.token === childToken) {
      matchedLines += 1;
      parsed = obj;
    }
  } catch {
    // ignore non-JSON line
  }
}

if (nonEmptyLines !== 1 || matchedLines !== 1 || !parsed) {
  const tamperDiag =
    nonEmptyLines > 1
      ? 'grader error: duplicate or tampered lines detected on internal node report pipe'
      : 'grader error: child node worker exited without emitting an authenticated report';
  writeVerdict({
    total: 0,
    passed: 0,
    failed: 0,
    skipped: 0,
    cancelled: 0,
    passed_names: [],
    syntax_error: false,
    file_load_failure: false,
    runtime_error: nonEmptyLines <= 1 && (Boolean(exitInfo.signal) || (exitInfo.code !== 0 && exitInfo.code !== 1)),
    diagnostic: tamperDiag,
  });
  process.exit(1);
}

const total = Number(parsed.total || 0);
const passed = Number(parsed.passed || 0);
const failed = Number(parsed.failed || 0);
const skipped = Number(parsed.skipped || 0);
const cancelled = Number(parsed.cancelled || 0);
const passedNames = Array.isArray(parsed.passed_names) ? parsed.passed_names : [];
const syntaxError = Boolean(parsed.syntax_error);
const fileLoadFailure = Boolean(parsed.file_load_failure);
const runtimeError = Boolean(parsed.runtime_error);
const diagnostic = String(parsed.diagnostic || '');

const ok =
  exitInfo.code === 0 &&
  !exitInfo.signal &&
  total > 0 &&
  failed === 0 &&
  skipped === 0 &&
  cancelled === 0 &&
  !fileLoadFailure &&
  !syntaxError &&
  passed === total;

writeVerdict({
  total,
  passed,
  failed,
  skipped,
  cancelled,
  passed_names: passedNames,
  syntax_error: syntaxError,
  file_load_failure: fileLoadFailure,
  runtime_error: runtimeError,
  diagnostic,
});
process.exit(ok ? 0 : 1);
`

// nodeWorkerScript runs in the isolated child process with --frozen-intrinsics:
//   - Never receives Go's nonce or Go's fd=3 (child fd=3 is /dev/null).
//   - Captures realReallyExit (process.reallyExit) BEFORE locking process.exit/reallyExit
//     so benign runs exit cleanly with empty stderr (P1-1).
//   - Parses control input inside a setup IIFE so rawInput/cfg/testFiles are never
//     retained in module scope (P0-4).
//   - Locks all methods and prevents extensions on EventEmitter.prototype, Stream.prototype,
//     Readable.prototype, and TestsStream.prototype, and freezes node:test + node:module
//     so learner code cannot rewrite test:fail -> test:pass via Readable.prototype.push (P0-3).
//   - Blocks node:v8, node:inspector, and node:module in module.registerHooks({ resolve })
//     and process.getBuiltinModule, blocks process.binding/_linkedBinding/dlopen, and
//     guards fd=4 across node:fs, node:fs/promises, node:net, node:tty, and
//     node:child_process (P0-4).
//   - Loads hidden grader test files strictly in memory via node:module registerHooks
//     (deleting each entry upon first load) with isolation: 'none'.
//   - Builds verdicts via Object.create(null) using pre-captured primordials.
const nodeWorkerScript = `import childProcess from 'node:child_process';
import { EventEmitter } from 'node:events';
import fs from 'node:fs';
import fsPromises from 'node:fs/promises';
import module from 'node:module';
import net from 'node:net';
import path from 'node:path';
import stream from 'node:stream';
import tty from 'node:tty';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test, { run } from 'node:test';
import assert from 'node:assert';
import assertStrict from 'node:assert/strict';

const ObjectCreate = Object.create;
const ObjectFreeze = Object.freeze;
const ObjectPreventExtensions = Object.preventExtensions;
const ObjectDefineProperty = Object.defineProperty;
const ObjectGetOwnPropertyDescriptor = Object.getOwnPropertyDescriptor;
const ObjectGetOwnPropertyNames = Object.getOwnPropertyNames;
const ObjectGetOwnPropertySymbols = Object.getOwnPropertySymbols;
const ObjectGetPrototypeOf = Object.getPrototypeOf;
const ObjectHasOwn = Object.hasOwn;
const ReflectApply = Reflect.apply;
const ArrayIsArray = Array.isArray;
const ArrayPrototypePush = Function.prototype.call.bind(Array.prototype.push);
const SetPrototypeHas = Function.prototype.call.bind(Set.prototype.has);
const MapPrototypeGet = Function.prototype.call.bind(Map.prototype.get);
const MapPrototypeHas = Function.prototype.call.bind(Map.prototype.has);
const MapPrototypeSet = Function.prototype.call.bind(Map.prototype.set);
const MapPrototypeDelete = Function.prototype.call.bind(Map.prototype.delete);
const JSONStringify = JSON.stringify;
const JSONParse = JSON.parse;
const StringCtor = String;
const NumberCtor = Number;

const realWriteSync = fs.writeSync.bind(fs);
const realCloseSync = fs.closeSync.bind(fs);
const realWrite = fs.write.bind(fs);
const realClose = fs.close.bind(fs);
const realWritevSync = typeof fs.writevSync === 'function' ? fs.writevSync.bind(fs) : null;
const realWritev = typeof fs.writev === 'function' ? fs.writev.bind(fs) : null;
const realReadSync = fs.readSync.bind(fs);
const realRead = fs.read.bind(fs);
const realReadFileSync = fs.readFileSync.bind(fs);
const realReadFile = fs.readFile.bind(fs);
const realOpenSync = fs.openSync.bind(fs);
const realOpen = fs.open.bind(fs);
const realWriteFileSync = fs.writeFileSync.bind(fs);
const realWriteFile = fs.writeFile.bind(fs);
const realAppendFileSync = fs.appendFileSync.bind(fs);
const realAppendFile = fs.appendFile.bind(fs);
const realFstatSync = fs.fstatSync.bind(fs);
const realFstat = fs.fstat.bind(fs);
const realFsyncSync = fs.fsyncSync.bind(fs);
const realFsync = fs.fsync.bind(fs);
const realFtruncateSync = fs.ftruncateSync.bind(fs);
const realFtruncate = fs.ftruncate.bind(fs);
const realCreateWriteStream = fs.createWriteStream.bind(fs);
const realCreateReadStream = fs.createReadStream.bind(fs);
const realCopyFileSync = typeof fs.copyFileSync === 'function' ? fs.copyFileSync.bind(fs) : null;
const realCopyFile = typeof fs.copyFile === 'function' ? fs.copyFile.bind(fs) : null;
const realCpSync = typeof fs.cpSync === 'function' ? fs.cpSync.bind(fs) : null;
const realCp = typeof fs.cp === 'function' ? fs.cp.bind(fs) : null;
const realOpenAsBlob = typeof fs.openAsBlob === 'function' ? fs.openAsBlob.bind(fs) : null;
const realFspOpen = fsPromises.open.bind(fsPromises);
const realFspReadFile = fsPromises.readFile.bind(fsPromises);
const realFspWriteFile = fsPromises.writeFile.bind(fsPromises);
const realFspAppendFile = fsPromises.appendFile.bind(fsPromises);
const realFspCopyFile = typeof fsPromises.copyFile === 'function' ? fsPromises.copyFile.bind(fsPromises) : null;
const realFspCp = typeof fsPromises.cp === 'function' ? fsPromises.cp.bind(fsPromises) : null;
const realStdoutWrite = process.stdout.write.bind(process.stdout);
const realStderrWrite = process.stderr.write.bind(process.stderr);
const realReallyExit =
  typeof process.reallyExit === 'function'
    ? process.reallyExit.bind(process)
    : process.exit.bind(process);
const realReadableAsyncIter = stream.Readable.prototype[Symbol.asyncIterator];

function lockPrototypeMethods(proto) {
  if (!proto) return;
  const keys = [...ObjectGetOwnPropertyNames(proto), ...ObjectGetOwnPropertySymbols(proto)];
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i];
    const desc = ObjectGetOwnPropertyDescriptor(proto, key);
    if (!desc || !desc.configurable) continue;
    if (typeof desc.value === 'function') {
      ObjectDefineProperty(proto, key, {
        value: desc.value,
        writable: false,
        enumerable: desc.enumerable,
        configurable: false,
      });
    } else if (desc.get || desc.set) {
      ObjectDefineProperty(proto, key, {
        get: desc.get,
        set: desc.set,
        enumerable: desc.enumerable,
        configurable: false,
      });
    }
  }
  ObjectPreventExtensions(proto);
}

// Parse stdin control payload inside a setup IIFE so rawInput, cfg, and testFiles
// are immediately eligible for GC and NEVER live in module scope (P0-4).
const harness = (() => {
  const rawInput = realReadFileSync(0, 'utf8');
  const cfg = JSONParse(rawInput);
  const workDir = StringCtor(cfg.work_dir || process.cwd());
  const testFiles = ArrayIsArray(cfg.test_files) ? cfg.test_files : [];
  const childToken = StringCtor(cfg.child_token || '');

  const virtualByURL = new Map();
  const virtualByPath = new Map();
  const virtualPaths = [];

  for (let i = 0; i < testFiles.length; i++) {
    const tf = testFiles[i];
    const relSlash = StringCtor(tf.path || '');
    const relDir = path.dirname(relSlash);
    const lower = relSlash.toLowerCase();
    const isCJS = lower.endsWith('.cjs');
    const ext = isCJS ? '.cjs' : '.mjs';
    const vPath =
      relDir && relDir !== '.'
        ? path.join(workDir, relDir, '__sa_vtest_' + i + '__' + ext)
        : path.join(workDir, '__sa_vtest_' + i + '__' + ext);
    const vURL = pathToFileURL(vPath).href;
    MapPrototypeSet(virtualByPath, vPath, vURL);
    MapPrototypeSet(virtualByURL, vURL, {
      format: isCJS ? 'commonjs' : 'module',
      source: StringCtor(tf.content || ''),
    });
    ArrayPrototypePush(virtualPaths, vPath);
  }

  const fileSet = new Set(virtualPaths);

  function writeReport(
    totalVal,
    passedVal,
    failedVal,
    skippedVal,
    cancelledVal,
    passedNamesVal,
    syntaxErrVal,
    fileLoadErrVal,
    runtimeErrVal,
    diagVal
  ) {
    const report = ObjectCreate(null);
    report.token = childToken;
    report.total = totalVal;
    report.passed = passedVal;
    report.failed = failedVal;
    report.skipped = skippedVal;
    report.cancelled = cancelledVal;
    report.passed_names = passedNamesVal;
    report.syntax_error = syntaxErrVal;
    report.file_load_failure = fileLoadErrVal;
    report.runtime_error = runtimeErrVal;
    report.diagnostic = diagVal;
    try {
      realWriteSync(4, JSONStringify(report) + '\n');
      realCloseSync(4);
    } catch {
      // ignore broken pipe
    }
  }

  return { virtualByURL, virtualByPath, virtualPaths, fileSet, writeReport };
})();

// Guard internal parent-child report pipe fd=4 across fs, fs/promises, net, tty,
// and child_process, and sync into ESM named bindings before freezing (P0-4).
const pidStr = StringCtor(process.pid);
const ArrayBufferIsView = ArrayBuffer.isView;
const BufferFrom = Buffer.from.bind(Buffer);
const pathPosixNormalize = path.posix.normalize.bind(path.posix);
function normalizeTargetPath(fdOrPath) {
  if (typeof fdOrPath === 'string') return pathPosixNormalize(fdOrPath);
  if (Buffer.isBuffer(fdOrPath)) return pathPosixNormalize(fdOrPath.toString('utf8'));
  if (ArrayBufferIsView(fdOrPath)) {
    return pathPosixNormalize(BufferFrom(fdOrPath.buffer, fdOrPath.byteOffset, fdOrPath.byteLength).toString('utf8'));
  }
  if (fdOrPath instanceof URL) {
    try {
      return pathPosixNormalize(fileURLToPath(fdOrPath));
    } catch {
      return pathPosixNormalize(StringCtor(fdOrPath.pathname || ''));
    }
  }
  return '';
}
function isForbiddenFd4Target(fdOrPath) {
  if (typeof fdOrPath === 'number' && fdOrPath === 4) {
    return true;
  }
  const p = normalizeTargetPath(fdOrPath);
  if (p) {
    if (
      p === '/proc/self/fd/4' ||
      p === '/proc/' + pidStr + '/fd/4' ||
      p === '/dev/fd/4' ||
      p.endsWith('/fd/4')
    ) {
      return true;
    }
  }
  return false;
}
function guardFd4(fdOrPath) {
  if (isForbiddenFd4Target(fdOrPath)) {
    throw new Error('access to internal grader pipe fd=4 is forbidden');
  }
}
function guardFd4Numeric(fd) {
  if (fd !== null && fd !== undefined && NumberCtor(fd) === 4) {
    throw new Error('access to internal grader pipe fd=4 is forbidden');
  }
}

fs.writeSync = function writeSync(fd, ...rest) {
  guardFd4Numeric(fd);
  return realWriteSync(fd, ...rest);
};
fs.closeSync = function closeSync(fd) {
  guardFd4Numeric(fd);
  return realCloseSync(fd);
};
fs.write = function write(fd, ...rest) {
  guardFd4Numeric(fd);
  return realWrite(fd, ...rest);
};
fs.close = function close(fd, ...rest) {
  guardFd4Numeric(fd);
  return realClose(fd, ...rest);
};
if (realWritevSync) {
  fs.writevSync = function writevSync(fd, ...rest) {
    guardFd4Numeric(fd);
    return realWritevSync(fd, ...rest);
  };
}
if (realWritev) {
  fs.writev = function writev(fd, ...rest) {
    guardFd4Numeric(fd);
    return realWritev(fd, ...rest);
  };
}
fs.readSync = function readSync(fd, ...rest) {
  guardFd4Numeric(fd);
  return realReadSync(fd, ...rest);
};
fs.read = function read(fd, ...rest) {
  guardFd4Numeric(fd);
  return realRead(fd, ...rest);
};
fs.readFileSync = function readFileSync(fdOrPath, ...rest) {
  guardFd4(fdOrPath);
  return realReadFileSync(fdOrPath, ...rest);
};
fs.readFile = function readFile(fdOrPath, ...rest) {
  guardFd4(fdOrPath);
  return realReadFile(fdOrPath, ...rest);
};
fs.openSync = function openSync(p, ...rest) {
  guardFd4(p);
  return realOpenSync(p, ...rest);
};
fs.open = function open(p, ...rest) {
  guardFd4(p);
  return realOpen(p, ...rest);
};
fs.writeFileSync = function writeFileSync(fdOrPath, ...rest) {
  guardFd4(fdOrPath);
  return realWriteFileSync(fdOrPath, ...rest);
};
fs.writeFile = function writeFile(fdOrPath, ...rest) {
  guardFd4(fdOrPath);
  return realWriteFile(fdOrPath, ...rest);
};
fs.appendFileSync = function appendFileSync(fdOrPath, ...rest) {
  guardFd4(fdOrPath);
  return realAppendFileSync(fdOrPath, ...rest);
};
fs.appendFile = function appendFile(fdOrPath, ...rest) {
  guardFd4(fdOrPath);
  return realAppendFile(fdOrPath, ...rest);
};
fs.fstatSync = function fstatSync(fd, ...rest) {
  guardFd4Numeric(fd);
  return realFstatSync(fd, ...rest);
};
fs.fstat = function fstat(fd, ...rest) {
  guardFd4Numeric(fd);
  return realFstat(fd, ...rest);
};
fs.fsyncSync = function fsyncSync(fd) {
  guardFd4Numeric(fd);
  return realFsyncSync(fd);
};
fs.fsync = function fsync(fd, ...rest) {
  guardFd4Numeric(fd);
  return realFsync(fd, ...rest);
};
fs.ftruncateSync = function ftruncateSync(fd, ...rest) {
  guardFd4Numeric(fd);
  return realFtruncateSync(fd, ...rest);
};
fs.ftruncate = function ftruncate(fd, ...rest) {
  guardFd4Numeric(fd);
  return realFtruncate(fd, ...rest);
};
function sanitizeFdOpts(opts) {
  if (!opts || typeof opts !== 'object') return opts;
  const cloned = { ...opts };
  if (ObjectHasOwn(cloned, 'fd')) {
    guardFd4Numeric(cloned.fd);
  } else if ('fd' in opts) {
    const fdVal = opts.fd;
    guardFd4Numeric(fdVal);
    cloned.fd = fdVal;
  }
  return cloned;
}
fs.createWriteStream = function createWriteStream(p, opts) {
  guardFd4(p);
  return realCreateWriteStream(p, sanitizeFdOpts(opts));
};
fs.createReadStream = function createReadStream(p, opts) {
  guardFd4(p);
  return realCreateReadStream(p, sanitizeFdOpts(opts));
};
if (realCopyFileSync) {
  fs.copyFileSync = function copyFileSync(src, dest, ...rest) {
    guardFd4(src);
    guardFd4(dest);
    return realCopyFileSync(src, dest, ...rest);
  };
}
if (realCopyFile) {
  fs.copyFile = function copyFile(src, dest, ...rest) {
    guardFd4(src);
    guardFd4(dest);
    return realCopyFile(src, dest, ...rest);
  };
}
if (realCpSync) {
  fs.cpSync = function cpSync(src, dest, ...rest) {
    guardFd4(src);
    guardFd4(dest);
    return realCpSync(src, dest, ...rest);
  };
}
if (realCp) {
  fs.cp = function cp(src, dest, ...rest) {
    guardFd4(src);
    guardFd4(dest);
    return realCp(src, dest, ...rest);
  };
}
if (realOpenAsBlob) {
  fs.openAsBlob = function openAsBlob(p, ...rest) {
    guardFd4(p);
    return realOpenAsBlob(p, ...rest);
  };
}

fsPromises.open = function open(p, ...rest) {
  guardFd4(p);
  return realFspOpen(p, ...rest);
};
fsPromises.readFile = function readFile(p, ...rest) {
  guardFd4(p);
  return realFspReadFile(p, ...rest);
};
fsPromises.writeFile = function writeFile(p, ...rest) {
  guardFd4(p);
  return realFspWriteFile(p, ...rest);
};
fsPromises.appendFile = function appendFile(p, ...rest) {
  guardFd4(p);
  return realFspAppendFile(p, ...rest);
};
if (realFspCopyFile) {
  fsPromises.copyFile = function copyFile(src, dest, ...rest) {
    guardFd4(src);
    guardFd4(dest);
    return realFspCopyFile(src, dest, ...rest);
  };
}
if (realFspCp) {
  fsPromises.cp = function cp(src, dest, ...rest) {
    guardFd4(src);
    guardFd4(dest);
    return realFspCp(src, dest, ...rest);
  };
}

const RealNetSocket = net.Socket;
const RealNetConnect = net.connect.bind(net);
const RealNetCreateConnection = net.createConnection.bind(net);
function sanitizeNetOpts(opts) {
  if (typeof opts === 'number') {
    guardFd4Numeric(opts);
    return opts;
  }
  if (opts && typeof opts === 'object') {
    return sanitizeFdOpts(opts);
  }
  return opts;
}
net.Socket = class GuardedSocket extends RealNetSocket {
  constructor(opts) {
    super(sanitizeNetOpts(opts));
  }
};
net.connect = function connect(opts, ...rest) {
  return RealNetConnect(sanitizeNetOpts(opts), ...rest);
};
net.createConnection = function createConnection(opts, ...rest) {
  return RealNetCreateConnection(sanitizeNetOpts(opts), ...rest);
};

const RealTtyWriteStream = tty.WriteStream;
const RealTtyReadStream = tty.ReadStream;
tty.WriteStream = class GuardedTtyWriteStream extends RealTtyWriteStream {
  constructor(fd, ...rest) {
    guardFd4Numeric(fd);
    super(fd, ...rest);
  }
};
tty.ReadStream = class GuardedTtyReadStream extends RealTtyReadStream {
  constructor(fd, ...rest) {
    guardFd4Numeric(fd);
    super(fd, ...rest);
  }
};

function sanitizeChildProcessOpts(opts) {
  if (!opts || typeof opts !== 'object' || ArrayIsArray(opts)) return opts;
  const cloned = { ...opts };
  let stdio = ObjectHasOwn(cloned, 'stdio') ? cloned.stdio : 'stdio' in opts ? opts.stdio : undefined;
  if (typeof stdio === 'number') {
    guardFd4Numeric(stdio);
    cloned.stdio = stdio;
  } else if (ArrayIsArray(stdio)) {
    const stdioCopy = [];
    for (let i = 0; i < stdio.length; i++) {
      const entry = stdio[i];
      if (typeof entry === 'number') {
        guardFd4Numeric(entry);
      }
      ArrayPrototypePush(stdioCopy, entry);
    }
    cloned.stdio = stdioCopy;
  }
  return cloned;
}
for (const fnName of ['spawn', 'spawnSync', 'execFile', 'execFileSync', 'fork']) {
  const orig = childProcess[fnName];
  if (typeof orig === 'function') {
    const bound = orig.bind(childProcess);
    childProcess[fnName] = function guardedCP(...args) {
      const safeArgs = [];
      for (let i = 0; i < args.length; i++) {
        ArrayPrototypePush(safeArgs, sanitizeChildProcessOpts(args[i]));
      }
      return bound(...safeArgs);
    };
  }
}

// Block introspection, module-hook, and worker-thread built-ins in both ESM import & CJS require (P0-4).
const blockedBuiltins = new Set([
  'v8',
  'node:v8',
  'inspector',
  'node:inspector',
  'inspector/promises',
  'node:inspector/promises',
  'module',
  'node:module',
  'worker_threads',
  'node:worker_threads',
]);
function isBlockedBuiltinSpecifier(specifier) {
  const clean = StringCtor(specifier).split('?')[0].split('#')[0];
  return SetPrototypeHas(blockedBuiltins, clean) || clean.startsWith('internal/');
}

module.registerHooks({
  resolve(specifier, context, nextResolve) {
    if (isBlockedBuiltinSpecifier(specifier)) {
      throw new Error('import of forbidden builtin module: ' + specifier);
    }
    if (MapPrototypeHas(harness.virtualByURL, specifier)) {
      return { url: specifier, shortCircuit: true };
    }
    const mapped = MapPrototypeGet(harness.virtualByPath, specifier);
    if (mapped) {
      return { url: mapped, shortCircuit: true };
    }
    return nextResolve(specifier, context);
  },
  load(url, context, nextLoad) {
    const entry = MapPrototypeGet(harness.virtualByURL, url);
    if (entry) {
      // Read-once in memory: remove source immediately on load.
      MapPrototypeDelete(harness.virtualByURL, url);
      return { format: entry.format, source: entry.source, shortCircuit: true };
    }
    return nextLoad(url, context);
  },
});

// Sync guarded builtins into ESM named exports, then lock down node:module and freeze all guarded modules.
const blockedModuleFn = () => {
  throw new Error('node:module hook/loader mutation is forbidden during grading');
};
module.registerHooks = blockedModuleFn;
if (typeof module.register === 'function') {
  module.register = blockedModuleFn;
}
if (typeof module.createRequire === 'function') {
  module.createRequire = blockedModuleFn;
}
if (typeof module.syncBuiltinESMExports === 'function') {
  module.syncBuiltinESMExports();
  module.syncBuiltinESMExports = blockedModuleFn;
}
ObjectFreeze(module);
ObjectFreeze(fs);
ObjectFreeze(fsPromises);
ObjectFreeze(net);
ObjectFreeze(tty);
ObjectFreeze(childProcess);

// Lock EventEmitter.prototype, Stream.prototype, and Readable.prototype methods
// and prevent extensions so learner code cannot hijack testStream events (P0-3).
lockPrototypeMethods(EventEmitter.prototype);
lockPrototypeMethods(stream.Stream.prototype);
lockPrototypeMethods(stream.Readable.prototype);

// Belt-and-suspenders intrinsic prototype freezing alongside --frozen-intrinsics.
ObjectFreeze(Object.prototype);
ObjectFreeze(Array.prototype);

// Freeze node:test and assertion modules before learner code runs (P0-3).
ObjectFreeze(test);
ObjectFreeze(assert);
ObjectFreeze(assertStrict);
if (assert.AssertionError && assert.AssertionError.prototype) {
  ObjectFreeze(assert.AssertionError.prototype);
}

// Guard process.getBuiltinModule and disable low-level process native bindings (P0-4).
if (typeof process.getBuiltinModule === 'function') {
  const realGetBuiltin = process.getBuiltinModule.bind(process);
  ObjectDefineProperty(process, 'getBuiltinModule', {
    value: function getBuiltinModule(id) {
      if (isBlockedBuiltinSpecifier(id)) {
        throw new Error('access to forbidden builtin module: ' + id);
      }
      return realGetBuiltin(id);
    },
    writable: false,
    configurable: false,
  });
}
for (const dangerous of ['binding', '_linkedBinding', 'dlopen']) {
  if (typeof process[dangerous] === 'function') {
    try {
      ObjectDefineProperty(process, dangerous, {
        value: () => {
          throw new Error('process.' + dangerous + ' is forbidden during grading');
        },
        writable: false,
        configurable: false,
      });
    } catch {
      // ignore if non-configurable
    }
  }
}

// Trap process.exit and process.reallyExit so learner modules cannot exit early.
const blockedExit = () => {
  throw new Error('calling process.exit is forbidden during grading');
};
try {
  ObjectDefineProperty(process, 'exit', {
    value: blockedExit,
    writable: false,
    configurable: false,
  });
} catch {
  process.exit = blockedExit;
}
if (typeof process.reallyExit === 'function') {
  try {
    ObjectDefineProperty(process, 'reallyExit', {
      value: blockedExit,
      writable: false,
      configurable: false,
    });
  } catch {
    // ignore if non-configurable
  }
}

function isSyntaxErr(err) {
  if (!err) return false;
  if (err.name === 'SyntaxError') return true;
  if (err.cause && err.cause.name === 'SyntaxError') return true;
  return false;
}

let total = 0;
let passed = 0;
let failed = 0;
let skipped = 0;
let cancelled = 0;
let syntaxError = false;
let fileLoadFailure = false;
let runtimeError = false;
let diagnostic = '';
const passedNames = [];

try {
  const testStream = run({ files: harness.virtualPaths, isolation: 'none' });
  let curProto = ObjectGetPrototypeOf(testStream);
  while (curProto && curProto !== Object.prototype) {
    lockPrototypeMethods(curProto);
    curProto = ObjectGetPrototypeOf(curProto);
  }
  const iter = ReflectApply(realReadableAsyncIter, testStream, []);
  while (true) {
    const step = await iter.next();
    if (step.done) break;
    const ev = step.value;
    const data = ev.data || {};
    const name = typeof data.name === 'string' ? data.name : '';
    const isSuite = data.details && data.details.type === 'suite';
    const isFileEvent = SetPrototypeHas(harness.fileSet, name);

    if (ev.type === 'test:pass') {
      if (isSuite || isFileEvent) continue;
      total += 1;
      if (data.skip || data.todo) {
        skipped += 1;
        realStdoutWrite('SKIP: ' + name + '\n');
      } else {
        passed += 1;
        ArrayPrototypePush(passedNames, name);
        realStdoutWrite('PASS: ' + name + '\n');
      }
    } else if (ev.type === 'test:fail') {
      const err = data.details && data.details.error;
      if (isSyntaxErr(err)) {
        syntaxError = true;
      }
      if (isFileEvent) {
        fileLoadFailure = true;
        runtimeError = true;
        if (!diagnostic && err) {
          diagnostic = StringCtor(err.cause ? err.cause.message || err.cause : err.message || err);
        }
        realStderrWrite('FAIL FILE: ' + diagnostic + '\n');
        continue;
      }
      if (isSuite) continue;
      total += 1;
      if (err && err.code === 'ERR_TEST_FAILURE' && err.failureType === 'cancelledByParent') {
        cancelled += 1;
      } else {
        failed += 1;
      }
      const msg = err ? StringCtor(err.cause ? err.cause.message || err.cause : err.message || err) : 'failed';
      realStdoutWrite('FAIL: ' + name + ': ' + msg + '\n');
    }
  }
} catch (err) {
  runtimeError = true;
  if (isSyntaxErr(err)) {
    syntaxError = true;
  }
  diagnostic = StringCtor(err && err.message ? err.message : err);
  realStderrWrite(diagnostic + '\n');
}

const ok =
  total > 0 &&
  failed === 0 &&
  skipped === 0 &&
  cancelled === 0 &&
  !fileLoadFailure &&
  !syntaxError &&
  passed === total;

harness.writeReport(
  total,
  passed,
  failed,
  skipped,
  cancelled,
  passedNames,
  syntaxError,
  fileLoadFailure,
  runtimeError,
  diagnostic
);
realReallyExit(ok ? 0 : 1);
`
