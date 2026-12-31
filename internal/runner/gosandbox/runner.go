package gosandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/isolation"
)

// RunnerName identifies this execution runner in normalized results.
const RunnerName = "gosandbox"

const minGoASMB = 1536

const (
	warmupStateIdle int32 = iota
	warmupStateWarming
	warmupStateReady
	warmupStateFailed
)

// ProbeNamespaceSupport verifies whether the host kernel allows unprivileged
// user, network, IPC, PID, and mount namespaces with private /proc, RO bind
// mounts, PR_SET_NO_NEW_PRIVS, and child seccomp-BPF.
func ProbeNamespaceSupport() (bool, error) {
	return isolation.ProbeNamespaceSupport()
}

// Option configures a gosandbox Runner.
type Option func(*Runner)

// WithGoBinary overrides the Go toolchain binary path (defaults to "go").
func WithGoBinary(path string) Option {
	return func(r *Runner) {
		if path != "" {
			r.goBinary = path
		}
	}
}

// WithTempDirRoot overrides the parent directory used for ephemeral per-job workspaces.
func WithTempDirRoot(dir string) Option {
	return func(r *Runner) {
		r.tempDirRoot = dir
	}
}

// WithStdlibCacheDir provides a pre-warmed immutable Go stdlib GOCACHE directory
// seeded into each isolated job workspace as a read-only overlay.
func WithStdlibCacheDir(dir string) Option {
	return func(r *Runner) {
		r.stdlibCacheDir = dir
	}
}

// WithCgroupRoot enables optional per-job cgroups v2 sub-cgroup enforcement.
func WithCgroupRoot(dir string) Option {
	return func(r *Runner) {
		r.cgroupRoot = dir
	}
}

// WithAllowHostProcessFallback permits falling back to non-namespaced process-group
// isolation only when the host kernel blocks unprivileged user namespaces.
func WithAllowHostProcessFallback(allow bool) Option {
	return func(r *Runner) {
		r.allowHostProcessFallback = allow
	}
}

// WithMetrics attaches an observability Metrics collector for sandbox startup
// and cleanup failure tracking.
func WithMetrics(metrics *observability.Metrics) Option {
	return func(r *Runner) {
		r.metrics = metrics
	}
}

// WithLogger attaches a structured logger to the runner.
func WithLogger(logger *slog.Logger) Option {
	return func(r *Runner) {
		r.logger = logger
	}
}

// withWarmupFunc overrides the stdlib warmup function in tests.
func withWarmupFunc(fn func(context.Context) (string, error)) Option {
	return func(r *Runner) {
		r.warmFn = fn
	}
}

// Runner executes Go learner submissions inside ephemeral, resource-bounded,
// two-phase (compile + nonce-authenticated TestMain + framed test binary)
// isolated workspaces.
type Runner struct {
	goBinary                 string
	tempDirRoot              string
	stdlibCacheDir           string
	cgroupRoot               string
	allowHostProcessFallback bool
	metrics                  *observability.Metrics
	logger                   *slog.Logger

	probeOnce   sync.Once
	nsSupported bool
	nsProbeErr  error

	warnOnce sync.Once

	warmMu        sync.Mutex
	warmedCache   string
	ownedCacheDir string

	warmupState    atomic.Int32
	warmupErrMu    sync.RWMutex
	warmupErr      error
	warmupCancelMu sync.Mutex
	warmupClosed   bool
	warmupCancel   context.CancelFunc
	warmupDone     chan struct{}
	warmFn         func(context.Context) (string, error)
}

// New constructs a hardened Go sandbox runner.
func New(opts ...Option) *Runner {
	r := &Runner{
		goBinary: "go",
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

// NetworkNamespaceActive reports whether Linux user/network/IPC/PID/mount
// namespaces are supported and active on this host.
func (r *Runner) NetworkNamespaceActive() bool {
	supported, _ := r.checkNamespaces()
	return supported
}

func (r *Runner) checkNamespaces() (bool, error) {
	r.probeOnce.Do(func() {
		r.nsSupported, r.nsProbeErr = ProbeNamespaceSupport()
	})
	return r.nsSupported, r.nsProbeErr
}

// WarmupStatus reports the current Go stdlib cache warmup state
// ("warming", "ready", "failed", or "idle").
func (r *Runner) WarmupStatus() string {
	if r == nil {
		return "failed"
	}
	if r.stdlibCacheDir != "" {
		if info, err := os.Stat(r.stdlibCacheDir); err == nil && info.IsDir() {
			return "ready"
		}
		return "failed"
	}
	switch r.warmupState.Load() {
	case warmupStateWarming:
		return "warming"
	case warmupStateReady:
		return "ready"
	case warmupStateFailed:
		return "failed"
	default:
		return "idle"
	}
}

// StartWarmup triggers asynchronous background warming of the Go stdlib GOCACHE
// when no pre-warmed StdlibCacheDir is configured. Safe to call multiple times.
func (r *Runner) StartWarmup(ctx context.Context) {
	if r == nil {
		return
	}
	if r.stdlibCacheDir != "" {
		info, err := os.Stat(r.stdlibCacheDir)
		if err != nil || !info.IsDir() {
			r.warmupErrMu.Lock()
			if err != nil {
				r.warmupErr = fmt.Errorf("configured stdlib cache %q unavailable: %w", r.stdlibCacheDir, err)
			} else {
				r.warmupErr = fmt.Errorf("configured stdlib cache %q is not a directory", r.stdlibCacheDir)
			}
			r.warmupErrMu.Unlock()
			r.warmupState.Store(warmupStateFailed)
			return
		}
		r.warmupState.Store(warmupStateReady)
		return
	}

	r.warmMu.Lock()
	alreadyWarmed := r.warmedCache != ""
	r.warmMu.Unlock()
	if alreadyWarmed {
		r.warmupState.Store(warmupStateReady)
		return
	}

	r.warmupCancelMu.Lock()
	if r.warmupClosed || !r.warmupState.CompareAndSwap(warmupStateIdle, warmupStateWarming) {
		r.warmupCancelMu.Unlock()
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	warmCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	r.warmupCancel = cancel
	r.warmupDone = done
	r.warmupCancelMu.Unlock()

	go func() {
		defer close(done)
		defer cancel()
		warmFn := r.warmFn
		if warmFn == nil {
			warmFn = r.WarmStdlibCache
		}
		if _, err := warmFn(warmCtx); err != nil {
			r.warmupErrMu.Lock()
			r.warmupErr = err
			r.warmupErrMu.Unlock()
			r.warmupState.Store(warmupStateFailed)
			if r.logger != nil {
				r.logger.Error("go stdlib cache warmup failed", "error", err)
			}
			return
		}
		r.warmupState.Store(warmupStateReady)
		if r.logger != nil {
			r.logger.Info("go stdlib cache warmup ready")
		}
	}()
}

// ReadyStdlibCache gates /readyz until either a pre-warmed StdlibCacheDir
// exists or asynchronous background stdlib cache warming completes.
func (r *Runner) ReadyStdlibCache(_ context.Context) error {
	if r == nil {
		return errors.New("gosandbox runner is nil")
	}
	if r.stdlibCacheDir != "" {
		info, err := os.Stat(r.stdlibCacheDir)
		if err != nil || !info.IsDir() {
			return fmt.Errorf("configured stdlib cache %q unavailable: %w", r.stdlibCacheDir, err)
		}
		return nil
	}
	switch r.warmupState.Load() {
	case warmupStateReady:
		return nil
	case warmupStateFailed:
		r.warmupErrMu.RLock()
		err := r.warmupErr
		r.warmupErrMu.RUnlock()
		if err != nil {
			return fmt.Errorf("go stdlib cache warmup failed: %w", err)
		}
		return errors.New("go stdlib cache warmup failed")
	default:
		return errors.New("go stdlib cache warming")
	}
}

// Ready verifies that the Go toolchain, namespace isolation (when host fallback
// is disabled), optional cgroup root, and Go stdlib cache warmup are ready.
func (r *Runner) Ready(ctx context.Context) error {
	if _, err := exec.LookPath(r.goBinary); err != nil {
		return fmt.Errorf("go binary %q unavailable: %w", r.goBinary, err)
	}
	useNS, probeErr := r.checkNamespaces()
	if !useNS && !r.allowHostProcessFallback {
		return fmt.Errorf("sandbox namespace isolation unavailable: %w", probeErr)
	}
	if err := isolation.CheckCgroupRoot(r.cgroupRoot); err != nil {
		return err
	}
	return r.ReadyStdlibCache(ctx)
}

// WarmStdlibCache prepares the runner-owned read-only stdlib GOCACHE seed if no
// external StdlibCacheDir was configured.
func (r *Runner) WarmStdlibCache(ctx context.Context) (string, error) {
	if r.stdlibCacheDir != "" {
		info, err := os.Stat(r.stdlibCacheDir)
		if err != nil || !info.IsDir() {
			return "", fmt.Errorf("configured stdlib cache directory %q unavailable: %w", r.stdlibCacheDir, err)
		}
		r.warmupState.Store(warmupStateReady)
		return r.stdlibCacheDir, nil
	}

	r.warmMu.Lock()
	defer r.warmMu.Unlock()

	if r.warmedCache != "" {
		r.warmupState.Store(warmupStateReady)
		return r.warmedCache, nil
	}

	goBin, err := exec.LookPath(r.goBinary)
	if err != nil {
		return "", fmt.Errorf("resolve go binary %q: %w", r.goBinary, err)
	}

	cacheDir, err := os.MkdirTemp(r.tempDirRoot, "stack-atlas-stdlib-*")
	if err != nil {
		return "", fmt.Errorf("create stdlib cache dir: %w", err)
	}
	if err := buildStdlibCache(ctx, goBin, r.tempDirRoot, cacheDir); err != nil {
		_ = os.RemoveAll(cacheDir)
		return "", err
	}
	r.ownedCacheDir = cacheDir
	r.warmedCache = cacheDir
	r.warmupState.Store(warmupStateReady)
	return cacheDir, nil
}

// Close cancels any in-flight background warmup and removes any runner-owned
// temporary stdlib cache directory.
func (r *Runner) Close() error {
	if r == nil {
		return nil
	}
	r.warmupCancelMu.Lock()
	r.warmupClosed = true
	cancel := r.warmupCancel
	done := r.warmupDone
	r.warmupCancel = nil
	r.warmupDone = nil
	r.warmupCancelMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}

	r.warmMu.Lock()
	owned := r.ownedCacheDir
	r.ownedCacheDir = ""
	r.warmedCache = ""
	r.warmMu.Unlock()
	r.warmupState.Store(warmupStateIdle)
	if owned != "" {
		_ = filepath.WalkDir(owned, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				_ = os.Chmod(path, 0o600)
			}
			return nil
		})
		return os.RemoveAll(owned)
	}
	return nil
}

type targetPackage struct {
	spec    string // argument passed to go test -c
	relDir  string // workspace-relative slash path ("." or "sub/pkg")
	workDir string // absolute directory inside ws.workDir
}

// Run executes the Go job in a two-phase hardened ephemeral sandbox:
//   - Phase 1: injects a per-job 256-bit nonce-authenticated TestMain harness,
//     compiles test binaries with CGO_ENABLED=0 and RO stdlib cache, chmods
//     compiled binaries execute-only (0100), and removes all *_test.go files.
//   - Phase 2: runs each compiled test binary in its own RO package directory
//     with -test.v=test2json -test.paniconexit0 and verifies the out-of-band
//     fd=3 nonce verdict alongside framed test states and zero-skip enforcement.
func (r *Runner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	if err := ctx.Err(); err != nil {
		return execution.Result{}, isolation.TransientPlatformErr(err)
	}

	rawEntryPkg, limits, err := validateJobForGo(job)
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
				r.logger.Warn(
					"sandbox running without Linux user/network/PID/mount namespaces because host kernel blocked unprivileged userns",
					"error", probeErr,
				)
			}
		})
	}

	goBin, err := exec.LookPath(r.goBinary)
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("resolve go binary %q: %w", r.goBinary, err))
	}

	nonce, err := isolation.GenerateNonce()
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}

	setupStart := time.Now()
	cacheDir, err := r.WarmStdlibCache(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return execution.Result{}, isolation.TransientPlatformErr(ctx.Err())
		}
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}

	wsJob := job
	if job.IsScratchpad() {
		// Scratchpad mode runs ONLY learner source files (never injects test_files).
		wsJob.GraderSpec.TestFiles = nil
	}
	ws, err := materializeWorkspace(r.tempDirRoot, cacheDir, wsJob)
	if err != nil {
		if _, isClassified := execution.FailureClassOf(err); isClassified {
			return execution.Result{}, err
		}
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}
	defer func() {
		if cleanErr := ws.cleanup(); cleanErr != nil {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("sandbox workspace cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		}
	}()

	onCleanupErr := func(cleanErr error) {
		r.metrics.IncCleanupFailures()
		if r.logger != nil {
			r.logger.Error("sandbox cgroup cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
		}
	}

	if job.IsScratchpad() {
		return r.runScratchpad(
			ctx,
			job,
			goBin,
			ws,
			cacheDir,
			rawEntryPkg,
			limits,
			useNamespaces,
			setupStart,
			onCleanupErr,
		)
	}

	entryPkg, pkgWorkDir, err := resolveEntryPackage(ws.workDir, rawEntryPkg)
	if err != nil {
		return execution.Result{}, err
	}

	gomaxprocs := (limits.CPUMillicores + 999) / 1000
	if gomaxprocs < 1 {
		gomaxprocs = 1
	}
	rlimits := isolation.ComputeRLimits(limits, gomaxprocs, minGoASMB)
	totalTimeout := time.Duration(limits.TimeoutMS) * time.Millisecond
	deadline := time.Now().Add(totalTimeout)
	r.metrics.ObserveSandboxStartup(time.Since(setupStart))

	execStart := time.Now()
	compileEnv := sanitizedGoEnv(
		goBin,
		ws.homeDir,
		ws.gopathDir,
		ws.gocacheDir,
		ws.gomodDir,
		ws.tmpDir,
		limits.MemoryMB,
		gomaxprocs,
	)

	var compileROPaths []string
	if cacheDir != "" {
		compileROPaths = append(compileROPaths, cacheDir)
	}

	// Resolve exact target packages and directories (handles ./... cleanly).
	var targets []targetPackage
	if strings.HasSuffix(entryPkg, "/...") {
		listRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
			Binary:         goBin,
			Args:           []string{"list", "-f", "{{.ImportPath}}\t{{.Dir}}", entryPkg},
			WorkDir:        ws.workDir,
			SessionDir:     ws.sessionDir,
			BaseTempDir:    r.tempDirRoot,
			Env:            compileEnv,
			Limits:         limits,
			RLimits:        rlimits,
			Timeout:        remainingBudget(deadline),
			UseNamespaces:  useNamespaces,
			ROBindPaths:    compileROPaths,
			CgroupRoot:     r.cgroupRoot,
			OnCleanupError: onCleanupErr,
		})
		if err != nil {
			return execution.Result{}, err
		}
		if listRes.TimedOut {
			return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusTimeout, listRes.ExitCode, listRes.Stdout, listRes.Stderr, listRes.StdoutTruncated, listRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
		if listRes.ExitCode != 0 {
			return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusCompileError, listRes.ExitCode, listRes.Stdout, listRes.Stderr, listRes.StdoutTruncated, listRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
		for _, line := range strings.Split(listRes.Stdout, "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" {
				continue
			}
			parts := strings.SplitN(trimmed, "\t", 2)
			if len(parts) != 2 {
				continue
			}
			dir := strings.TrimSpace(parts[1])
			rel, relErr := filepath.Rel(ws.workDir, dir)
			if relErr != nil || (rel != "." && !filepath.IsLocal(rel)) {
				continue
			}
			relSlash := filepath.ToSlash(rel)
			pkgPattern := "."
			if relSlash != "." {
				pkgPattern = "./" + relSlash
			}
			targets = append(targets, targetPackage{
				spec:    pkgPattern,
				relDir:  relSlash,
				workDir: dir,
			})
		}
		if len(targets) == 0 {
			return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusCompileError, 1, "", "no Go packages matched entry_package", false, false, time.Since(execStart), execution.TestSummary{})
		}
	} else {
		rel, _ := filepath.Rel(ws.workDir, pkgWorkDir)
		if rel == "" {
			rel = "."
		}
		targets = []targetPackage{{
			spec:    entryPkg,
			relDir:  filepath.ToSlash(rel),
			workDir: pkgWorkDir,
		}}
	}

	// Inspect trusted grader *_test.go files by package and inject our nonce-authenticated
	// TestMain harness into each target package (unless grader defines its own TestMain).
	graderPkgs := inspectGraderTestPackages(job.GraderSpec.TestFiles)
	expectedTests := make(map[string]struct{})
	hasHarnessByDir := make(map[string]bool)

	for _, tp := range targets {
		meta, ok := graderPkgs[tp.relDir]
		if !ok {
			continue
		}
		for _, tn := range meta.testNames {
			expectedTests[qualifyTestKey(tp.relDir, tn)] = struct{}{}
		}
		if !meta.hasTestMain && meta.pkgName != "" {
			harnessPath := filepath.Join(tp.workDir, "zz_stackatlas_harness_test.go")
			harnessSrc := renderGoHarnessTestSource(meta.pkgName, tp.relDir, nonce)
			if writeErr := os.WriteFile(harnessPath, []byte(harnessSrc), 0o600); writeErr != nil {
				return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("write go harness: %w", writeErr))
			}
			hasHarnessByDir[tp.relDir] = true
		}
	}

	// Phase 1: Compile test binaries inside sandbox (trusted Go compiler only, CGO_ENABLED=0).
	type compiledBinary struct {
		path       string
		relDir     string
		workDir    string
		hasHarness bool
	}
	binaries := make([]compiledBinary, 0, len(targets))
	for i, tp := range targets {
		binPath := filepath.Join(ws.buildDir, fmt.Sprintf("grader_%d.test", i))
		compRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
			Binary:         goBin,
			Args:           []string{"test", "-c", "-vet=off", "-o", binPath, tp.spec},
			WorkDir:        ws.workDir,
			SessionDir:     ws.sessionDir,
			BaseTempDir:    r.tempDirRoot,
			Env:            compileEnv,
			Limits:         limits,
			RLimits:        rlimits,
			Timeout:        remainingBudget(deadline),
			UseNamespaces:  useNamespaces,
			ROBindPaths:    compileROPaths,
			CgroupRoot:     r.cgroupRoot,
			OnCleanupError: onCleanupErr,
		})
		if err != nil {
			return execution.Result{}, err
		}
		if compRes.TimedOut {
			return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusTimeout, compRes.ExitCode, compRes.Stdout, compRes.Stderr, compRes.StdoutTruncated, compRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
		if compRes.ExitCode != 0 {
			return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusCompileError, compRes.ExitCode, compRes.Stdout, compRes.Stderr, compRes.StdoutTruncated, compRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
		if info, statErr := os.Stat(binPath); statErr == nil && !info.IsDir() {
			// Make compiled test binary execute-only (0100) so learner code cannot
			// open and dump hidden test strings or the embedded harness nonce.
			_ = os.Chmod(binPath, 0o100)
			binaries = append(binaries, compiledBinary{
				path:       binPath,
				relDir:     tp.relDir,
				workDir:    tp.workDir,
				hasHarness: hasHarnessByDir[tp.relDir],
			})
		}
	}

	// Remove GOCACHE overlay AND all *_test.go files before executing untrusted learner code.
	_ = os.RemoveAll(ws.gocacheDir)
	if rmErr := removeTestFilesFromWorkDir(ws.workDir); rmErr != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("scrub test sources before execution: %w", rmErr))
	}

	if len(binaries) == 0 {
		return r.finalizeResult(
			job,
			execution.OutcomeFailed,
			execution.StatusFailed,
			1,
			"",
			"grader error: 0 tests executed (no test binary produced)",
			false,
			false,
			time.Since(execStart),
			execution.TestSummary{},
		)
	}

	// Phase 2: Execute each compiled test binary in its own RO package directory
	// with -test.v=test2json -test.paniconexit0 and out-of-band fd=3 nonce verification.
	acc := newFramedTestAccumulator(limits.MaxOutputBytes, expectedTests)
	stderrBuf := isolation.NewBoundedUTF8Buffer(limits.MaxOutputBytes)

	runEnv := sanitizedTestBinaryEnv(ws.homeDir, ws.tmpDir, limits.MemoryMB, gomaxprocs)
	runROPaths := []string{ws.workDir, ws.buildDir}

	finalExitCode := 0
	finalSignaled := false
	finalTimedOut := false
	allVerdictsVerified := true

	for _, cb := range binaries {
		rem := remainingBudget(deadline)
		if rem <= 0 {
			finalTimedOut = true
			finalExitCode = -1
			break
		}
		acc.setCurrentPackage(cb.relDir)
		runRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
			Binary:           cb.path,
			Args:             []string{"-test.v=test2json", "-test.paniconexit0"},
			WorkDir:          cb.workDir,
			SessionDir:       ws.sessionDir,
			BaseTempDir:      r.tempDirRoot,
			Env:              runEnv,
			Limits:           limits,
			RLimits:          rlimits,
			Timeout:          rem,
			UseNamespaces:    useNamespaces,
			ROBindPaths:      runROPaths,
			CgroupRoot:       r.cgroupRoot,
			EnableResultPipe: true,
			StdoutConsumer:   acc.consumeStdout,
			OnCleanupError:   onCleanupErr,
		})
		if err != nil {
			return execution.Result{}, err
		}
		if runRes.Stderr != "" {
			stderrBuf.WriteString(runRes.Stderr)
		}
		if runRes.StderrTruncated {
			stderrBuf.MarkTruncated()
		}
		if runRes.TimedOut {
			finalTimedOut = true
			finalExitCode = -1
			break
		}
		if runRes.Signaled {
			finalSignaled = true
			finalExitCode = runRes.ExitCode
			break
		}
		if cb.hasHarness {
			verdict, ok := parseGoHarnessVerdict(runRes.ResultPipeOutput, nonce, cb.relDir)
			if !ok || verdict.ExitCode != runRes.ExitCode {
				allVerdictsVerified = false
			}
		}
		if runRes.ExitCode != 0 {
			finalExitCode = runRes.ExitCode
			if runRes.ExitCode >= 2 || runRes.ExitCode < 0 {
				break
			}
		}
	}

	summary := acc.summary()
	outcome, status, diag := classifyStatus(finalExitCode, finalSignaled, finalTimedOut, allVerdictsVerified, acc, summary)
	if diag != "" {
		if existing, _ := stderrBuf.Result(); existing != "" && !strings.HasSuffix(existing, "\n") {
			stderrBuf.WriteString("\n")
		}
		stderrBuf.WriteString(diag + "\n")
	}

	stdoutText, stdoutTrunc := acc.stdout.Result()
	stderrText, stderrTrunc := stderrBuf.Result()
	return r.finalizeResult(job, outcome, status, finalExitCode, stdoutText, stderrText, stdoutTrunc, stderrTrunc, time.Since(execStart), summary)
}

func (r *Runner) runScratchpad(
	ctx context.Context,
	job execution.Job,
	goBin string,
	ws *workspace,
	cacheDir string,
	rawEntryPkg string,
	limits execution.Limits,
	useNamespaces bool,
	setupStart time.Time,
	onCleanupErr func(error),
) (execution.Result, error) {
	// Ensure a valid go.mod exists so single-file Go scratchpad snippets compile with GO111MODULE=on.
	goModPath := filepath.Join(ws.workDir, "go.mod")
	if _, statErr := os.Stat(goModPath); errors.Is(statErr, os.ErrNotExist) {
		if writeErr := os.WriteFile(goModPath, []byte("module stackatlas.local/scratchpad\n\ngo 1.22\n"), 0o600); writeErr != nil {
			return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("write scratchpad go.mod: %w", writeErr))
		}
	}

	buildTarget := rawEntryPkg
	if buildTarget == "./..." {
		buildTarget = "."
	}
	entryPkg, pkgWorkDir, err := resolveEntryPackage(ws.workDir, buildTarget)
	if err != nil {
		return execution.Result{}, err
	}
	entryPkg = strings.TrimSuffix(entryPkg, "/...")
	if entryPkg == "" {
		entryPkg = "."
	}

	if !hasMainPackage(pkgWorkDir) {
		return r.finalizeResult(
			job,
			execution.OutcomeFailed,
			execution.StatusCompileError,
			1,
			"",
			"scratchpad error: Go entry package must be package main with a main() function\n",
			false,
			false,
			0,
			execution.TestSummary{},
		)
	}

	gomaxprocs := (limits.CPUMillicores + 999) / 1000
	if gomaxprocs < 1 {
		gomaxprocs = 1
	}
	rlimits := isolation.ComputeRLimits(limits, gomaxprocs, minGoASMB)
	deadline := time.Now().Add(time.Duration(limits.TimeoutMS) * time.Millisecond)
	r.metrics.ObserveSandboxStartup(time.Since(setupStart))

	execStart := time.Now()
	compileEnv := sanitizedGoEnv(
		goBin,
		ws.homeDir,
		ws.gopathDir,
		ws.gocacheDir,
		ws.gomodDir,
		ws.tmpDir,
		limits.MemoryMB,
		gomaxprocs,
	)

	var compileROPaths []string
	if cacheDir != "" {
		compileROPaths = append(compileROPaths, cacheDir)
	}

	binPath := filepath.Join(ws.buildDir, "scratchpad.bin")
	compRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
		Binary:         goBin,
		Args:           []string{"build", "-o", binPath, entryPkg},
		WorkDir:        ws.workDir,
		SessionDir:     ws.sessionDir,
		BaseTempDir:    r.tempDirRoot,
		Env:            compileEnv,
		Limits:         limits,
		RLimits:        rlimits,
		Timeout:        remainingBudget(deadline),
		UseNamespaces:  useNamespaces,
		ROBindPaths:    compileROPaths,
		CgroupRoot:     r.cgroupRoot,
		OnCleanupError: onCleanupErr,
	})
	if err != nil {
		return execution.Result{}, err
	}
	if compRes.TimedOut {
		return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusTimeout, compRes.ExitCode, compRes.Stdout, compRes.Stderr, compRes.StdoutTruncated, compRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
	}
	if compRes.ExitCode != 0 {
		return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusCompileError, compRes.ExitCode, compRes.Stdout, compRes.Stderr, compRes.StdoutTruncated, compRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
	}
	info, statErr := os.Stat(binPath)
	if statErr != nil || info.IsDir() || isArchiveFile(binPath) {
		return r.finalizeResult(
			job,
			execution.OutcomeFailed,
			execution.StatusCompileError,
			1,
			compRes.Stdout,
			"scratchpad error: Go entry package must be package main with a main() function\n",
			compRes.StdoutTruncated,
			false,
			time.Since(execStart),
			execution.TestSummary{},
		)
	}
	// Make compiled binary execute-only (0100) and drop GOCACHE before execution.
	_ = os.Chmod(binPath, 0o100)
	_ = os.RemoveAll(ws.gocacheDir)

	rem := remainingBudget(deadline)
	if rem <= 0 {
		return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusTimeout, -1, "", "", false, false, time.Since(execStart), execution.TestSummary{})
	}

	var stdinBytes []byte
	if job.Stdin != "" {
		stdinBytes = []byte(job.Stdin)
	}

	runEnv := sanitizedTestBinaryEnv(ws.homeDir, ws.tmpDir, limits.MemoryMB, gomaxprocs)
	runRes, err := isolation.Execute(ctx, isolation.ExecuteRequest{
		Binary:         binPath,
		WorkDir:        pkgWorkDir,
		SessionDir:     ws.sessionDir,
		BaseTempDir:    r.tempDirRoot,
		Env:            runEnv,
		Stdin:          stdinBytes,
		Limits:         limits,
		RLimits:        rlimits,
		Timeout:        rem,
		UseNamespaces:  useNamespaces,
		ROBindPaths:    []string{ws.workDir, ws.buildDir},
		CgroupRoot:     r.cgroupRoot,
		OnCleanupError: onCleanupErr,
	})
	if err != nil {
		return execution.Result{}, err
	}
	if runRes.TimedOut {
		return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusTimeout, runRes.ExitCode, runRes.Stdout, runRes.Stderr, runRes.StdoutTruncated, runRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
	}
	if runRes.Signaled || runRes.ExitCode != 0 {
		return r.finalizeResult(job, execution.OutcomeFailed, execution.StatusRuntimeError, runRes.ExitCode, runRes.Stdout, runRes.Stderr, runRes.StdoutTruncated, runRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
	}
	return r.finalizeResult(job, execution.OutcomeSucceeded, execution.StatusPassed, 0, runRes.Stdout, runRes.Stderr, runRes.StdoutTruncated, runRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
}

func (r *Runner) finalizeResult(
	job execution.Job,
	outcome execution.Outcome,
	status execution.Status,
	exitCode int,
	stdoutText string,
	stderrText string,
	stdoutTrunc bool,
	stderrTrunc bool,
	elapsed time.Duration,
	summary execution.TestSummary,
) (execution.Result, error) {
	durationMS := elapsed.Milliseconds()
	if durationMS < 0 {
		durationMS = 0
	}
	result := execution.Result{
		ExecutionID:     job.ExecutionID,
		SubmissionID:    job.SubmissionID,
		Runner:          RunnerName,
		Runtime:         job.Runtime,
		Outcome:         outcome,
		Status:          status,
		ExitCode:        exitCode,
		Stdout:          stdoutText,
		Stderr:          stderrText,
		StdoutTruncated: stdoutTrunc,
		StderrTruncated: stderrTrunc,
		DurationMS:      durationMS,
		TestSummary:     summary,
	}
	if err := result.Validate(); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("invalid sandbox result: %w", err))
	}
	return result, nil
}

func remainingBudget(deadline time.Time) time.Duration {
	rem := time.Until(deadline)
	if rem < 0 {
		return 0
	}
	return rem
}

func sanitizedGoEnv(
	goBinary string,
	homeDir string,
	gopathDir string,
	gocacheDir string,
	gomodDir string,
	tmpDir string,
	memoryMB int,
	gomaxprocs int,
) []string {
	binDir := filepath.Dir(goBinary)
	pathVal := "/usr/local/go/bin:/usr/bin:/bin"
	if binDir != "" && binDir != "." {
		pathVal = binDir + ":" + pathVal
	}

	env := []string{
		"PATH=" + pathVal,
		"HOME=" + homeDir,
		"GOPATH=" + gopathDir,
		"GOCACHE=" + gocacheDir,
		"GOMODCACHE=" + gomodDir,
		"TMPDIR=" + tmpDir,
		"GOTMPDIR=" + tmpDir,
		"GO111MODULE=on",
		"GOPROXY=off",
		"GOSUMDB=off",
		"CGO_ENABLED=0",
		fmt.Sprintf("GOMEMLIMIT=%dMiB", memoryMB),
		fmt.Sprintf("GOMAXPROCS=%d", gomaxprocs),
	}
	if goroot := os.Getenv("GOROOT"); goroot != "" {
		env = append(env, "GOROOT="+goroot)
	}
	return env
}

func sanitizedTestBinaryEnv(homeDir, tmpDir string, memoryMB, gomaxprocs int) []string {
	return []string{
		"PATH=/usr/bin:/bin",
		"HOME=" + homeDir,
		"TMPDIR=" + tmpDir,
		"GOPROXY=off",
		"GOSUMDB=off",
		"CGO_ENABLED=0",
		fmt.Sprintf("GOMEMLIMIT=%dMiB", memoryMB),
		fmt.Sprintf("GOMAXPROCS=%d", gomaxprocs),
	}
}
