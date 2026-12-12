package gosandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/observability"
)

// RunnerName identifies this execution runner in normalized results.
const RunnerName = "gosandbox"

const (
	defaultFSBytesLimit uint64 = 64 * 1024 * 1024
	minGoASMB           int    = 1536
	nprocHeadroom       uint64 = 128
)

type rlimitConfig struct {
	cpuSeconds        uint64
	addressSpaceBytes uint64
	fsizeBytes        uint64
	nprocLimit        uint64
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
// to copy into each isolated job workspace.
func WithStdlibCacheDir(dir string) Option {
	return func(r *Runner) {
		r.stdlibCacheDir = dir
	}
}

// WithAllowHostProcessFallback permits falling back to non-namespaced process-group
// isolation only when the host kernel blocks unprivileged user namespaces (e.g.
// Ubuntu AppArmor CI runners). Network namespace isolation is never claimed when
// fallback is active.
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

// Runner executes Go learner submissions inside ephemeral, resource-bounded,
// isolated workspaces.
type Runner struct {
	goBinary                 string
	tempDirRoot              string
	stdlibCacheDir           string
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

// NetworkNamespaceActive reports whether Linux user/network/IPC namespaces are
// supported and active on this host.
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

// WarmStdlibCache prepares the runner-owned read-only stdlib GOCACHE seed if no
// external StdlibCacheDir was configured.
func (r *Runner) WarmStdlibCache(ctx context.Context) (string, error) {
	if r.stdlibCacheDir != "" {
		info, err := os.Stat(r.stdlibCacheDir)
		if err != nil || !info.IsDir() {
			return "", fmt.Errorf("configured stdlib cache directory %q unavailable: %w", r.stdlibCacheDir, err)
		}
		return r.stdlibCacheDir, nil
	}

	r.warmMu.Lock()
	defer r.warmMu.Unlock()

	if r.warmedCache != "" {
		return r.warmedCache, nil
	}

	goBin, err := exec.LookPath(r.goBinary)
	if err != nil {
		return "", fmt.Errorf("resolve go binary %q: %w", r.goBinary, err)
	}

	cacheDir, err := os.MkdirTemp("", "stack-atlas-stdlib-*")
	if err != nil {
		return "", fmt.Errorf("create stdlib cache dir: %w", err)
	}
	if err := buildStdlibCache(ctx, goBin, "", cacheDir); err != nil {
		_ = os.RemoveAll(cacheDir)
		return "", err
	}
	r.ownedCacheDir = cacheDir
	r.warmedCache = cacheDir
	return cacheDir, nil
}

// Close removes any runner-owned temporary stdlib cache directory.
func (r *Runner) Close() error {
	r.warmMu.Lock()
	owned := r.ownedCacheDir
	r.ownedCacheDir = ""
	r.warmedCache = ""
	r.warmMu.Unlock()
	if owned != "" {
		return os.RemoveAll(owned)
	}
	return nil
}

// Run executes the Go job in a fresh ephemeral sandbox and classifies the outcome.
func (r *Runner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	if err := ctx.Err(); err != nil {
		return execution.Result{}, transientPlatformErr(err)
	}

	rawEntryPkg, limits, err := validateJobForGo(job)
	if err != nil {
		return execution.Result{}, err
	}

	useNamespaces, probeErr := r.checkNamespaces()
	if !useNamespaces {
		if !r.allowHostProcessFallback {
			return execution.Result{}, permanentPlatformErr(
				fmt.Errorf("sandbox namespace isolation unavailable and host fallback disabled: %w", probeErr),
			)
		}
		r.warnOnce.Do(func() {
			if r.logger != nil {
				r.logger.Warn(
					"sandbox running without Linux user/network namespaces because host kernel blocked unprivileged userns",
					"error", probeErr,
				)
			}
		})
	}

	goBin, err := exec.LookPath(r.goBinary)
	if err != nil {
		return execution.Result{}, permanentPlatformErr(fmt.Errorf("resolve go binary %q: %w", r.goBinary, err))
	}

	setupStart := time.Now()
	cacheDir, err := r.WarmStdlibCache(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return execution.Result{}, transientPlatformErr(ctx.Err())
		}
		return execution.Result{}, permanentPlatformErr(err)
	}

	ws, err := materializeWorkspace(r.tempDirRoot, cacheDir, job)
	if err != nil {
		if _, isClassified := execution.FailureClassOf(err); isClassified {
			return execution.Result{}, err
		}
		return execution.Result{}, permanentPlatformErr(err)
	}
	defer func() {
		if cleanErr := ws.cleanup(); cleanErr != nil {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("sandbox workspace cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		}
	}()

	entryPkg, err := resolveEntryPackage(ws.workDir, rawEntryPkg)
	if err != nil {
		return execution.Result{}, err
	}

	gomaxprocs := (limits.CPUMillicores + 999) / 1000
	if gomaxprocs < 1 {
		gomaxprocs = 1
	}
	env := sanitizedGoEnv(
		goBin,
		ws.homeDir,
		ws.gopathDir,
		ws.gocacheDir,
		ws.gomodDir,
		ws.tmpDir,
		limits.MemoryMB,
		gomaxprocs,
	)

	rlimits := computeRLimits(limits, gomaxprocs)
	goArgs := []string{"test", "-json", "-vet=off", "-count=1", "--", entryPkg}

	cmd := &exec.Cmd{Dir: ws.workDir}
	if err := configureCommandIsolation(cmd, goBin, goArgs, env, rlimits, useNamespaces); err != nil {
		return execution.Result{}, permanentPlatformErr(err)
	}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return execution.Result{}, permanentPlatformErr(fmt.Errorf("attach sandbox stdout pipe: %w", err))
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return execution.Result{}, permanentPlatformErr(fmt.Errorf("attach sandbox stderr pipe: %w", err))
	}

	if err := ctx.Err(); err != nil {
		return execution.Result{}, transientPlatformErr(err)
	}

	execCtx, cancelExec := context.WithTimeout(ctx, time.Duration(limits.TimeoutMS)*time.Millisecond)
	defer cancelExec()

	execStart := time.Now()
	if err := cmd.Start(); err != nil {
		if !useNamespaces && isNamespaceDeniedErr(err) {
			return execution.Result{}, permanentPlatformErr(err)
		}
		return execution.Result{}, permanentPlatformErr(fmt.Errorf("start sandbox process: %w", err))
	}
	r.metrics.ObserveSandboxStartup(time.Since(setupStart))

	watchDone := make(chan struct{})
	var watchWG sync.WaitGroup
	var timedOut atomic.Bool
	var parentCanceled atomic.Bool

	watchWG.Add(1)
	go func() {
		defer watchWG.Done()
		select {
		case <-execCtx.Done():
			if ctx.Err() != nil {
				parentCanceled.Store(true)
			} else {
				timedOut.Store(true)
			}
			killProcessGroup(cmd)
		case <-watchDone:
		}
	}()

	acc := newTestRunAccumulator(limits.MaxOutputBytes)
	var stderrText string
	var stderrTruncated bool
	var stderrCrash bool

	var ioWG sync.WaitGroup
	ioWG.Add(2)
	go func() {
		defer ioWG.Done()
		acc.consumeStdout(stdoutPipe)
	}()
	go func() {
		defer ioWG.Done()
		stderrText, stderrTruncated, stderrCrash = consumeStderr(stderrPipe, limits.MaxOutputBytes)
	}()

	ioWG.Wait()
	waitErr := cmd.Wait()
	close(watchDone)
	watchWG.Wait()

	if parentCanceled.Load() || ctx.Err() != nil {
		return execution.Result{}, transientPlatformErr(ctx.Err())
	}

	durationMS := time.Since(execStart).Milliseconds()
	if durationMS < 0 {
		durationMS = 0
	}

	exitCode := extractExitCode(waitErr, timedOut.Load())
	summary := acc.summary()
	stdoutText, stdoutTruncated := acc.stdout.Result()
	outcome, status := classifyStatus(exitCode, timedOut.Load(), acc, stderrText, stderrCrash, summary)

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
		StdoutTruncated: stdoutTruncated,
		StderrTruncated: stderrTruncated,
		DurationMS:      durationMS,
		TestSummary:     summary,
	}
	if err := result.Validate(); err != nil {
		return execution.Result{}, permanentPlatformErr(fmt.Errorf("invalid sandbox result: %w", err))
	}
	return result, nil
}

func computeRLimits(limits execution.Limits, gomaxprocs int) rlimitConfig {
	wallSec := (limits.TimeoutMS + 999) / 1000
	if wallSec < 1 {
		wallSec = 1
	}
	cpuSec := uint64(wallSec*gomaxprocs + 2)

	asMB := limits.MemoryMB + minGoASMB
	if asMB < minGoASMB {
		asMB = minGoASMB
	}

	var nproc uint64
	if limits.PIDsLimit > 0 {
		if active := countCurrentUIDTasks(); active > 0 {
			nproc = active + uint64(limits.PIDsLimit) + nprocHeadroom
		}
	}

	return rlimitConfig{
		cpuSeconds:        cpuSec,
		addressSpaceBytes: uint64(asMB) * 1024 * 1024,
		fsizeBytes:        defaultFSBytesLimit,
		nprocLimit:        nproc,
	}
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

func extractExitCode(waitErr error, timedOut bool) int {
	if timedOut {
		return -1
	}
	if waitErr == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func invalidContractErr(cause error) error {
	wrapped, err := execution.NewFailureError(execution.FailureInvalidContract, cause)
	if err != nil {
		return cause
	}
	return wrapped
}

func transientPlatformErr(cause error) error {
	wrapped, err := execution.NewFailureError(execution.FailureTransientPlatform, cause)
	if err != nil {
		return cause
	}
	return wrapped
}

func permanentPlatformErr(cause error) error {
	wrapped, err := execution.NewFailureError(execution.FailurePermanentPlatform, cause)
	if err != nil {
		return cause
	}
	return wrapped
}
