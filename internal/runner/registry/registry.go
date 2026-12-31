// Package registry dispatches execution jobs across runtime-specific hardened
// sandbox runners (go, python, javascript, sql).
package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/gosandbox"
	"stack-atlas-engine/internal/runner/isolation"
	"stack-atlas-engine/internal/runner/nodesandbox"
	"stack-atlas-engine/internal/runner/pysandbox"
	"stack-atlas-engine/internal/runner/sqlsandbox"
)

// ReadyChecker is an optional readiness check implemented by concrete runners.
type ReadyChecker interface {
	Ready(ctx context.Context) error
}

// Closer is an optional cleanup hook implemented by concrete runners.
type Closer interface {
	Close() error
}

// DefaultConfig holds shared sandbox configuration for building the default
// multi-runtime RunnerRegistry.
type DefaultConfig struct {
	AllowHostProcessFallback bool
	StdlibCacheDir           string
	CgroupRoot               string
	TempDirRoot              string
	Metrics                  *observability.Metrics
	Logger                   *slog.Logger
}

// Runner routes jobs to registered runtime runners keyed by job.Runtime.
type Runner struct {
	runners                  map[string]execution.Runner
	goRunner                 *gosandbox.Runner
	allowHostProcessFallback bool
	cgroupRoot               string
	stdlibCacheDir           string
}

// New constructs a RunnerRegistry from an explicit map of runtime -> Runner.
func New(runners map[string]execution.Runner) (*Runner, error) {
	if len(runners) == 0 {
		return nil, fmt.Errorf("runner registry requires at least one runtime runner")
	}
	copied := make(map[string]execution.Runner, len(runners))
	for name, r := range runners {
		if name == "" || r == nil {
			return nil, fmt.Errorf("runner registry entry %q must have non-empty name and non-nil runner", name)
		}
		copied[name] = r
	}
	return &Runner{runners: copied}, nil
}

// NewDefault creates a RunnerRegistry wired with all four Execution Contract
// V1.1 hardened sandboxes: go, python, javascript, and sql.
func NewDefault(cfg DefaultConfig) *Runner {
	goRunner := gosandbox.New(
		gosandbox.WithAllowHostProcessFallback(cfg.AllowHostProcessFallback),
		gosandbox.WithStdlibCacheDir(cfg.StdlibCacheDir),
		gosandbox.WithCgroupRoot(cfg.CgroupRoot),
		gosandbox.WithTempDirRoot(cfg.TempDirRoot),
		gosandbox.WithMetrics(cfg.Metrics),
		gosandbox.WithLogger(cfg.Logger),
	)
	pyRunner := pysandbox.New(
		pysandbox.WithAllowHostProcessFallback(cfg.AllowHostProcessFallback),
		pysandbox.WithCgroupRoot(cfg.CgroupRoot),
		pysandbox.WithTempDirRoot(cfg.TempDirRoot),
		pysandbox.WithMetrics(cfg.Metrics),
		pysandbox.WithLogger(cfg.Logger),
	)
	nodeRunner := nodesandbox.New(
		nodesandbox.WithAllowHostProcessFallback(cfg.AllowHostProcessFallback),
		nodesandbox.WithCgroupRoot(cfg.CgroupRoot),
		nodesandbox.WithTempDirRoot(cfg.TempDirRoot),
		nodesandbox.WithMetrics(cfg.Metrics),
		nodesandbox.WithLogger(cfg.Logger),
	)
	sqlRunner := sqlsandbox.New(
		sqlsandbox.WithAllowHostProcessFallback(cfg.AllowHostProcessFallback),
		sqlsandbox.WithCgroupRoot(cfg.CgroupRoot),
		sqlsandbox.WithTempDirRoot(cfg.TempDirRoot),
		sqlsandbox.WithMetrics(cfg.Metrics),
		sqlsandbox.WithLogger(cfg.Logger),
	)

	return &Runner{
		runners: map[string]execution.Runner{
			execution.RuntimeGo:         goRunner,
			execution.RuntimePython:     pyRunner,
			execution.RuntimeJavaScript: nodeRunner,
			execution.RuntimeSQL:        sqlRunner,
		},
		goRunner:                 goRunner,
		allowHostProcessFallback: cfg.AllowHostProcessFallback,
		cgroupRoot:               cfg.CgroupRoot,
		stdlibCacheDir:           cfg.StdlibCacheDir,
	}
}

// Run dispatches job to the matching runtime runner. Unknown runtimes fail
// closed with FailureInvalidContract.
func (r *Runner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	if r == nil {
		return execution.Result{}, isolation.PermanentPlatformErr(errors.New("runner registry is nil"))
	}
	target, ok := r.runners[job.Runtime]
	if !ok {
		return execution.Result{}, isolation.InvalidContractErr(fmt.Errorf("unsupported execution runtime %q", job.Runtime))
	}
	return target.Run(ctx, job)
}

// Runtimes returns a sorted list of registered runtime names.
func (r *Runner) Runtimes() []string {
	if r == nil {
		return nil
	}
	names := make([]string, 0, len(r.runners))
	for name := range r.runners {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// ReadySandbox checks Linux namespace isolation and optional cgroups v2 root.
func (r *Runner) ReadySandbox(_ context.Context) error {
	if r == nil {
		return errors.New("runner registry is nil")
	}
	if r.goRunner != nil {
		if !r.goRunner.NetworkNamespaceActive() && !r.allowHostProcessFallback {
			_, err := isolation.ProbeNamespaceSupport()
			return fmt.Errorf("sandbox namespace isolation unavailable: %w", err)
		}
	} else {
		if ok, err := isolation.ProbeNamespaceSupport(); !ok && !r.allowHostProcessFallback {
			return fmt.Errorf("sandbox namespace isolation unavailable: %w", err)
		}
	}
	return isolation.CheckCgroupRoot(r.cgroupRoot)
}

// StartWarmup initiates asynchronous background warming of the Go stdlib cache
// when no external pre-warmed StdlibCacheDir is configured.
func (r *Runner) StartWarmup(ctx context.Context) {
	if r == nil || r.goRunner == nil {
		return
	}
	r.goRunner.StartWarmup(ctx)
}

// ReadyStdlibCache checks Go stdlib cache readiness (pre-warmed directory or
// completed async warmup).
func (r *Runner) ReadyStdlibCache(ctx context.Context) error {
	if r == nil || r.goRunner == nil {
		return nil
	}
	return r.goRunner.ReadyStdlibCache(ctx)
}

// Ready verifies every registered runner that implements ReadyChecker.
func (r *Runner) Ready(ctx context.Context) error {
	if r == nil {
		return errors.New("runner registry is nil")
	}
	var errs []error
	for _, name := range r.Runtimes() {
		if checker, ok := r.runners[name].(ReadyChecker); ok {
			if err := checker.Ready(ctx); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", name, err))
			}
		}
	}
	return errors.Join(errs...)
}

// Close invokes Close() on all registered runners that own resources.
func (r *Runner) Close() error {
	if r == nil {
		return nil
	}
	var errs []error
	for _, name := range r.Runtimes() {
		if closer, ok := r.runners[name].(Closer); ok {
			if err := closer.Close(); err != nil {
				errs = append(errs, fmt.Errorf("%s close: %w", name, err))
			}
		}
	}
	return errors.Join(errs...)
}
