//go:build !linux

package isolation

import (
	"errors"
	"os/exec"

	"stack-atlas-engine/internal/execution"
)

// JobCgroup is a no-op handle on non-Linux hosts.
type JobCgroup struct{}

func (c *JobCgroup) Dir() string  { return "" }
func (c *JobCgroup) Kill()        {}
func (c *JobCgroup) Close() error { return nil }

// ProbeNamespaceSupport reports false on non-Linux hosts.
func ProbeNamespaceSupport() (bool, error) {
	return false, errors.New("Linux namespaces are unsupported on this platform")
}

// CheckCgroupRoot reports an error if configured on non-Linux hosts.
func CheckCgroupRoot(cgroupRoot string) error {
	if cgroupRoot == "" {
		return nil
	}
	return errors.New("cgroups v2 are unsupported on this platform")
}

// PrepareJobCgroup returns nil on non-Linux hosts when unconfigured.
func PrepareJobCgroup(cgroupRoot string, _ execution.Limits) (*JobCgroup, error) {
	if cgroupRoot == "" {
		return nil, nil
	}
	return nil, errors.New("cgroups v2 are unsupported on this platform")
}

func configureCommandIsolation(
	cmd *exec.Cmd,
	targetBinary string,
	targetArgs []string,
	env []string,
	_ RLimitConfig,
	_ bool,
	_ string,
	_ string,
	_ []string,
	_ *JobCgroup,
) error {
	cmd.Path = targetBinary
	cmd.Args = append([]string{targetBinary}, targetArgs...)
	cmd.Env = env
	return nil
}

// KillProcessTree kills the process on non-Linux hosts.
func KillProcessTree(cmd *exec.Cmd, _ *JobCgroup) {
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

// ExtractWaitStatus returns the exit code on non-Linux hosts.
func ExtractWaitStatus(waitErr error, timedOut bool) (int, bool, string) {
	if timedOut {
		return -1, true, "SIGKILL"
	}
	if waitErr == nil {
		return 0, false, ""
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return exitErr.ExitCode(), false, ""
	}
	return -1, false, ""
}

// IsNamespaceDeniedErr reports false on non-Linux hosts.
func IsNamespaceDeniedErr(_ error) bool {
	return false
}

func countCurrentUIDTasks() uint64 {
	return 0
}
