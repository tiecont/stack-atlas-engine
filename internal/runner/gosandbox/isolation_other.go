//go:build !linux

package gosandbox

import (
	"errors"
	"os/exec"
)

// ProbeNamespaceSupport reports false on non-Linux hosts where Linux namespaces
// are not available.
func ProbeNamespaceSupport() (bool, error) {
	return false, errors.New("Linux namespaces are unsupported on this platform")
}

func configureCommandIsolation(
	cmd *exec.Cmd,
	goBinary string,
	goArgs []string,
	env []string,
	_ rlimitConfig,
	_ bool,
) error {
	cmd.Path = goBinary
	cmd.Args = append([]string{goBinary}, goArgs...)
	cmd.Env = env
	return nil
}

func killProcessGroup(cmd *exec.Cmd) {
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
}

func isNamespaceDeniedErr(_ error) bool {
	return false
}

func countCurrentUIDTasks() uint64 {
	return 0
}
