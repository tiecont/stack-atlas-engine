//go:build linux

package gosandbox

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

const (
	helperEnvKey      = "_STACK_ATLAS_SANDBOX_HELPER"
	helperEnvVal      = "gosandbox-v1"
	probeEnvKey       = "_STACK_ATLAS_SANDBOX_PROBE"
	helperTargetEnv   = "_STACK_ATLAS_TARGET_BIN"
	helperCPUEnv      = "_STACK_ATLAS_RLIMIT_CPU"
	helperASEnv       = "_STACK_ATLAS_RLIMIT_AS"
	helperFSizeEnv    = "_STACK_ATLAS_RLIMIT_FSIZE"
	helperNProcEnv    = "_STACK_ATLAS_RLIMIT_NPROC"
	sandboxContainerU = 65534
	sandboxContainerG = 65534
	rlimitNproc       = 6 // Linux RLIMIT_NPROC constant (not exported in Go stdlib syscall).
	rlimInfinity      = ^uint64(0)
)

func init() {
	if os.Getenv(probeEnvKey) == "1" {
		os.Exit(0)
	}
	if os.Getenv(helperEnvKey) == helperEnvVal {
		runSandboxHelper()
	}
}

func runSandboxHelper() {
	targetBin := os.Getenv(helperTargetEnv)
	if targetBin == "" {
		fmt.Fprintln(os.Stderr, "sandbox helper: missing target binary")
		os.Exit(127)
	}

	if err := applyEnvRLimit(syscall.RLIMIT_FSIZE, helperFSizeEnv); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: set RLIMIT_FSIZE: %v\n", err)
		os.Exit(127)
	}
	if err := applyEnvRLimit(syscall.RLIMIT_CPU, helperCPUEnv); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: set RLIMIT_CPU: %v\n", err)
		os.Exit(127)
	}
	if err := applyEnvRLimit(syscall.RLIMIT_AS, helperASEnv); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: set RLIMIT_AS: %v\n", err)
		os.Exit(127)
	}
	if err := applyEnvRLimit(rlimitNproc, helperNProcEnv); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: set RLIMIT_NPROC: %v\n", err)
		os.Exit(127)
	}

	cleanEnv := make([]string, 0, len(os.Environ()))
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "_STACK_ATLAS_") {
			continue
		}
		cleanEnv = append(cleanEnv, entry)
	}

	if err := syscall.Exec(targetBin, os.Args, cleanEnv); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: exec %s: %v\n", targetBin, err)
		os.Exit(127)
	}
}

func applyEnvRLimit(resource int, envKey string) error {
	raw := os.Getenv(envKey)
	if raw == "" {
		return nil
	}
	desired, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return err
	}
	var cur syscall.Rlimit
	if err := syscall.Getrlimit(resource, &cur); err != nil {
		return err
	}
	target := desired
	if cur.Max != rlimInfinity && target > cur.Max {
		target = cur.Max
	}
	lim := syscall.Rlimit{Cur: target, Max: target}
	if resource == syscall.RLIMIT_CPU {
		maxVal := target + 1
		if cur.Max != rlimInfinity && maxVal > cur.Max {
			maxVal = cur.Max
		}
		lim.Max = maxVal
	}
	return syscall.Setrlimit(resource, &lim)
}

// ProbeNamespaceSupport verifies whether the host kernel allows unprivileged
// user, network, and IPC namespaces for sandboxed child processes.
func ProbeNamespaceSupport() (bool, error) {
	exe, err := os.Executable()
	if err != nil {
		return false, fmt.Errorf("resolve executable for namespace probe: %w", err)
	}
	cmd := exec.Command(exe)
	cmd.Env = []string{probeEnvKey + "=1"}
	cmd.SysProcAttr = namespaceSysProcAttr()
	if err := cmd.Run(); err != nil {
		return false, err
	}
	return true, nil
}

func namespaceSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Setpgid:    true,
		Cloneflags: syscall.CLONE_NEWUSER | syscall.CLONE_NEWNET | syscall.CLONE_NEWIPC,
		UidMappings: []syscall.SysProcIDMap{
			{ContainerID: sandboxContainerU, HostID: os.Getuid(), Size: 1},
		},
		GidMappings: []syscall.SysProcIDMap{
			{ContainerID: sandboxContainerG, HostID: os.Getgid(), Size: 1},
		},
		GidMappingsEnableSetgroups: false,
	}
}

func configureCommandIsolation(
	cmd *exec.Cmd,
	goBinary string,
	goArgs []string,
	env []string,
	limits rlimitConfig,
	useNamespaces bool,
) error {
	selfExe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve sandbox helper executable: %w", err)
	}

	cmd.Path = selfExe
	cmd.Args = append([]string{goBinary}, goArgs...)

	helperEnv := make([]string, 0, len(env)+6)
	helperEnv = append(helperEnv, env...)
	helperEnv = append(helperEnv,
		helperEnvKey+"="+helperEnvVal,
		helperTargetEnv+"="+goBinary,
		fmt.Sprintf("%s=%d", helperFSizeEnv, limits.fsizeBytes),
		fmt.Sprintf("%s=%d", helperCPUEnv, limits.cpuSeconds),
		fmt.Sprintf("%s=%d", helperASEnv, limits.addressSpaceBytes),
	)
	if limits.nprocLimit > 0 {
		helperEnv = append(helperEnv, fmt.Sprintf("%s=%d", helperNProcEnv, limits.nprocLimit))
	}
	cmd.Env = helperEnv

	if useNamespaces {
		cmd.SysProcAttr = namespaceSysProcAttr()
	} else {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}
	return nil
}

func killProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	if pid > 0 {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	}
	_ = cmd.Process.Kill()
}

func isNamespaceDeniedErr(err error) bool {
	return errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.ENOSYS)
}

func countCurrentUIDTasks() uint64 {
	uid := uint32(os.Getuid())
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	var total uint64
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == "" || name[0] < '0' || name[0] > '9' {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok || st.Uid != uid {
			continue
		}
		tasks, err := os.ReadDir(filepath.Join("/proc", name, "task"))
		if err != nil {
			total++
			continue
		}
		total += uint64(len(tasks))
	}
	return total
}
