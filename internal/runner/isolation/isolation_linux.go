//go:build linux

package isolation

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"stack-atlas-engine/internal/execution"
)

const (
	helperEnvKey        = "_STACK_ATLAS_SANDBOX_HELPER"
	helperEnvVal        = "isolation-v3"
	probeEnvKey         = "_STACK_ATLAS_SANDBOX_PROBE"
	probeBaseDirEnv     = "_STACK_ATLAS_PROBE_BASE_DIR"
	probeSessionDirEnv  = "_STACK_ATLAS_PROBE_SESSION_DIR"
	probeRODirEnv       = "_STACK_ATLAS_PROBE_RO_DIR"
	probeSiblingEnv     = "_STACK_ATLAS_PROBE_SIBLING_PATH"
	helperTargetEnv     = "_STACK_ATLAS_TARGET_BIN"
	helperWorkDirEnv    = "_STACK_ATLAS_WORKDIR"
	helperSessionDirEnv = "_STACK_ATLAS_SESSION_DIR"
	helperBaseTmpEnv    = "_STACK_ATLAS_BASE_TEMP_DIR"
	helperUseNSEnv      = "_STACK_ATLAS_USE_NAMESPACES"
	helperROBindEnv     = "_STACK_ATLAS_RO_BIND_PATHS"
	helperCPUEnv        = "_STACK_ATLAS_RLIMIT_CPU"
	helperASEnv         = "_STACK_ATLAS_RLIMIT_AS"
	helperFSizeEnv      = "_STACK_ATLAS_RLIMIT_FSIZE"
	helperNProcEnv      = "_STACK_ATLAS_RLIMIT_NPROC"
	roBindSeparator     = "\x1f"
	sandboxContainerUID = 65534
	sandboxContainerGID = 65534
	rlimitNproc         = 6 // Linux RLIMIT_NPROC constant.
	rlimInfinity        = ^uint64(0)

	capSetPCap        = 8
	capSysAdmin       = 21
	prSetDumpable     = 4
	prCapBsetDrop     = 24
	prSetNoNewPrivs   = 38
	prCapAmbient      = 47
	prCapAmbientClear = 4
	linuxCapVersion3  = 0x20080522
	cgroup2SuperMagic = 0x63677270

	// Linux 5.2+ mount API syscall numbers (identical on amd64 and arm64).
	sysOpenTree       = 428
	sysMoveMount      = 429
	openTreeClone     = 0x00000001
	openTreeCloexec   = 0x00080000
	atRecursive       = 0x00008000
	atFDCWD           = ^uintptr(99) // -100
	moveMountFEmpty   = 0x00000004
	sensitiveMaskOpts = "size=1m,mode=0555"
	tmpfsMaskOpts     = "size=128m,mode=0700"
)

var sensitiveMaskPaths = []string{
	"/etc/stack-atlas",
	"/run",
	"/var/run",
	"/root",
	"/dev/shm",
}

type capHeader struct {
	version uint32
	pid     int32
}

type capData struct {
	effective   uint32
	permitted   uint32
	inheritable uint32
}

func init() {
	if os.Getenv(probeEnvKey) == "1" {
		runNamespaceProbeChild()
	}
	if os.Getenv(helperEnvKey) == helperEnvVal {
		runSandboxHelper()
	}
}

func runNamespaceProbeChild() {
	if os.Getpid() != 1 {
		fmt.Fprintf(os.Stderr, "sandbox probe: expected PID 1 in PID namespace, got %d\n", os.Getpid())
		os.Exit(11)
	}
	probeBase := os.Getenv(probeBaseDirEnv)
	probeSession := os.Getenv(probeSessionDirEnv)
	probeRODir := os.Getenv(probeRODirEnv)
	probeSibling := os.Getenv(probeSiblingEnv)
	if probeBase == "" || probeSession == "" || probeRODir == "" || probeSibling == "" {
		fmt.Fprintln(os.Stderr, "sandbox probe: missing probe directory environment variables")
		os.Exit(12)
	}
	// Exercise the full production mount isolation path (private /proc, open_tree +
	// move_mount per-job tmpfs temp-root masking, RO bind mounts, sensitive masks)
	// so /readyz fails closed if pod seccomp or AppArmor blocks open_tree/move_mount.
	if err := setupMountNamespace(probeSession, probeBase, []string{probeRODir}); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox probe: mount namespace setup: %v\n", err)
		os.Exit(12)
	}
	// Verify private /proc exposes ONLY PID 1.
	entries, err := os.ReadDir("/proc")
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox probe: read /proc: %v\n", err)
		os.Exit(13)
	}
	for _, entry := range entries {
		name := entry.Name()
		if len(name) > 0 && name[0] >= '0' && name[0] <= '9' && name != "1" {
			fmt.Fprintf(os.Stderr, "sandbox probe: host PID %s leaked in /proc\n", name)
			os.Exit(14)
		}
	}
	// Verify per-job temp-root masking hid sibling directories while preserving active sessionDir.
	if _, statErr := os.Stat(probeSibling); !errors.Is(statErr, os.ErrNotExist) {
		fmt.Fprintf(os.Stderr, "sandbox probe: sibling path %q remained visible after tmpfs masking (err=%v)\n", probeSibling, statErr)
		os.Exit(20)
	}
	if _, statErr := os.Stat(probeSession); statErr != nil {
		fmt.Fprintf(os.Stderr, "sandbox probe: active session dir %q inaccessible after move_mount: %v\n", probeSession, statErr)
		os.Exit(21)
	}
	// Verify read-only bind mount actually prevents writes.
	if writeErr := os.WriteFile(filepath.Join(probeRODir, "probe.txt"), []byte("x"), 0o600); writeErr == nil {
		fmt.Fprintln(os.Stderr, "sandbox probe: read-only bind mount unexpectedly allowed writes")
		os.Exit(15)
	}
	if err := dropAllCapabilities(); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox probe: drop capabilities: %v\n", err)
		os.Exit(16)
	}
	if err := setNoNewPrivs(); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox probe: PR_SET_NO_NEW_PRIVS: %v\n", err)
		os.Exit(17)
	}
	if err := setNonDumpable(); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox probe: PR_SET_DUMPABLE: %v\n", err)
		os.Exit(23)
	}
	if err := installChildSeccompFilter(); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox probe: child seccomp filter: %v\n", err)
		os.Exit(18)
	}
	if unshareErr := syscall.Unshare(syscall.CLONE_NEWUSER); !errors.Is(unshareErr, syscall.EPERM) {
		fmt.Fprintf(os.Stderr, "sandbox probe: expected child seccomp to block unshare(CLONE_NEWUSER) with EPERM, got %v\n", unshareErr)
		os.Exit(19)
	}
	if treeFD, openTreeErr := openTreeCloneFD(probeSession); !errors.Is(openTreeErr, syscall.EPERM) {
		if treeFD >= 0 {
			_ = syscall.Close(treeFD)
		}
		fmt.Fprintf(os.Stderr, "sandbox probe: expected child seccomp to block open_tree with EPERM, got %v\n", openTreeErr)
		os.Exit(22)
	}
	os.Exit(0)
}

func runSandboxHelper() {
	targetBin := os.Getenv(helperTargetEnv)
	if targetBin == "" {
		fmt.Fprintln(os.Stderr, "sandbox helper: missing target binary")
		os.Exit(127)
	}

	useNS := os.Getenv(helperUseNSEnv) == "1"
	if useNS {
		var roPaths []string
		if raw := os.Getenv(helperROBindEnv); raw != "" {
			for _, p := range strings.Split(raw, roBindSeparator) {
				if p != "" {
					roPaths = append(roPaths, p)
				}
			}
		}
		sessionDir := os.Getenv(helperSessionDirEnv)
		baseTempDir := os.Getenv(helperBaseTmpEnv)
		if err := setupMountNamespace(sessionDir, baseTempDir, roPaths); err != nil {
			fmt.Fprintf(os.Stderr, "sandbox helper: mount namespace setup: %v\n", err)
			os.Exit(127)
		}
		// Re-anchor cwd after mount operations so relative paths resolve through
		// newly mounted tmpfs / read-only bind mounts rather than pre-mount vfsmounts.
		if wd := os.Getenv(helperWorkDirEnv); wd != "" {
			if err := os.Chdir(wd); err != nil {
				fmt.Fprintf(os.Stderr, "sandbox helper: chdir %s: %v\n", wd, err)
				os.Exit(127)
			}
		}
		if err := dropAllCapabilities(); err != nil {
			fmt.Fprintf(os.Stderr, "sandbox helper: drop capabilities: %v\n", err)
			os.Exit(127)
		}
	}

	if err := setNoNewPrivs(); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: PR_SET_NO_NEW_PRIVS: %v\n", err)
		os.Exit(127)
	}
	if err := setNonDumpable(); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: PR_SET_DUMPABLE: %v\n", err)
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
	if err := applyEnvRLimit(rlimitNproc, helperNProcEnv); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: set RLIMIT_NPROC: %v\n", err)
		os.Exit(127)
	}

	// Prepare RLIMIT_AS, sanitized env, execve pointers, and seccomp filter BEFORE
	// lowering RLIMIT_AS so zero Go heap allocations happen under the capped virtual
	// address space (prevents OOM in Go's runtime/TSAN before execve).
	asLim, hasASLim, err := prepareEnvRLimit(syscall.RLIMIT_AS, helperASEnv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: parse RLIMIT_AS: %v\n", err)
		os.Exit(127)
	}

	cleanEnv := make([]string, 0, len(os.Environ()))
	for _, entry := range os.Environ() {
		// Strip ALL internal sandbox helper control vars so /proc/self/environ
		// never exposes internal engine state or secrets.
		if strings.HasPrefix(entry, "_STACK_ATLAS_") {
			continue
		}
		cleanEnv = append(cleanEnv, entry)
	}

	argv0, err := syscall.BytePtrFromString(targetBin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: invalid target binary %s: %v\n", targetBin, err)
		os.Exit(127)
	}
	argv, err := syscall.SlicePtrFromStrings(os.Args)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: invalid args: %v\n", err)
		os.Exit(127)
	}
	envv, err := syscall.SlicePtrFromStrings(cleanEnv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: invalid env: %v\n", err)
		os.Exit(127)
	}

	if err := installChildSeccompFilter(); err != nil {
		fmt.Fprintf(os.Stderr, "sandbox helper: install child seccomp filter: %v\n", err)
		os.Exit(127)
	}

	if hasASLim {
		if err := syscall.Setrlimit(syscall.RLIMIT_AS, &asLim); err != nil {
			fmt.Fprintf(os.Stderr, "sandbox helper: set RLIMIT_AS: %v\n", err)
			os.Exit(127)
		}
	}

	_, _, errno := syscall.RawSyscall(
		syscall.SYS_EXECVE,
		uintptr(unsafe.Pointer(argv0)),
		uintptr(unsafe.Pointer(&argv[0])),
		uintptr(unsafe.Pointer(&envv[0])),
	)
	runtime.KeepAlive(argv0)
	runtime.KeepAlive(argv)
	runtime.KeepAlive(envv)
	fmt.Fprintf(os.Stderr, "sandbox helper: exec %s: %v\n", targetBin, errno)
	os.Exit(127)
}

func setupMountNamespace(sessionDir, baseTempDir string, roBindPaths []string) error {
	// 1. Make all mounts private so changes inside the sandbox never propagate to host.
	if err := syscall.Mount("", "/", "", syscall.MS_REC|syscall.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("make mounts private: %w", err)
	}

	// 2. Mount a fresh private /proc reflecting ONLY the isolated PID namespace (fail closed).
	if err := syscall.Mount("proc", "/proc", "proc", syscall.MS_NOSUID|syscall.MS_NOEXEC|syscall.MS_NODEV, ""); err != nil {
		return fmt.Errorf("mount private /proc: %w", err)
	}

	// 3. Mask /tmp and baseTempDir with size-capped per-job tmpfs while preserving
	// ONLY the active job's sessionDir (and any external roBindPaths living under
	// those masked roots) via detached open_tree + move_mount so sibling concurrent
	// job workspaces are completely invisible and unreachable.
	if sessionDir != "" {
		if err := maskTempRootsForSession(sessionDir, baseTempDir, roBindPaths); err != nil {
			return fmt.Errorf("mask temp roots: %w", err)
		}
	}

	// 4. Enforce read-only bind mounts on every requested directory (fail closed).
	for _, dir := range roBindPaths {
		if err := bindMountReadOnly(dir); err != nil {
			return fmt.Errorf("bind mount read-only %q: %w", dir, err)
		}
	}

	// 5. Overmount empty read-only tmpfs onto sensitive host/container directories when present.
	for _, p := range sensitiveMaskPaths {
		info, err := os.Lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			continue
		}
		// Skip symlinks (e.g. /var/run -> /run is automatically masked via /run).
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if err := syscall.Mount("tmpfs", p, "tmpfs", syscall.MS_RDONLY|syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOEXEC, sensitiveMaskOpts); err != nil {
			return fmt.Errorf("mask sensitive path %q: %w", p, err)
		}
	}

	return nil
}

func maskTempRootsForSession(sessionDir, baseTempDir string, roBindPaths []string) error {
	cleanSession := filepath.Clean(sessionDir)
	maskRoots := collectTempMaskRoots(cleanSession, baseTempDir)
	if len(maskRoots) == 0 {
		return nil
	}

	type savedTree struct {
		path string
		fd   int
	}
	var saved []savedTree
	defer func() {
		for _, s := range saved {
			if s.fd >= 0 {
				_ = syscall.Close(s.fd)
			}
		}
	}()

	// Always preserve the active job's sessionDir if it resides under a masked root.
	if isUnderAnyRoot(cleanSession, maskRoots) {
		fd, err := openTreeCloneFD(cleanSession)
		if err != nil {
			return fmt.Errorf("open_tree sessionDir %q: %w", cleanSession, err)
		}
		saved = append(saved, savedTree{path: cleanSession, fd: fd})
	}

	// Preserve external read-only bind paths (e.g. stdlibCacheDir created in /tmp
	// during tests) that live under a masked root and outside sessionDir.
	seenSaved := map[string]struct{}{cleanSession: {}}
	for _, raw := range roBindPaths {
		cleanRO := filepath.Clean(raw)
		if cleanRO == "" || isSameOrUnder(cleanRO, cleanSession) {
			continue
		}
		if _, dup := seenSaved[cleanRO]; dup {
			continue
		}
		if isUnderAnyRoot(cleanRO, maskRoots) {
			fd, err := openTreeCloneFD(cleanRO)
			if err != nil {
				return fmt.Errorf("open_tree roBindPath %q: %w", cleanRO, err)
			}
			saved = append(saved, savedTree{path: cleanRO, fd: fd})
			seenSaved[cleanRO] = struct{}{}
		}
	}

	// Overmount each temp root with a fresh, empty, size-capped per-job tmpfs.
	for _, root := range maskRoots {
		if err := syscall.Mount("tmpfs", root, "tmpfs", syscall.MS_NOSUID|syscall.MS_NODEV, tmpfsMaskOpts); err != nil {
			return fmt.Errorf("mount tmpfs on %q: %w", root, err)
		}
	}

	// Restore ONLY the active job's sessionDir and required external RO paths.
	for _, s := range saved {
		if err := os.MkdirAll(s.path, 0o700); err != nil {
			return fmt.Errorf("mkdir restored mountpoint %q: %w", s.path, err)
		}
		if err := moveMountFromFD(s.fd, s.path); err != nil {
			return fmt.Errorf("move_mount %q: %w", s.path, err)
		}
	}
	return nil
}

func collectTempMaskRoots(cleanSession, baseTempDir string) []string {
	var roots []string
	if info, err := os.Lstat("/tmp"); err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
		roots = append(roots, "/tmp")
	}
	cleanBase := filepath.Clean(baseTempDir)
	if cleanBase == "" || cleanBase == "." {
		cleanBase = filepath.Dir(cleanSession)
	}
	if cleanBase != "" && cleanBase != "/" && !isSameOrUnder(cleanBase, "/tmp") {
		if info, err := os.Lstat(cleanBase); err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			roots = append(roots, cleanBase)
		}
	}
	return roots
}

func isSameOrUnder(path, root string) bool {
	p := filepath.Clean(path)
	r := filepath.Clean(root)
	return p == r || strings.HasPrefix(p, r+string(filepath.Separator))
}

func isUnderAnyRoot(path string, roots []string) bool {
	for _, r := range roots {
		if isSameOrUnder(path, r) && filepath.Clean(path) != filepath.Clean(r) {
			return true
		}
	}
	return false
}

func openTreeCloneFD(path string) (int, error) {
	p, err := syscall.BytePtrFromString(path)
	if err != nil {
		return -1, err
	}
	fd, _, errno := syscall.Syscall(
		sysOpenTree,
		atFDCWD,
		uintptr(unsafe.Pointer(p)),
		openTreeClone|openTreeCloexec|atRecursive,
	)
	if errno != 0 {
		return -1, errno
	}
	return int(fd), nil
}

func moveMountFromFD(treeFD int, dst string) error {
	empty, err := syscall.BytePtrFromString("")
	if err != nil {
		return err
	}
	d, err := syscall.BytePtrFromString(dst)
	if err != nil {
		return err
	}
	_, _, errno := syscall.Syscall6(
		sysMoveMount,
		uintptr(treeFD),
		uintptr(unsafe.Pointer(empty)),
		atFDCWD,
		uintptr(unsafe.Pointer(d)),
		moveMountFEmpty,
		0,
	)
	if errno != 0 {
		return errno
	}
	return nil
}

func bindMountReadOnly(target string) error {
	if err := syscall.Mount(target, target, "", syscall.MS_BIND|syscall.MS_REC, ""); err != nil {
		return err
	}
	var st syscall.Statfs_t
	var extraFlags uintptr
	if err := syscall.Statfs(target, &st); err == nil {
		const preservedMask = syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_NOEXEC |
			syscall.MS_NOATIME | syscall.MS_NODIRATIME | syscall.MS_RELATIME
		extraFlags = uintptr(st.Flags) & preservedMask
	}
	remountFlags := uintptr(syscall.MS_BIND|syscall.MS_REMOUNT|syscall.MS_RDONLY) | extraFlags
	return syscall.Mount("", target, "", remountFlags, "")
}

func setNoNewPrivs() error {
	_, _, errno := syscall.RawSyscall6(syscall.SYS_PRCTL, prSetNoNewPrivs, 1, 0, 0, 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

func setNonDumpable() error {
	_, _, errno := syscall.RawSyscall6(syscall.SYS_PRCTL, prSetDumpable, 0, 0, 0, 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}

func dropAllCapabilities() error {
	_, _, errno := syscall.RawSyscall6(syscall.SYS_PRCTL, prCapAmbient, prCapAmbientClear, 0, 0, 0, 0)
	if errno != 0 && errno != syscall.EINVAL {
		return fmt.Errorf("clear ambient caps: %w", errno)
	}
	for capNum := uintptr(0); capNum <= 63; capNum++ {
		_, _, errDrop := syscall.RawSyscall6(syscall.SYS_PRCTL, prCapBsetDrop, capNum, 0, 0, 0, 0)
		if errDrop == syscall.EINVAL {
			break
		}
	}
	hdr := capHeader{version: linuxCapVersion3, pid: 0}
	var data [2]capData
	_, _, errno = syscall.RawSyscall(syscall.SYS_CAPSET, uintptr(unsafe.Pointer(&hdr)), uintptr(unsafe.Pointer(&data[0])), 0)
	if errno != 0 {
		return fmt.Errorf("capset zero: %w", errno)
	}
	return nil
}

func prepareEnvRLimit(resource int, envKey string) (syscall.Rlimit, bool, error) {
	raw := os.Getenv(envKey)
	if raw == "" {
		return syscall.Rlimit{}, false, nil
	}
	desired, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return syscall.Rlimit{}, false, err
	}
	var cur syscall.Rlimit
	if err := syscall.Getrlimit(resource, &cur); err != nil {
		return syscall.Rlimit{}, false, err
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
	return lim, true, nil
}

func applyEnvRLimit(resource int, envKey string) error {
	lim, ok, err := prepareEnvRLimit(resource, envKey)
	if err != nil || !ok {
		return err
	}
	return syscall.Setrlimit(resource, &lim)
}

// ProbeNamespaceSupport verifies whether the host kernel and active pod seccomp
// profile allow unprivileged user, network, IPC, PID, and mount namespaces with
// private /proc (PID 1 only), open_tree + move_mount per-job temp-root masking
// hiding sibling directories, real read-only bind mounts, PR_SET_NO_NEW_PRIVS,
// and child seccomp-BPF blocking unshare and open_tree before execve.
func ProbeNamespaceSupport() (bool, error) {
	exe, err := os.Executable()
	if err != nil {
		return false, fmt.Errorf("resolve executable for namespace probe: %w", err)
	}
	probeBase, err := os.MkdirTemp("", "stack-atlas-nsprobe-*")
	if err != nil {
		return false, fmt.Errorf("create namespace probe temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(probeBase) }()

	probeSession := filepath.Join(probeBase, "session")
	probeRODir := filepath.Join(probeSession, "ro")
	probeSiblingDir := filepath.Join(probeBase, "sibling")
	probeSiblingFile := filepath.Join(probeSiblingDir, "secret.txt")
	for _, dir := range []string{probeRODir, probeSiblingDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return false, fmt.Errorf("create namespace probe subdir %q: %w", dir, err)
		}
	}
	if err := os.WriteFile(probeSiblingFile, []byte("probe-sibling"), 0o600); err != nil {
		return false, fmt.Errorf("write namespace probe sibling marker: %w", err)
	}

	cmd := exec.Command(exe)
	cmd.Env = []string{
		probeEnvKey + "=1",
		probeBaseDirEnv + "=" + probeBase,
		probeSessionDirEnv + "=" + probeSession,
		probeRODirEnv + "=" + probeRODir,
		probeSiblingEnv + "=" + probeSiblingFile,
	}
	cmd.SysProcAttr = namespaceSysProcAttr()
	if out, err := cmd.CombinedOutput(); err != nil {
		msg := strings.TrimSpace(string(out))
		if msg != "" {
			return false, fmt.Errorf("%w: %s", err, msg)
		}
		return false, err
	}
	return true, nil
}

func namespaceSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Setpgid: true,
		Cloneflags: syscall.CLONE_NEWUSER |
			syscall.CLONE_NEWNET |
			syscall.CLONE_NEWIPC |
			syscall.CLONE_NEWPID |
			syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{
			{ContainerID: sandboxContainerUID, HostID: os.Getuid(), Size: 1},
		},
		GidMappings: []syscall.SysProcIDMap{
			{ContainerID: sandboxContainerGID, HostID: os.Getgid(), Size: 1},
		},
		GidMappingsEnableSetgroups: false,
		AmbientCaps:                []uintptr{capSysAdmin, capSetPCap},
	}
}

func configureCommandIsolation(
	cmd *exec.Cmd,
	targetBinary string,
	targetArgs []string,
	env []string,
	limits RLimitConfig,
	useNamespaces bool,
	sessionDir string,
	baseTempDir string,
	roBindPaths []string,
	cgroup *JobCgroup,
) error {
	selfExe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve sandbox helper executable: %w", err)
	}

	cmd.Path = selfExe
	cmd.Args = append([]string{targetBinary}, targetArgs...)

	helperEnv := make([]string, 0, len(env)+12)
	helperEnv = append(helperEnv, env...)
	helperEnv = append(helperEnv,
		helperEnvKey+"="+helperEnvVal,
		helperTargetEnv+"="+targetBinary,
	)
	if cmd.Dir != "" {
		helperEnv = append(helperEnv, helperWorkDirEnv+"="+cmd.Dir)
	}
	if useNamespaces {
		helperEnv = append(helperEnv, helperUseNSEnv+"=1")
		if sessionDir != "" {
			helperEnv = append(helperEnv, helperSessionDirEnv+"="+sessionDir)
		}
		if baseTempDir != "" {
			helperEnv = append(helperEnv, helperBaseTmpEnv+"="+baseTempDir)
		}
		if len(roBindPaths) > 0 {
			helperEnv = append(helperEnv, helperROBindEnv+"="+strings.Join(roBindPaths, roBindSeparator))
		}
	}
	if limits.FSizeBytes > 0 {
		helperEnv = append(helperEnv, fmt.Sprintf("%s=%d", helperFSizeEnv, limits.FSizeBytes))
	}
	if limits.CPUSeconds > 0 {
		helperEnv = append(helperEnv, fmt.Sprintf("%s=%d", helperCPUEnv, limits.CPUSeconds))
	}
	if limits.AddressSpaceBytes > 0 {
		helperEnv = append(helperEnv, fmt.Sprintf("%s=%d", helperASEnv, limits.AddressSpaceBytes))
	}
	if limits.NProcLimit > 0 {
		helperEnv = append(helperEnv, fmt.Sprintf("%s=%d", helperNProcEnv, limits.NProcLimit))
	}
	cmd.Env = helperEnv

	if useNamespaces {
		cmd.SysProcAttr = namespaceSysProcAttr()
	} else {
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}
	if cgroup != nil && cgroup.useCgroupFD && cgroup.dirFile != nil {
		cmd.SysProcAttr.UseCgroupFD = true
		cmd.SysProcAttr.CgroupFD = int(cgroup.dirFile.Fd())
	}
	return nil
}

// KillProcessTree terminates the sandboxed PID namespace, process group, and
// optional cgroup v2 sub-cgroup atomically (including setsid() grandchildren).
func KillProcessTree(cmd *exec.Cmd, cgroup *JobCgroup) {
	if cgroup != nil {
		cgroup.Kill()
	}
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	if pid > 0 {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	}
	_ = cmd.Process.Kill()
}

// ExtractWaitStatus returns the exit code, whether termination was due to a
// signal, and the signal name when available.
func ExtractWaitStatus(waitErr error, timedOut bool) (int, bool, string) {
	if timedOut {
		return -1, true, "SIGKILL"
	}
	if waitErr == nil {
		return 0, false, ""
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok {
			if ws.Signaled() {
				sig := ws.Signal()
				return -1, true, sig.String()
			}
			return ws.ExitStatus(), false, ""
		}
		return exitErr.ExitCode(), false, ""
	}
	return -1, false, ""
}

// IsNamespaceDeniedErr reports whether err indicates a kernel permission denial
// for namespace creation.
func IsNamespaceDeniedErr(err error) bool {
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

// JobCgroup represents an ephemeral per-job cgroups v2 sub-cgroup.
type JobCgroup struct {
	dir         string
	dirFile     *os.File
	useCgroupFD bool
}

// CheckCgroupRoot verifies that a configured cgroups v2 root directory resides
// on cgroup2fs, enables required controllers (memory, pids, cpu) in
// cgroup.subtree_control, and is writable by the worker process.
func CheckCgroupRoot(cgroupRoot string) error {
	if strings.TrimSpace(cgroupRoot) == "" {
		return nil
	}
	info, err := os.Stat(cgroupRoot)
	if err != nil {
		return fmt.Errorf("cgroup root %q unavailable: %w", cgroupRoot, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("cgroup root %q is not a directory", cgroupRoot)
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(cgroupRoot, &st); err != nil {
		return fmt.Errorf("statfs cgroup root %q: %w", cgroupRoot, err)
	}
	if st.Type != cgroup2SuperMagic {
		return fmt.Errorf("cgroup root %q is not a cgroup2 filesystem (fs type 0x%x)", cgroupRoot, st.Type)
	}

	ctrlBytes, err := os.ReadFile(filepath.Join(cgroupRoot, "cgroup.subtree_control"))
	if err != nil {
		return fmt.Errorf("read cgroup.subtree_control under %q: %w", cgroupRoot, err)
	}
	enabled := make(map[string]struct{})
	for _, field := range strings.Fields(string(ctrlBytes)) {
		enabled[field] = struct{}{}
	}
	for _, req := range []string{"memory", "pids", "cpu"} {
		if _, ok := enabled[req]; !ok {
			return fmt.Errorf("cgroup root %q missing required controller %q in cgroup.subtree_control", cgroupRoot, req)
		}
	}

	probe, err := os.MkdirTemp(cgroupRoot, "stack-atlas-probe-*")
	if err != nil {
		return fmt.Errorf("cgroup root %q not writable: %w", cgroupRoot, err)
	}
	if rmErr := os.Remove(probe); rmErr != nil {
		return fmt.Errorf("remove probe cgroup %q: %w", probe, rmErr)
	}
	return nil
}

// PrepareJobCgroup creates an ephemeral per-job cgroup v2 directory under
// cgroupRoot and writes memory, PIDs, and CPU limits. Returns (nil, nil) when
// cgroupRoot is empty.
func PrepareJobCgroup(cgroupRoot string, limits execution.Limits) (*JobCgroup, error) {
	if strings.TrimSpace(cgroupRoot) == "" {
		return nil, nil
	}
	dir, err := os.MkdirTemp(cgroupRoot, "stack-atlas-job-*")
	if err != nil {
		return nil, fmt.Errorf("create per-job cgroup under %q: %w", cgroupRoot, err)
	}

	isRealCgroup2 := false
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err == nil && st.Type == cgroup2SuperMagic {
		isRealCgroup2 = true
	}

	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			if isRealCgroup2 {
				_ = os.Remove(dir)
			} else {
				_ = os.RemoveAll(dir)
			}
		}
	}()

	if limits.MemoryMB > 0 {
		memBytes := strconv.FormatInt(int64(limits.MemoryMB)*1024*1024, 10)
		if err := writeCgroupControl(filepath.Join(dir, "memory.max"), memBytes, isRealCgroup2, true); err != nil {
			return nil, fmt.Errorf("set cgroup memory.max: %w", err)
		}
		// memory.swap.max may not exist on swapless hosts; tolerate ENOENT only.
		if err := writeCgroupControl(filepath.Join(dir, "memory.swap.max"), "0", isRealCgroup2, false); err != nil {
			return nil, fmt.Errorf("set cgroup memory.swap.max: %w", err)
		}
	}
	if limits.PIDsLimit > 0 {
		if err := writeCgroupControl(filepath.Join(dir, "pids.max"), strconv.Itoa(limits.PIDsLimit), isRealCgroup2, true); err != nil {
			return nil, fmt.Errorf("set cgroup pids.max: %w", err)
		}
	}
	if limits.CPUMillicores > 0 {
		quotaUS := limits.CPUMillicores * 100 // period = 100000us (100ms)
		if err := writeCgroupControl(filepath.Join(dir, "cpu.max"), fmt.Sprintf("%d 100000", quotaUS), isRealCgroup2, true); err != nil {
			return nil, fmt.Errorf("set cgroup cpu.max: %w", err)
		}
	}

	var dirFile *os.File
	if isRealCgroup2 {
		dirFile, err = os.Open(dir)
		if err != nil {
			return nil, fmt.Errorf("open cgroup directory %q: %w", dir, err)
		}
	}

	cleanupOnErr = false
	return &JobCgroup{
		dir:         dir,
		dirFile:     dirFile,
		useCgroupFD: isRealCgroup2,
	}, nil
}

func writeCgroupControl(path, val string, isRealCgroup2 bool, required bool) error {
	if isRealCgroup2 {
		if _, err := os.Stat(path); err != nil {
			if !required && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
	}
	return os.WriteFile(path, []byte(val+"\n"), 0o600)
}

// Dir returns the created sub-cgroup directory path.
func (c *JobCgroup) Dir() string {
	if c == nil {
		return ""
	}
	return c.dir
}

// Kill terminates every task in the cgroup via cgroup.kill (Linux 5.14+),
// falling back to reading cgroup.procs and sending SIGKILL to each PID on
// older kernels where cgroup.kill does not exist.
func (c *JobCgroup) Kill() {
	if c == nil || c.dir == "" {
		return
	}
	killPath := filepath.Join(c.dir, "cgroup.kill")
	if err := os.WriteFile(killPath, []byte("1\n"), 0o600); err == nil {
		return
	}
	c.killFromProcs()
}

func (c *JobCgroup) killFromProcs() {
	procsBytes, err := os.ReadFile(filepath.Join(c.dir, "cgroup.procs"))
	if err != nil {
		return
	}
	for _, field := range strings.Fields(string(procsBytes)) {
		pid, convErr := strconv.Atoi(field)
		if convErr == nil && pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
}

// Close kills remaining processes, closes the cgroup FD, and removes the
// per-job cgroup directory using os.Remove on real cgroupfs (never RemoveAll).
func (c *JobCgroup) Close() error {
	if c == nil {
		return nil
	}
	c.Kill()
	var errs []error
	if c.dirFile != nil {
		if err := c.dirFile.Close(); err != nil {
			errs = append(errs, err)
		}
		c.dirFile = nil
	}
	if c.dir != "" {
		var rmErr error
		// Real cgroupfs returns EBUSY briefly while kernel finishes reaping killed tasks.
		for attempt := 0; attempt < 10; attempt++ {
			if c.useCgroupFD {
				rmErr = os.Remove(c.dir)
			} else {
				rmErr = os.RemoveAll(c.dir)
			}
			if rmErr == nil || errors.Is(rmErr, os.ErrNotExist) {
				rmErr = nil
				break
			}
			c.killFromProcs()
			time.Sleep(15 * time.Millisecond)
		}
		if rmErr != nil {
			errs = append(errs, rmErr)
		}
		c.dir = ""
	}
	return errors.Join(errs...)
}
