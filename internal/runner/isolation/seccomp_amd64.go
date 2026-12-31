//go:build linux && amd64

package isolation

import (
	"syscall"
	"unsafe"
)

const (
	prSetSeccomp      = 22
	seccompModeFilter = 2
	auditArchNative   = 0xc000003e // AUDIT_ARCH_X86_64

	bpfLD   = 0x00
	bpfJMP  = 0x05
	bpfRET  = 0x06
	bpfW    = 0x00
	bpfABS  = 0x20
	bpfJEQ  = 0x10
	bpfJSET = 0x40
	bpfK    = 0x00

	seccompRetErrno = 0x00050000
	seccompRetAllow = 0x7fff0000

	// Bitmask of all Linux CLONE_NEW* namespace flags:
	// CLONE_NEWTIME | CLONE_NEWNS | CLONE_NEWCGROUP | CLONE_NEWUTS |
	// CLONE_NEWIPC | CLONE_NEWUSER | CLONE_NEWPID | CLONE_NEWNET.
	cloneNewNamespacesMask = 0x7e020080

	nrClone  = 56
	nrClone3 = 435
)

type sockFilter struct {
	code uint16
	jt   uint8
	jf   uint8
	k    uint32
}

type sockFprog struct {
	len    uint16
	_      [6]byte
	filter *sockFilter
}

// installChildSeccompFilter installs a compact classic BPF seccomp filter right
// before syscall.Exec so untrusted learner code cannot invoke namespace, mount,
// memory-locking, fileless-exec, priority/scheduler, or global sync syscalls.
func installChildSeccompFilter() error {
	blockedSyscalls := []uint32{
		101, // ptrace
		126, // capset
		141, // setpriority
		144, // sched_setscheduler
		149, // mlock
		150, // munlock
		151, // mlockall
		152, // munlockall
		155, // pivot_root
		161, // chroot
		162, // sync
		165, // mount
		166, // umount2
		203, // sched_setaffinity
		246, // kexec_load
		248, // add_key
		249, // request_key
		250, // keyctl
		251, // ioprio_set
		272, // unshare
		298, // perf_event_open
		304, // open_by_handle_at
		306, // syncfs
		308, // setns
		314, // sched_setattr
		319, // memfd_create
		320, // kexec_file_load
		321, // bpf
		322, // execveat
		323, // userfaultfd
		325, // mlock2
		428, // open_tree
		429, // move_mount
		430, // fsopen
		431, // fsconfig
		432, // fsmount
		433, // fspick
		442, // mount_setattr
	}

	ins := make([]sockFilter, 0, 12+len(blockedSyscalls)*2)

	// 1. Validate architecture == AUDIT_ARCH_X86_64 (blocks x86 32-bit ABI bypass).
	ins = append(ins,
		sockFilter{code: bpfLD | bpfW | bpfABS, k: 4},
		sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 1, jf: 0, k: auditArchNative},
		sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.EPERM)},
	)

	// 2. Load syscall number (offset 0 in struct seccomp_data).
	ins = append(ins, sockFilter{code: bpfLD | bpfW | bpfABS, k: 0})

	// 3. Return ENOSYS for clone3 so runtimes transparently fall back to clone(),
	// where namespace creation flags are inspected directly.
	ins = append(ins,
		sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 0, jf: 1, k: nrClone3},
		sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.ENOSYS)},
	)

	// 4. Block clone() if any CLONE_NEW* bit is set in args[0] (offset 16, low 32 bits).
	ins = append(ins,
		sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 0, jf: 4, k: nrClone},
		sockFilter{code: bpfLD | bpfW | bpfABS, k: 16},
		sockFilter{code: bpfJMP | bpfJSET | bpfK, jt: 0, jf: 1, k: cloneNewNamespacesMask},
		sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.EPERM)},
		sockFilter{code: bpfRET | bpfK, k: seccompRetAllow},
	)

	// 5. Unconditionally return EPERM for blocked syscalls.
	for _, nr := range blockedSyscalls {
		ins = append(ins,
			sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 0, jf: 1, k: nr},
			sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.EPERM)},
		)
	}

	// 6. Default allow for ordinary Go/Python/Node/SQLite runtime syscalls.
	ins = append(ins, sockFilter{code: bpfRET | bpfK, k: seccompRetAllow})

	prog := sockFprog{
		len:    uint16(len(ins)),
		filter: &ins[0],
	}
	_, _, errno := syscall.RawSyscall6(
		syscall.SYS_PRCTL,
		prSetSeccomp,
		seccompModeFilter,
		uintptr(unsafe.Pointer(&prog)),
		0, 0, 0,
	)
	if errno != 0 {
		return errno
	}
	return nil
}
