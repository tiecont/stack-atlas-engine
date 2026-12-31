//go:build linux && arm64

package isolation

import (
	"syscall"
	"unsafe"
)

const (
	prSetSeccomp      = 22
	seccompModeFilter = 2
	auditArchNative   = 0xc00000b7 // AUDIT_ARCH_AARCH64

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

	cloneNewNamespacesMask = 0x7e020080

	nrClone  = 220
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

func installChildSeccompFilter() error {
	// Generic Linux asm-generic/unistd.h syscall numbers for arm64.
	blockedSyscalls := []uint32{
		30,  // ioprio_set
		39,  // umount2
		40,  // mount
		41,  // pivot_root
		51,  // chroot
		81,  // sync
		91,  // capset
		97,  // unshare
		104, // kexec_load
		117, // ptrace
		119, // sched_setscheduler
		122, // sched_setaffinity
		140, // setpriority
		217, // add_key
		218, // request_key
		219, // keyctl
		228, // mlock
		229, // munlock
		230, // mlockall
		231, // munlockall
		241, // perf_event_open
		264, // open_by_handle_at
		267, // syncfs
		268, // setns
		274, // sched_setattr
		279, // memfd_create
		280, // bpf
		281, // execveat
		282, // userfaultfd
		284, // mlock2
		294, // kexec_file_load
		428, // open_tree
		429, // move_mount
		430, // fsopen
		431, // fsconfig
		432, // fsmount
		433, // fspick
		442, // mount_setattr
	}

	ins := make([]sockFilter, 0, 12+len(blockedSyscalls)*2)

	ins = append(ins,
		sockFilter{code: bpfLD | bpfW | bpfABS, k: 4},
		sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 1, jf: 0, k: auditArchNative},
		sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.EPERM)},
	)
	ins = append(ins, sockFilter{code: bpfLD | bpfW | bpfABS, k: 0})
	ins = append(ins,
		sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 0, jf: 1, k: nrClone3},
		sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.ENOSYS)},
	)
	ins = append(ins,
		sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 0, jf: 4, k: nrClone},
		sockFilter{code: bpfLD | bpfW | bpfABS, k: 16},
		sockFilter{code: bpfJMP | bpfJSET | bpfK, jt: 0, jf: 1, k: cloneNewNamespacesMask},
		sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.EPERM)},
		sockFilter{code: bpfRET | bpfK, k: seccompRetAllow},
	)
	for _, nr := range blockedSyscalls {
		ins = append(ins,
			sockFilter{code: bpfJMP | bpfJEQ | bpfK, jt: 0, jf: 1, k: nr},
			sockFilter{code: bpfRET | bpfK, k: seccompRetErrno | uint32(syscall.EPERM)},
		)
	}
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
