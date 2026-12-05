package warrentest

import (
	"bytes"
	"os"

	"golang.org/x/sys/unix"
)

// parentRunsExe reports whether the parent process runs the executable self.
func parentRunsExe(self string) bool {
	// proc_pidpath is not reachable without cgo (neither syscall nor
	// x/sys/unix wraps it), so this asks for the process's arguments:
	// kern.procargs2 starts with argc as an int32 and then the executable's
	// path, as given to exec, ended by a NUL. A relative path there is not
	// resolved (it would be against the parent's directory), so it names no
	// file and the check fails open: the inherited root still guards.
	raw, err := unix.SysctlRaw("kern.procargs2", os.Getppid())
	if err != nil || len(raw) <= 4 {
		return false
	}
	exe, _, _ := bytes.Cut(raw[4:], []byte{0})
	return sameExe(string(exe), self)
}
