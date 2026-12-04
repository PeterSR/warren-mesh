//go:build unix

package daemon

import "syscall"

// syscallKill0 reports whether a process is gone (an error) or still there.
func syscallKill0(pid int) error { return syscall.Kill(pid, 0) }
