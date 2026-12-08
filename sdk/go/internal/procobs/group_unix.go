//go:build unix

package procobs

import (
	"errors"
	"syscall"
)

// SignalGroup sends sig to the process group the process leads, or to the
// process alone when it has left that group. ErrGone says the process has
// exited.
//
// A process alone is signalled through the handle. A group is signalled by
// its id, which is the leader's pid: the kernel keeps that number reserved
// while the leader exists (alive or a zombie) or any member is left, and
// the leader is checked just before the signal. The number could only be
// taken by another group if, between that check and the signal, the leader
// were reaped, the group emptied, and a new process both took the pid and
// made itself a group leader.
func (h *Handle) SignalGroup(sig syscall.Signal) error {
	pgid, err := syscall.Getpgid(h.pid)
	if errors.Is(err, syscall.ESRCH) || h.Exited() {
		return ErrGone
	}
	if err != nil {
		return err
	}
	if pgid != h.pid {
		return h.Signal(sig)
	}
	if err := syscall.Kill(-h.pid, sig); errors.Is(err, syscall.ESRCH) {
		return ErrGone
	} else {
		return err
	}
}
