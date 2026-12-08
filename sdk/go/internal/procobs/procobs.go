// Package procobs observes an operating system process that a launcher
// recorded, and answers one question with one rule: is that process
// launching, running the expected image, or exited.
//
// A process is looked at through many separate reads (its stat, its
// environment, its executable), and each read can straddle a transition:
// an exec (from a thread other than the main one, the main thread is a
// zombie until the kernel moves the exec'ing thread into its place), an exit
// (the address space goes before the zombie state shows), or a reap (the pid
// is gone, and may be taken by another process). Answering from the reads
// alone turns each such straddle into a wrong verdict. Observe instead
// decides from three facts with defined semantics:
//
//  1. Launching comes from the launch lock. A launcher holds a lock file,
//     opened close-on-exec, from before it records itself until its exec;
//     the kernel closes it only once the new image is in place. While the
//     lock is held and the process lives, it is Launching.
//  2. Exited comes from a handle opened before any read: a pidfd on Linux
//     (bound to the recorded start time, so pid reuse cannot confuse it),
//     whose readiness says the whole thread group has exited. Where there is
//     no pidfd (old kernels, a seccomp filter, Darwin) the handle checks the
//     start time and the state of every thread, which has the same meaning:
//     a process with any live thread has not exited.
//  3. Every other read only counts if the handle confirms the process alive
//     after it. A read that failed, came back short or looked wrong while
//     the process ended is not an error and not a mismatch: the answer is
//     Exited. A read that failed while the process is proven alive is
//     retried for a short settle window (an exec in progress), and only then
//     reported: as Unverifiable when access was denied, as an error otherwise.
//     A live process whose environment lacks the Spec's entries is retried
//     only while there is evidence of an exec in flight (its image changed
//     between two reads); with the image unchanged it is foreign at once, so
//     a program that rewrites its environment memory (setproctitle) costs
//     one extra read, not the settle window.
//
// Identity is the recorded pid, start time and boot id. The environment is a
// further check a caller may ask for (Spec.Env), for a launcher that has no
// other proof the pid is its own: a launcher whose service manager names the
// pid (systemd's main pid) leaves Env unset, since a program may rewrite its
// environment memory and a read of it then says nothing about the process.
//
// An Exited verdict carries no status of its own: the status belongs to
// whoever reaps the process (the parent's wait, a service manager), and
// Observe asks the Spec's Exit function for it, so a caller can wait for its
// reaper to record the status rather than report an exit without one.
//
// The package names no product concepts: a launcher, a record, a lock and an
// environment are all the caller's.
package procobs

import (
	"context"
	"errors"
	"time"
)

// State is the verdict of an observation.
type State int

const (
	// Exited: the thread group has exited, been reaped, or its pid now holds
	// another process, or the record is from an earlier boot.
	Exited State = iota + 1
	// Launching: the launcher holds the launch lock: before or inside its
	// exec of the program.
	Launching
	// Running: alive, past its exec, and its image is one the Spec accepts.
	Running
	// Mismatch: alive and the recorded process, but its image is not one the
	// Spec accepts.
	Mismatch
	// Unverifiable: alive and the recorded process, but its image or
	// environment cannot be read (access denied: it is not dumpable).
	Unverifiable
)

func (s State) String() string {
	switch s {
	case Exited:
		return "exited"
	case Launching:
		return "launching"
	case Running:
		return "running"
	case Mismatch:
		return "mismatch"
	case Unverifiable:
		return "unverifiable"
	}
	return "unknown"
}

// Exit is how an exited process ended, as its reaper recorded it: a code or
// a signal name, and when.
type Exit struct {
	Code   *int
	Signal string
	At     time.Time
}

// Observation is what Observe found.
type Observation struct {
	State State
	// PID is the process's pid for every state but Exited.
	PID int
	// Exit is the status of an Exited process, when its reaper recorded one.
	// Nil means the status is unknown (nobody that reaped it recorded it).
	Exit *Exit
	// Err says what was found for Mismatch and Unverifiable.
	Err error
}

// Spec is the process to observe and what it must be.
type Spec struct {
	// PID is the process.
	PID int
	// Start is the process's start identity as Identity returned it when it
	// was recorded. Empty takes whichever process holds PID when Observe
	// opens it (for a pid a service manager reports as current).
	Start string
	// Boot is BootID as of the record. When set and the machine has booted
	// since, the recorded process cannot exist: it is Exited.
	Boot string
	// LaunchLock is a lock file the launcher holds, close-on-exec, until it
	// execs the program. Empty when there is none.
	LaunchLock string
	// Env lists NAME=value entries the process environment must hold. Nil
	// skips the environment.
	Env []string
	// Image reports whether a sha256 (hex) of the process's executable is
	// acceptable. Nil accepts any image.
	Image func(sum string) bool
	// Exit gives the status of the process once it has exited, from its
	// reaper; it may wait for the reaper to record it. Nil: unknown.
	Exit func(context.Context) (*Exit, error)
}

var (
	// ErrGone says the process does not exist or has exited.
	ErrGone = errors.New("process has exited")
	// ErrForeign says a live process's environment lacks the Spec's entries
	// after the settle window: it is not the recorded process.
	ErrForeign = errors.New("process environment does not hold the expected entries")
	// ErrUnsettled says a live process stayed unreadable (no executable or
	// environment, as in an exec) for the whole settle window. The caller
	// asks again later.
	ErrUnsettled = errors.New("process state unreadable")
	// ErrUnsupported says the platform has no process observation.
	ErrUnsupported = errors.New("process observation is not supported on this platform")
)

// settle bounds how long Observe retries reads of a live process that failed
// or disagree, as they do inside an exec. A variable for tests.
var settle = 2 * time.Second
