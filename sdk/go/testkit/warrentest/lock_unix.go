//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package warrentest

import (
	"errors"
	"os"
	"syscall"
)

// lockFiles is the root's open executable, kept open (and so locked) for the
// life of the process.
var lockFiles []*os.File

// lockExe takes a non-blocking exclusive lock on the file at path and keeps
// it. It reports busy when another process holds it. Any other failure is
// not busy: the guard fails open, the others still stand.
func lockExe(path string) (busy bool) {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil { // fsutil:ok the harness imports the standard library only
		f.Close()
		return errors.Is(err, syscall.EWOULDBLOCK)
	}
	lockFiles = append(lockFiles, f)
	return false
}
