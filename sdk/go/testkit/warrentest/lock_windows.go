package warrentest

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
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
	// The locked byte lies far past the end of the file. Windows enforces
	// byte-range locks on every handle, this process's own included, so a
	// lock on the file's bytes would make reading or hashing the test binary
	// fail; a range past EOF is legal and locks nothing anyone reads.
	ol := windows.Overlapped{OffsetHigh: 0x7fffffff}
	err = windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &ol) // fsutil:ok the harness imports the standard library only
	if err != nil {
		f.Close()
		return errors.Is(err, windows.ERROR_LOCK_VIOLATION)
	}
	lockFiles = append(lockFiles, f)
	return false
}
