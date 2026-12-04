//go:build windows

package fsutil

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// OwnerUID has no meaning on Windows (ownership is an ACL); it always reports
// that the system does not say, and callers skip their owner check.
func OwnerUID(fi os.FileInfo) (uid int, ok bool) { return 0, false }

// TryLock takes an exclusive LockFileEx lock on the whole of f without
// waiting. It returns ErrLocked when another holder has it. The lock is held
// until f is closed.
func TryLock(f *os.File) error {
	ol := new(windows.Overlapped)
	err := windows.LockFileEx(windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, ol)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return ErrLocked
	}
	return err
}
