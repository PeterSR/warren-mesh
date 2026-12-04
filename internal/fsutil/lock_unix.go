//go:build unix

package fsutil

import (
	"errors"
	"os"
	"syscall"
)

// OwnerUID is the uid that owns the file fi describes, where the system says.
func OwnerUID(fi os.FileInfo) (uid int, ok bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return int(st.Uid), true
}

// TryLock takes an exclusive flock on f without waiting. It returns ErrLocked
// when another holder has it. The lock is held until f is closed; take it once
// per file, never through a second descriptor of the same process.
func TryLock(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return ErrLocked
	}
	return err
}
