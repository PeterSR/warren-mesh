package fsutil

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// ErrLocked says another open file description holds the lock.
var ErrLocked = errors.New("locked by another holder")

// The wait of LockFile: it tries at once, then again after lockPollMin,
// doubling the pause up to lockPollMax. A lock freed after a short hold is
// taken within a few milliseconds; one held for long costs at most ten tries
// a second.
const (
	lockPollMin = 5 * time.Millisecond
	lockPollMax = 100 * time.Millisecond
)

// openLockFile opens (creating, mode 0600) the lock file at path. The path
// must be a regular file this process can open: a symlink, a directory or a
// device there is refused, also one put there between the check and the open.
func openLockFile(path string) (*os.File, error) {
	if fi, err := os.Lstat(path); err == nil && !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: %w", path, ErrNotRegular)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|openNoFollow, 0o600)
	if err != nil {
		if isSymlinkRefusal(err) {
			return nil, fmt.Errorf("%s: %w", path, ErrNotRegular)
		}
		return nil, err
	}
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		f.Close()
		if err == nil {
			err = fmt.Errorf("%s: %w", path, ErrNotRegular)
		}
		return nil, err
	}
	return f, nil
}

// stillNamed reports whether path names the file f holds. A holder may
// unlink its lock file while it holds the lock: a waiter that opened the old
// file wins its lock after that, and a lock on a file nobody can open by
// name excludes no one.
func stillNamed(f *os.File, path string) bool {
	held, err := f.Stat()
	if err != nil {
		return false
	}
	named, err := os.Stat(path)
	return err == nil && os.SameFile(held, named)
}

// TryLockFile opens (creating) the lock file at path and takes an exclusive
// lock on it without waiting. It returns ErrLocked when another holder has
// it. The lock is held until the returned file is closed; take it once per
// file in a process, never through a second descriptor of the same file.
// After the lock is taken the path is checked to still name the locked file;
// if the holder before us unlinked or replaced it, the lock is dropped and
// taken again on the file the path now names.
func TryLockFile(path string) (*os.File, error) {
	for {
		f, err := openLockFile(path)
		if err != nil {
			return nil, err
		}
		if err := TryLock(f); err != nil {
			f.Close()
			return nil, err
		}
		if stillNamed(f, path) {
			return f, nil
		}
		f.Close()
	}
}

// LockFile is TryLockFile that waits for another holder: it keeps trying
// (see lockPollMin and lockPollMax) until the lock is taken or ctx ends. This
// is the one wait policy for lock files; a caller that wants a bound passes a
// context with a deadline. When ctx ends first, the error wraps both
// ErrLocked and ctx.Err(), so a caller can match either: errors.Is(err,
// ErrLocked) says the lock was not taken, errors.Is(err,
// context.DeadlineExceeded) or context.Canceled says why it stopped waiting.
// Any other error (the file cannot be opened, the system refuses the lock)
// ends the wait at once. A lock won on a file whose name was unlinked or
// replaced meanwhile is dropped and taken again on the file now named.
func LockFile(ctx context.Context, path string) (*os.File, error) {
	f, err := openLockFile(path)
	if err != nil {
		return nil, err
	}
	pause := lockPollMin
	for {
		err := TryLock(f)
		if err == nil {
			if stillNamed(f, path) {
				return f, nil
			}
			f.Close()
			if f, err = openLockFile(path); err != nil {
				return nil, err
			}
			continue
		}
		if !errors.Is(err, ErrLocked) {
			f.Close()
			return nil, err
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			timer.Stop()
			f.Close()
			return nil, fmt.Errorf("%s: %w: %w", path, ErrLocked, ctx.Err())
		case <-timer.C:
		}
		pause = min(pause*2, lockPollMax)
	}
}

// Lock is LockFile for a caller that only needs to hold the lock: it returns
// the function that releases it, which is safe to call more than once.
func Lock(ctx context.Context, path string) (unlock func(), err error) {
	f, err := LockFile(ctx, path)
	if err != nil {
		return nil, err
	}
	return releaser(f), nil
}

// TryLockPath is TryLockFile for a caller that only needs to hold the lock.
func TryLockPath(path string) (unlock func(), err error) {
	f, err := TryLockFile(path)
	if err != nil {
		return nil, err
	}
	return releaser(f), nil
}

func releaser(f *os.File) func() {
	var once sync.Once
	return func() { once.Do(func() { _ = f.Close() }) }
}
