//go:build unix

package fsutil

import (
	"errors"
	"syscall"
)

// openNoFollow makes open refuse a symlink at the last element and return at
// once for a pipe, so the fstat that follows can refuse it.
const (
	openNoFollow = syscall.O_NOFOLLOW | syscall.O_NONBLOCK
	openNonBlock = syscall.O_NONBLOCK
)

func isSymlinkRefusal(err error) bool {
	// Linux says ELOOP; the BSDs and macOS say EMLINK for O_NOFOLLOW.
	return errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.EMLINK)
}
