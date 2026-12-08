package fsutil

import "errors"

var (
	// ErrNotRegular says a path named something other than a regular file
	// (a directory, a symlink, a device, a socket).
	ErrNotRegular = errors.New("not a regular file")
	// ErrTooLarge says a file is bigger than the limit the caller gave.
	ErrTooLarge = errors.New("file is too large")
)
