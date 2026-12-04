//go:build !linux && !darwin && !freebsd && !windows

package fsutil

import "errors"

// ErrFreeUnknown: free space cannot be read on this platform.
var ErrFreeUnknown = errors.New("fsutil: free space is unknown on this platform")

// FreeBytes cannot tell here; callers treat the error as "no limit known".
func FreeBytes(dir string) (uint64, error) { return 0, ErrFreeUnknown }
