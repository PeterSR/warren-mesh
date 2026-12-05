//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !windows

package warrentest

// lockExe is not available here; the other guards still stand.
func lockExe(string) (busy bool) { return false }
