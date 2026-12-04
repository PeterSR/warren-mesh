//go:build unix

package testfd

import "syscall"

const canIdentify = true

// identify is what fd refers to, by fstat.
func identify(fd int) (ID, error) {
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return ID{}, err
	}
	return ID{Dev: uint64(st.Dev), Ino: uint64(st.Ino)}, nil //nolint:unconvert // the types differ by platform
}
