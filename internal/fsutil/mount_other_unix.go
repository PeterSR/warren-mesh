//go:build unix && !linux

package fsutil

import "golang.org/x/sys/unix"

// mountKey identifies the filesystem a directory sits on. Without mount ids
// here, st_dev is all there is: a bind mount of the same filesystem is not
// told apart.
type mountKey struct{ dev, mnt uint64 }

func mountOf(fd int) (mountKey, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return mountKey{}, err
	}
	return mountKey{dev: uint64(st.Dev)}, nil
}
