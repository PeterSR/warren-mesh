package warrentest

import "syscall"

// onDisk reports whether dir is on a filesystem that is not tmpfs or ramfs.
func onDisk(dir string) bool {
	var st syscall.Statfs_t
	if syscall.Statfs(dir, &st) != nil {
		return false
	}
	return st.Type != 0x01021994 && st.Type != 0x858458f6 // tmpfs, ramfs
}
