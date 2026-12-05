package warrentest

import (
	"fmt"
	"os"
	"path/filepath"
)

// DiskTempDir is a directory for temporary files that is backed by a disk.
// tmpfs and ramfs pages are charged to the cgroup that wrote them as shared
// memory and cannot be reclaimed with swap off, so a capped test process that
// writes temp files to a tmpfs TMPDIR (Fedora's /tmp) eats its own cap. It is
// os.TempDir() when that is on a disk, else the first disk-backed directory
// of /var/tmp, the user cache directory and the working directory that can be
// written. ok is false when there is none; the directory is then os.TempDir().
func DiskTempDir() (dir string, ok bool) {
	if d := os.TempDir(); onDisk(d) {
		return d, true
	}
	cands := []string{"/var/tmp"}
	if d, err := os.UserCacheDir(); err == nil {
		cands = append(cands, d)
	}
	if d, err := os.Getwd(); err == nil {
		cands = append(cands, d)
	}
	for _, d := range cands {
		if !onDisk(d) {
			continue
		}
		probe, err := os.MkdirTemp(d, "warrentest-probe-")
		if err != nil {
			continue
		}
		_ = os.Remove(probe)
		return d, true
	}
	return os.TempDir(), false
}

// exportDiskTemp points TMPDIR at a fresh directory on a disk when the
// temporary directory is memory backed, so the root and every helper it
// starts write there. It says so once on stderr. The returned func removes
// the directory.
func exportDiskTemp() func() {
	if onDisk(os.TempDir()) {
		return func() {}
	}
	base, ok := DiskTempDir()
	if !ok {
		fmt.Fprintf(os.Stderr, "warrentest: %s is memory backed and no disk directory is writable; temp files count against the memory cap\n", os.TempDir())
		return func() {}
	}
	dir, err := os.MkdirTemp(base, "warrentest-tmp-")
	if err != nil {
		return func() {}
	}
	from := os.TempDir()
	if err := os.Setenv("TMPDIR", dir); err != nil {
		_ = os.Remove(dir)
		return func() {}
	}
	fmt.Fprintf(os.Stderr, "warrentest: %s is memory backed, TMPDIR is %s for this run\n", from, filepath.Clean(dir))
	return func() { _ = os.RemoveAll(dir) }
}
