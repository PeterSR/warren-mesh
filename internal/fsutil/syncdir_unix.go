//go:build !windows

package fsutil

import "os"

// SyncDir fsyncs a directory, so a rename or a link made in it survives a
// crash.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
