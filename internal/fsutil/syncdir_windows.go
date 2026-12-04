//go:build windows

package fsutil

import "os"

// SyncDir checks that dir exists and does nothing else. On Windows a
// directory cannot be flushed by handle (FlushFileBuffers on a read-only
// directory handle fails with access denied), and NTFS journals its own
// metadata, so a completed rename survives a crash without it.
func SyncDir(dir string) error {
	_, err := os.Stat(dir)
	return err
}
