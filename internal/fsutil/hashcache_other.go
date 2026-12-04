//go:build !linux && !darwin

package fsutil

import "os"

func statKey(os.FileInfo) (fileKey, bool) { return fileKey{}, false }
