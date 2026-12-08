//go:build !windows

package fsutil

// HasDriveVolumes reports whether paths use drive and UNC volume rules.
const HasDriveVolumes = false
