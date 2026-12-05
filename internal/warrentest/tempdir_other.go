//go:build !linux

package warrentest

// onDisk is true: only Linux scopes charge memory-backed files to a cap.
func onDisk(string) bool { return true }
