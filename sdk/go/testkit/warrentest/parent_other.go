//go:build !linux && !darwin && !windows

package warrentest

// parentRunsExe reports whether the parent process runs the executable self.
// Here there is no way to ask; the inherited root still guards.
func parentRunsExe(string) bool { return false }
