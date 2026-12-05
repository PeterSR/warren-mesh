//go:build !linux && !darwin

package warrentest

// Windows and the rest have no process limit to set: the loop guard only.
func limitProcesses(bool) {}

func recordTasks() {}
