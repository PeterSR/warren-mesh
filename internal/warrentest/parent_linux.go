package warrentest

import (
	"os"
	"strconv"
)

// parentRunsExe reports whether the parent process runs the executable self.
// The two are compared by file, through /proc, not by path: a binary that was
// replaced since it started reads as "<path> (deleted)".
func parentRunsExe(self string) bool {
	parent, err := os.Stat("/proc/" + strconv.Itoa(os.Getppid()) + "/exe")
	if err != nil {
		return false
	}
	mine, err := os.Stat("/proc/self/exe")
	if err != nil {
		mine, err = os.Stat(self)
	}
	return err == nil && os.SameFile(parent, mine)
}
