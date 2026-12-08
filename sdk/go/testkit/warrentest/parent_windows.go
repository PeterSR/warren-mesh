package warrentest

import (
	"os"

	"golang.org/x/sys/windows"
)

// parentRunsExe reports whether the parent process runs the executable self.
// The parent's image path is compared by file, as on the other systems. The
// parent must also have been created before this process: a pid that was
// reused since the real parent exited names some younger process, which is
// not it.
func parentRunsExe(self string) bool {
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(os.Getppid()))
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h)
	var parentStart, mine, ignored windows.Filetime
	if err := windows.GetProcessTimes(h, &parentStart, &ignored, &ignored, &ignored); err != nil {
		return false
	}
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &mine, &ignored, &ignored, &ignored); err != nil {
		return false
	}
	if parentStart.Nanoseconds() >= mine.Nanoseconds() {
		return false
	}
	buf := make([]uint16, windows.MAX_LONG_PATH)
	n := uint32(len(buf))
	if err := windows.QueryFullProcessImageName(h, 0, &buf[0], &n); err != nil {
		return false
	}
	return sameExe(windows.UTF16ToString(buf[:n]), self)
}
