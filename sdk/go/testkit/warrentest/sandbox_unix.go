//go:build linux || darwin

package warrentest

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
)

// nprocHeadroom is how many threads (Linux) or processes (macOS) a helper
// may add to what the user already runs. The count is measured once, by the
// root, so the headroom also has to cover the user's other work starting
// threads during a long run, which is why it is 1024 and not 256.
const nprocHeadroom = 1024

// limitProcesses is the fallback when there is no scope: RLIMIT_NPROC of the
// user's current count plus a headroom, clamped to the hard limit. It counts
// across everything the user runs, so it is set in helper children only, and
// the root is left alone. No memory cap: RLIMIT_AS breaks Go and the race
// detector, which reserve large address ranges.
func limitProcesses(measure bool) {
	var cur syscall.Rlimit
	if err := syscall.Getrlimit(rlimitNproc, &cur); err != nil { // fsutil:ok the harness imports the standard library only
		return
	}
	count, err := strconv.Atoi(os.Getenv(envTasks))
	if err != nil || count < 0 {
		if !measure {
			return
		}
		count = userTasks()
	}
	want := nprocLimit(uint64(count), cur.Max)
	if want == cur.Cur {
		return
	}
	_ = syscall.Setrlimit(rlimitNproc, &syscall.Rlimit{Cur: want, Max: cur.Max}) // fsutil:ok the harness imports the standard library only
}

// recordTasks measures the user's task count once, in the root, for the
// helpers (unless an earlier root did).
func recordTasks() {
	if os.Getenv(envTasks) == "" {
		_ = os.Setenv(envTasks, strconv.Itoa(userTasks()))
	}
}

// nprocLimit is count plus the headroom, at most the hard limit.
func nprocLimit(count, hard uint64) uint64 {
	return min(count+nprocHeadroom, hard)
}

// userTasks is how many threads (Linux) or processes (macOS) the user runs.
func userTasks() int {
	uid := strconv.Itoa(os.Getuid())
	if ents, err := os.ReadDir("/proc"); err == nil {
		n := 0
		for _, e := range ents {
			b, err := os.ReadFile("/proc/" + e.Name() + "/status")
			if err != nil || !e.IsDir() {
				continue
			}
			var mine bool
			threads := 0
			for _, line := range strings.Split(string(b), "\n") {
				if v, ok := strings.CutPrefix(line, "Uid:"); ok {
					f := strings.Fields(v)
					mine = len(f) > 0 && f[0] == uid
				} else if v, ok := strings.CutPrefix(line, "Threads:"); ok {
					threads, _ = strconv.Atoi(strings.TrimSpace(v))
				}
			}
			if mine {
				n += threads
			}
		}
		return n
	}
	out, err := exec.Command("ps", "-U", uid, "-o", "pid=").Output()
	if err != nil {
		return 0
	}
	return len(strings.Fields(string(out)))
}
