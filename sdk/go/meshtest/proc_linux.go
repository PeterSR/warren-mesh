package meshtest

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// supervisorAttr puts a supervisor in a process group of its own, so the
// group can be killed, and has the kernel kill it if the test binary dies.
func supervisorAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}

func terminate(p *os.Process) { _ = p.Signal(syscall.SIGTERM) }

// killGroup kills the process and the rest of its group.
func killGroup(p *os.Process) {
	_ = syscall.Kill(-p.Pid, syscall.SIGKILL)
	_ = p.Kill()
}

// ownedByUs reports whether dir is a directory of this user's, not a
// symbolic link and not writable by others, so that a directory another user
// made under a shared temporary directory is not trusted.
func ownedByUs(dir string) bool {
	fi, err := os.Lstat(dir)
	if err != nil || !fi.IsDir() {
		return false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Getuid() && fi.Mode().Perm()&0o022 == 0
}

// startTime is the start time of a process in clock ticks since boot, field 22
// of /proc/<pid>/stat, which with the process id names one process for good.
func startTime(pid int) (string, bool) {
	raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return "", false
	}
	// The command name, in parentheses, may hold spaces: split after the last ")".
	s := string(raw)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return "", false
	}
	f := strings.Fields(s[i+1:])
	// f[0] is field 3 (state); field 22 is f[19].
	if len(f) < 20 {
		return "", false
	}
	return f[19], true
}

// pidNamespace names the PID namespace of this process, "pid:[4026531836]".
func pidNamespace() string {
	ns, _ := os.Readlink("/proc/self/ns/pid")
	return ns
}

// bootID is the kernel's id of this boot.
func bootID() string {
	raw, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(raw))
}

// rootEnv are the variables of a node's environment that name a directory
// under its scratch root. A Program that is a script runs from /usr/bin/sh and
// is found by these, since they are inherited all the way down.
var rootEnv = []string{"HOME", "WARREN_STATE_DIR", "WARREN_RUNTIME_DIR", "WARREN_LIB_DIR", "TMPDIR"}

// runsFrom reports whether the process runs a program from under one of the
// prefixes (each ends in a separator), or has been given one of the node's
// directories under one of them in its environment.
func runsFrom(pid int, prefixes []string) bool {
	p := strconv.Itoa(pid)
	if exe, err := os.Readlink(filepath.Join("/proc", p, "exe")); err == nil {
		for _, pre := range prefixes {
			if strings.HasPrefix(exe, pre) {
				return true
			}
		}
	}
	raw, err := os.ReadFile(filepath.Join("/proc", p, "environ"))
	if err != nil {
		return false
	}
	for _, kv := range strings.Split(string(raw), "\x00") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || !slices.Contains(rootEnv, k) {
			continue
		}
		for _, pre := range prefixes {
			if strings.HasPrefix(v, pre) {
				return true
			}
		}
	}
	return false
}

// killUnder kills every process that runs from under dir (symbolic links
// resolved), by its executable or by the node directories in its environment,
// and returns how many it killed. The exec supervisor leaves its programs
// running when it stops, by design, and they are in groups of their own. A
// process is signalled through a pidfd opened before it is looked at again, so
// a process id that is reused in between is not hit.
func killUnder(dir string) int {
	prefixes := []string{dir + string(filepath.Separator)}
	if r, err := filepath.EvalSymlinks(dir); err == nil && r != dir {
		prefixes = append(prefixes, r+string(filepath.Separator))
	}
	entries, _ := os.ReadDir("/proc")
	n := 0
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == os.Getpid() || !runsFrom(pid, prefixes) {
			continue
		}
		fd, err := unix.PidfdOpen(pid, 0)
		if err != nil {
			continue
		}
		if runsFrom(pid, prefixes) && unix.PidfdSendSignal(fd, unix.SIGKILL, nil, 0) == nil {
			n++
		}
		unix.Close(fd)
	}
	return n
}
