package testproc

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

func attach(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Pdeathsig = syscall.SIGKILL
}

// identity is a pid and its start time, so a reused pid does not count as
// the owner.
func identity(pid int) string {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ""
	}
	// The command name may hold spaces; fields count from after its ")".
	s := string(raw)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return ""
	}
	f := strings.Fields(s[i+1:])
	if len(f) < 20 {
		return ""
	}
	return strconv.Itoa(pid) + " " + f[19]
}

func selfIdentity() string { return identity(os.Getpid()) }

// watchdog waits for the test binary ($1) to end, then kills every process
// that runs from a path under $2 or has one in its environment. It runs in
// its own process group, so a ^C to the test does not reach it. The scan is
// two commands over /proc, not a few per process: with a few hundred
// processes on the machine the per process version took longer than the test
// that waits for it.
const watchdog = `
while kill -0 "$1" 2>/dev/null; do sleep 1; done
esc=$(printf %s "$2" | sed 's/[].[*^$+?(){}|\\]/\\&/g')
for f in $(grep -l -a -z -E -e "$esc/" -e "=$esc\$" /proc/[0-9]*/environ 2>/dev/null; find /proc -maxdepth 2 -name exe -lname "$2/*" 2>/dev/null); do
  pid=${f#/proc/}
  pid=${pid%%/*}
  [ "$pid" = "$$" ] || kill -9 "$pid" 2>/dev/null
done
rm -rf "$2"
`

func watch(dir string) func() {
	cmd := exec.Command("/bin/sh", "-c", watchdog, "testproc-watchdog", strconv.Itoa(os.Getpid()), dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if cmd.Start() != nil {
		return func() {}
	}
	return func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
}

func alive(owner string) bool {
	pid, start, ok := strings.Cut(owner, " ")
	n, err := strconv.Atoi(pid)
	if !ok || err != nil || n <= 0 || start == "" || strings.ContainsAny(start, " \n") {
		// Not "pid starttime": half written or unknown, never proof of a
		// dead owner.
		return true
	}
	return identity(n) == owner
}

// KillUnder kills every process, other than this one, that runs from a path
// under dir or has such a path in its environment, then waits briefly for
// them to go.
func KillUnder(dir string) {
	paths := []string{dir}
	if real, err := filepath.EvalSymlinks(dir); err == nil && real != dir {
		paths = append(paths, real)
	}
	var killed []int
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == os.Getpid() {
			continue
		}
		if under(pid, paths) && syscall.Kill(pid, syscall.SIGKILL) == nil {
			killed = append(killed, pid)
		}
	}
	for _, pid := range killed {
		for range 100 {
			if raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)); err != nil || strings.Contains(string(raw), ") Z ") {
				break
			}
			_ = syscall.Nanosleep(&syscall.Timespec{Nsec: 10_000_000}, nil)
		}
	}
}

func under(pid int, paths []string) bool {
	exe, _ := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
	env, _ := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	for _, p := range paths {
		if strings.HasPrefix(exe, p+"/") {
			return true
		}
		for _, kv := range strings.Split(string(env), "\x00") {
			if _, v, ok := strings.Cut(kv, "="); ok && (v == p || strings.Contains(v, p+"/")) {
				return true
			}
		}
	}
	return false
}
