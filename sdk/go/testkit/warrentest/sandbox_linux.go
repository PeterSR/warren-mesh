package warrentest

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// sliceName is the slice every scope is placed in. Its cap is the sum of the
// scopes, so several package binaries run by one go test cannot together take
// the machine.
const sliceName = "warrentest.slice"

// sliceTasks caps the threads of all scopes together, so a test binary that
// starts copies of itself (each in a scope of its own) is bounded too.
const sliceTasks = 16384

// enterScope re-execs this process inside a systemd user scope under the
// slice. It returns only an error: on success the process is replaced.
func enterScope(lim Limits) error {
	if os.Getenv(envProbe) == "no" {
		return errors.New("no user systemd (probed earlier)")
	}
	sum, err := sliceCap()
	if err != nil {
		return err
	}
	if err := probeScope(sum); err != nil {
		_ = os.Setenv(envProbe, "no")
		return err
	}
	_ = os.Setenv(envProbe, "ok")
	mem := min(lim.Memory, sum)
	run, err := exec.LookPath("systemd-run")
	if err != nil {
		return err
	}
	self := selfPath()
	argv := []string{
		"systemd-run", "--user", "--scope", "--quiet", "--slice=" + sliceName,
		// systemd-run names a scope after its pid, which this re-exec shares
		// with the scope that started it, so the name is given.
		"--unit=" + unitName(),
		"-p", "MemoryMax=" + strconv.FormatInt(mem, 10),
		"-p", "MemorySwapMax=0",
		"-p", "TasksMax=" + strconv.Itoa(lim.Tasks),
		"-p", "OOMPolicy=continue",
		"-p", "ManagedOOMPreference=omit",
		// A scope that systemd ends at RuntimeMaxSec is a failed unit; this
		// lets it be collected instead of piling up.
		"-p", "CollectMode=inactive-or-failed",
		"--", self,
	}
	if d := scopeRuntime(); d > 0 {
		argv = append(argv[:len(argv)-2], "-p", "RuntimeMaxSec="+strconv.Itoa(int((d+time.Second-1)/time.Second)), "--", self)
	}
	argv = append(argv, os.Args[1:]...)
	env := append(os.Environ(), envScopeOwner+"="+strconv.Itoa(os.Getpid()))
	err = syscall.Exec(run, argv, env) // fsutil:ok the harness imports the standard library only
	return fmt.Errorf("exec systemd-run: %w", err)
}

// unitName is a scope name no other run can have.
func unitName() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("warrentest-%d-%x", os.Getpid(), b)
}

// sliceCap is half the machine's memory.
func sliceCap() (int64, error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if rest, ok := strings.CutPrefix(sc.Text(), "MemTotal:"); ok {
			fields := strings.Fields(rest)
			if len(fields) >= 1 {
				kb, err := strconv.ParseInt(fields[0], 10, 64)
				if err == nil && kb > 0 {
					return kb * 1024 / 2, nil
				}
			}
		}
	}
	return 0, errors.New("no MemTotal in /proc/meminfo")
}

// probeScope checks a user scope can be started, which also makes the slice
// exist, then sets the slice's properties. It does so every time: --runtime
// is lost at a reboot, and a machine that never had them (agent, CI) gets
// them on the first run.
func probeScope(sum int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "systemd-run", "--user", "--scope", "--quiet", "--slice="+sliceName, "--", "true").CombinedOutput()
	if err != nil {
		return fmt.Errorf("systemd-run --user: %v: %s", err, strings.TrimSpace(string(out)))
	}
	out, err = exec.CommandContext(ctx, "systemctl", "--user", "set-property", "--runtime", sliceName,
		"MemoryMax="+strconv.FormatInt(sum, 10), "MemorySwapMax=0", "ManagedOOMMemoryPressure=auto",
		"TasksMax="+strconv.Itoa(sliceTasks)).CombinedOutput()
	if err != nil {
		return fmt.Errorf("systemctl --user set-property: %v: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// setOOMScoreAdj makes the kernel pick this process before others when a
// cgroup runs out of memory. Raising the value needs no privilege.
func setOOMScoreAdj(v int) {
	_ = os.WriteFile("/proc/self/oom_score_adj", []byte(strconv.Itoa(v)), 0)
}

// finishScope runs after the tests, in every process; only the scope's owner
// does anything. It reports an oom_kill by name, which fails an otherwise
// green run, and then kills every other process left in the scope: a double
// forked orphan that no directory marker found. A root that is itself killed
// by the memory limit reports nothing: its parent sees only "signal: killed",
// and the scope's memory.events is what names the cause. The same goes for a
// root that hits pids.max itself: Go's thread creation failing is a fatal
// error, so it can die before it reports anything.
func finishScope(code int) int {
	if os.Getenv(envScopeOwner) != strconv.Itoa(os.Getpid()) {
		return code
	}
	dir := ownCgroupDir()
	if dir == "" {
		return code
	}
	if n := readEvent(dir+"/memory.events", "oom_kill"); n > 0 {
		limit := "unknown"
		if b, err := os.ReadFile(dir + "/memory.max"); err == nil {
			if v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64); err == nil {
				limit = formatSize(v)
			}
		}
		fmt.Fprintf(os.Stderr, "warrentest: the sandbox's memory limit killed a process of this test binary (oom_kill %d, memory.max %s)\n", n, limit)
		if code == 0 {
			code = 1
		}
	}
	if n := readEvent(dir+"/pids.events", "max"); n > 0 {
		fmt.Fprintf(os.Stderr, "warrentest: the sandbox's task limit stopped a fork or thread of this test binary %d times (pids.max %s)\n",
			n, strings.TrimSpace(readFile(dir+"/pids.max")))
		if code == 0 {
			code = 1
		}
	}
	// A few passes, bounded: a process that was starting another can leave a
	// late one.
	me := os.Getpid()
	for range 5 {
		killed := false
		for _, pid := range cgroupPids(dir + "/cgroup.procs") {
			if pid != me {
				_ = syscall.Kill(pid, syscall.SIGKILL)
				killed = true
			}
		}
		if !killed {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	return code
}

// ownCgroupDir is this process's cgroup directory (cgroup v2), or "".
func ownCgroupDir() string {
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(b), "\n") {
		if p, ok := strings.CutPrefix(line, "0::"); ok && p != "/" {
			return "/sys/fs/cgroup" + p
		}
	}
	return ""
}

func readEvent(path, key string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, key+" "); ok {
			n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			return n
		}
	}
	return 0
}

func readFile(p string) string {
	b, _ := os.ReadFile(p)
	return string(b)
}

func cgroupPids(path string) []int {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var pids []int
	for _, f := range strings.Fields(string(b)) {
		if n, err := strconv.Atoi(f); err == nil {
			pids = append(pids, n)
		}
	}
	return pids
}

// rlimitNproc is RLIMIT_NPROC, which the syscall package lacks.
const rlimitNproc = 6
