package warrentest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// The nested roots get 128 MiB: a -race root needs more than 64 MiB itself.
// Every process these tests start is bounded: a helper allocates a fixed
// amount inside a capped nested root, and the sleepers end by themselves.

const envNested = "WARREN_TEST_NESTED"

const (
	hogBytes    = 256 << 20 // far past a 64M cap, in one go
	leakTarget  = 70        // percent of the cap a slow leak climbs to
	leakTime    = 30 * time.Second
	rampTime    = 5 * time.Second
	churnBlocks = 256       // MiB of file churned through the page cache
	leakCeil    = 512 << 20 // no leak ever allocates more than this
)

func init() {
	// The hog allocates past the cap. The root holds more than the hog does
	// when the cap is reached (see TestNestedOOM), so the kernel picks the hog
	// only because of its oom_score_adj of 1000.
	RegisterHelper("hog", func() int {
		// A fixed amount, touched page by page, held until killed or until
		// the sleep ends.
		var keep [][]byte
		for i := 0; i < hogBytes>>20; i++ {
			keep = append(keep, touched(1<<20))
		}
		time.Sleep(5 * time.Second) // testwait:ok a helper holds what it allocated
		fmt.Println("hog survived", len(keep))
		return 0
	})
	RegisterHelper("leak", leak)
	RegisterHelper("nproc", func() int {
		var r syscall.Rlimit
		if err := syscall.Getrlimit(rlimitNproc, &r); err != nil {
			return 1
		}
		fmt.Printf("nproc %d %d\n", r.Cur, r.Max)
		return 0
	})
	RegisterHelper("orphan-maker", func() int {
		path, env := Self("sleeper")
		cmd := exec.Command(path)
		cmd.Env = Env("sleeper", os.Environ())
		_ = env
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if err := cmd.Start(); err != nil {
			return 1
		}
		fmt.Printf("orphan=%d\n", cmd.Process.Pid)
		fmt.Printf("cgroup=%s\n", ownCgroupDir())
		return 0 // the sleeper is not waited for: it is an orphan now
	})
	RegisterHelper("sleeper", func() int {
		time.Sleep(10 * time.Minute) // testwait:ok the test kills it in Cleanup; the sweep must do so first
		return 0
	})
}

// churnFile makes the file the churn reads (already unlinked, so a kill leaves
// nothing behind), says how many MiB it may hold and which mode it is in. The
// file must not live on tmpfs or ramfs: those pages are charged to the cgroup
// as shared memory and cannot be reclaimed with swap off, so a file bigger
// than what the cap has left is an OOM, not pressure. The sandbox root
// exports a disk TMPDIR, so DiskTempDir finds one; with none, the file is
// limited to a third of what the cap has left, so it can never be fatal, and
// with an unreadable memory.current there is no churn (blocks 0).
func churnFile(cgroupDir string, capBytes int64) (f *os.File, blocks int, mode string, err error) {
	dir, ok := DiskTempDir()
	mode = "disk"
	blocks = churnBlocks
	if !ok {
		mode = "tmpfs-capped"
		cur, perr := strconv.ParseInt(strings.TrimSpace(readFile(cgroupDir+"/memory.current")), 10, 64)
		if perr != nil {
			return nil, 0, "none", nil
		}
		blocks = min(max(int((capBytes-cur)/3>>20), 1), churnBlocks)
	}
	f, err = os.CreateTemp(dir, "warrentest-churn")
	if err != nil {
		return nil, 0, mode, err
	}
	_ = os.Remove(f.Name())
	return f, blocks, mode, nil
}

func touched(n int) []byte {
	b := make([]byte, n)
	for i := 0; i < n; i += 4096 {
		b[i] = 1
	}
	return b
}

// leak climbs toward a share of its cgroup's cap in 1 MiB steps over rampTime,
// then keeps the scope under real memory pressure for the rest of leakTime:
// it holds that anonymous memory and churns a file larger than what is left
// of the cap through the page cache, so reclaim has to work. It stops adding
// at the share by what the cgroup reports (a -race helper costs several times
// what it touches), and never adds more than leakCeil. The file is a fixed
// size and the churn ends at leakTime.
func leak() int {
	dir := ownCgroupDir()
	max, err := strconv.ParseInt(strings.TrimSpace(readFile(dir+"/memory.max")), 10, 64)
	if err != nil {
		fmt.Println("leak: no memory.max")
		return 1
	}
	start := time.Now()
	var keep [][]byte
	steps := leakCeil >> 20
	for i := 0; i < steps; i++ {
		cur, _ := strconv.ParseInt(strings.TrimSpace(readFile(dir+"/memory.current")), 10, 64)
		if cur < max*leakTarget/100 {
			keep = append(keep, touched(1<<20))
		}
		time.Sleep(rampTime / time.Duration(steps)) // testwait:ok the leak is slow on purpose
	}
	f, blocks, mode, err := churnFile(dir, max)
	if err != nil {
		fmt.Println("leak:", err)
		return 1
	}
	fmt.Printf("churn=%s blocks=%d\n", mode, blocks)
	if f != nil {
		defer f.Close()
	}
	// The file is written once and synced, so its cache is clean and
	// reclaimable; the churn only reads it. Dirty pages would be an OOM on a
	// slow disk, not pressure.
	block := make([]byte, 1<<20)
	for i := 0; i < blocks; i++ {
		if _, err := f.WriteAt(block, int64(i)<<20); err != nil {
			fmt.Println("leak:", err)
			return 1
		}
		if i%8 == 7 {
			_ = f.Sync()
		}
	}
	for i := 0; time.Since(start) < leakTime; i++ {
		if f == nil {
			time.Sleep(100 * time.Millisecond) // testwait:ok no churn, only the hold
			continue
		}
		if _, err := f.ReadAt(block, int64((i*7+3)%blocks)<<20); err != nil && err != io.EOF {
			fmt.Println("leak:", err)
			return 1
		}
	}
	swap := strings.TrimSpace(readFile(dir + "/memory.swap.current"))
	fmt.Printf("leak-done steps=%d swap=%s\n", len(keep), swap)
	return 0
}

// inScope reports whether this test binary runs in a scope of its own.
func inScope() bool {
	return os.Getenv(envScopeOwner) != "" && strings.Contains(ownCgroupDir(), "/"+sliceName+"/")
}

func needScope(t *testing.T) {
	t.Helper()
	if !inScope() {
		t.Skip("no scope (the fallback or off)")
	}
}

// nestedEnv is this environment without the marks of a root or a child, so a
// copy of the binary starts as a fresh root with its own scope.
func nestedEnv(extra ...string) []string {
	var env []string
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		switch k {
		case envHelper, envDepth, envRoot, envScopeOwner, envLimits, envNested, envSandbox, envProbe, envTasks, envSlack:
			continue
		}
		env = append(env, kv)
	}
	return append(env, extra...)
}

// copyExe is a cp copy of this test binary: a new file, so the loop guard
// takes it for another executable, not a child of this one.
func copyExe(t *testing.T, name string) string {
	t.Helper()
	dst := filepath.Join(t.TempDir(), name)
	in, err := os.Open(selfPath())
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	return dst
}

// runNested runs one test of a copy of this binary as a fresh root and
// returns its combined output and exit error.
func runNested(t *testing.T, test string, timeout time.Duration, extra ...string) (string, error) {
	t.Helper()
	return runNestedArgs(t, test, timeout, nil, extra...)
}

// runNestedArgs is runNested with more arguments for the test binary.
func runNestedArgs(t *testing.T, test string, timeout time.Duration, args []string, extra ...string) (string, error) {
	t.Helper()
	if os.Getenv(envNested) != "" {
		t.Fatal("a nested root starts another: copies of this binary would recurse")
	}
	exe := copyExe(t, "nested.test")
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, append([]string{"-test.run=^" + test + "$", "-test.v", "-test.count=1"}, args...)...)
	cmd.Env = nestedEnv(append([]string{envNested + "=" + test, envSandbox + "=require"}, extra...)...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err
}

func nested(t *testing.T, name string) {
	t.Helper()
	if os.Getenv(envNested) != name {
		t.Skip("runs inside a nested root only")
	}
}

func scopeUnit(dir string) string { return filepath.Base(dir) }

func systemctlShow(t *testing.T, unit string, props ...string) map[string]string {
	t.Helper()
	out, err := exec.Command("systemctl", append([]string{"--user", "show", unit}, props2args(props)...)...).Output()
	if err != nil {
		t.Fatalf("systemctl show %s: %v", unit, err)
	}
	got := map[string]string{}
	for _, line := range strings.Split(string(out), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			got[k] = v
		}
	}
	return got
}

func props2args(props []string) []string {
	var a []string
	for _, p := range props {
		a = append(a, "-p", p)
	}
	return a
}

func TestScopeProperties(t *testing.T) {
	needScope(t)
	dir := ownCgroupDir()
	sum, err := sliceCap()
	if err != nil {
		t.Fatal(err)
	}
	lim, err := limitsFor(&mainConfig{})
	if err != nil {
		t.Fatal(err)
	}
	wantMem := strconv.FormatInt(min(lim.Memory, sum), 10)
	for file, want := range map[string]string{
		"memory.max":      wantMem,
		"pids.max":        strconv.Itoa(lim.Tasks),
		"memory.swap.max": "0",
	} {
		if got := strings.TrimSpace(readFile(dir + "/" + file)); got != want {
			t.Errorf("%s = %q, want %q", file, got, want)
		}
	}
	sc := systemctlShow(t, scopeUnit(dir), "ManagedOOMPreference", "OOMPolicy")
	if sc["ManagedOOMPreference"] != "omit" || sc["OOMPolicy"] != "continue" {
		t.Errorf("scope properties %v", sc)
	}
	slice := func() map[string]string {
		return systemctlShow(t, sliceName, "MemoryMax", "MemorySwapMax", "ManagedOOMMemoryPressure", "TasksMax")
	}
	check := func(when string) {
		t.Helper()
		got := slice()
		if got["MemoryMax"] != strconv.FormatInt(sum, 10) || got["MemorySwapMax"] != "0" || got["ManagedOOMMemoryPressure"] != "auto" || got["TasksMax"] != strconv.Itoa(sliceTasks) {
			t.Errorf("slice %s: %v, want MemoryMax=%d MemorySwapMax=0 ManagedOOMMemoryPressure=auto TasksMax=%d", when, got, sum, sliceTasks)
		}
	}
	check("at start")
}

// A reboot loses the runtime properties; the probe sets them again. The reset
// uncaps the shared slice for a moment, so this runs only when asked for,
// alone (the scope CI job does).
func TestSliceIsSetAgainAfterAReset(t *testing.T) {
	needScope(t)
	if os.Getenv("WARREN_TEST_SLICE_RESET") == "" {
		t.Skip("uncaps the shared slice for a moment; set WARREN_TEST_SLICE_RESET=1 to run it alone")
	}
	sum, err := sliceCap()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = probeScope(sum) })
	if out, err := exec.Command("systemctl", "--user", "set-property", "--runtime", sliceName,
		"MemoryMax=infinity", "MemorySwapMax=infinity", "ManagedOOMMemoryPressure=kill", "TasksMax=infinity").CombinedOutput(); err != nil {
		t.Fatalf("reset the slice: %v: %s", err, out)
	}
	if err := probeScope(sum); err != nil {
		t.Fatal(err)
	}
	got := systemctlShow(t, sliceName, "MemoryMax", "MemorySwapMax", "ManagedOOMMemoryPressure", "TasksMax")
	if got["MemoryMax"] != strconv.FormatInt(sum, 10) || got["MemorySwapMax"] != "0" || got["ManagedOOMMemoryPressure"] != "auto" || got["TasksMax"] != strconv.Itoa(sliceTasks) {
		t.Errorf("slice after a reset: %v", got)
	}
}

// A helper that allocates past the cap at once is the one killed, the scope
// lives (OOMPolicy=continue), and the nested root reports the oom_kill and
// the limit on stderr.
func TestNestedOOMIsReported(t *testing.T) {
	needScope(t)
	out, err := runNested(t, "TestNestedOOM", 2*time.Minute, envLimits+"=memory=128M")
	if err == nil {
		t.Fatalf("the nested root passed although a process was killed:\n%s", out)
	}
	for _, want := range []string{"--- PASS: TestNestedOOM", "memory limit killed a process of this test binary", "oom_kill 1", "memory.max 128M"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}

func TestNestedOOM(t *testing.T) {
	nested(t, "TestNestedOOM")
	// The root holds the most: about 80 MiB of anonymous memory of the 128
	// before the hog starts, so without the hog's oom_score_adj the kernel
	// would kill the root. A fixed number of steps at most.
	dir := ownCgroupDir()
	// The ballast is mapped, not allocated by Go: giving it back is a munmap,
	// which needs no memory, where a GC at the edge of the cap would be the
	// second OOM that kills the root.
	var ballast [][]byte
	for i := 0; i < 100 && anonBytes(dir) < 80<<20; i++ {
		b, err := syscall.Mmap(-1, 0, 1<<20, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
		if err != nil {
			t.Fatal(err)
		}
		for j := 0; j < len(b); j += 4096 {
			b[j] = 1
		}
		ballast = append(ballast, b)
	}
	cmd := Command(t, "hog")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	err := cmd.Run()
	// Give the ballast back at once, inline: the hog's memory is freed a few
	// milliseconds after it is reaped, and until then the cap is full.
	for _, b := range ballast {
		_ = syscall.Munmap(b)
	}
	ee, ok := err.(*exec.ExitError)
	if !ok {
		t.Fatalf("the hog was not killed: %v", err)
	}
	if ws := ee.Sys().(syscall.WaitStatus); !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("the hog ended with %v, not SIGKILL", ee)
	}
	// The root, which held more than the hog, is alive to say so.
	if n := readEvent(ownCgroupDir()+"/memory.events", "oom_kill"); n != 1 {
		t.Fatalf("oom_kill = %d, want 1", n)
	}
}

// A helper that holds memory near the cap and churns the page cache for 30 s
// leaves its root alive, unkilled and unswapped, and the scope carries the
// settings that keep systemd-oomd off it (swap.max 0, the omit xattr). The
// churn tries for memory pressure but the test does not depend on getting any.
func TestNearCapHoldIsNotKilledOrSwapped(t *testing.T) {
	needScope(t)
	if testing.Short() {
		t.Skip("takes 30 s")
	}
	out, err := runNested(t, "TestNestedLeak", 3*time.Minute, envLimits+"=memory=192M")
	if err != nil {
		t.Fatalf("nested root: %v\n%s", err, out)
	}
	if strings.Contains(out, "memory limit killed") {
		t.Fatalf("a process was killed:\n%s", out)
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "churn=") {
			t.Log(strings.TrimSpace(line)) // a fallback run is not full coverage
		}
	}
	if !strings.Contains(out, "swap=0") || !strings.Contains(out, "--- PASS: TestNestedLeak") {
		t.Fatalf("the leak was swapped or never finished:\n%s", out)
	}
}

func TestNestedLeak(t *testing.T) {
	nested(t, "TestNestedLeak")
	cmd := Command(t, "leak")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("the leak helper: %v", err)
	}
	fmt.Print(string(out))
	dir := ownCgroupDir()
	if n := readEvent(dir+"/memory.events", "oom_kill"); n != 0 {
		t.Fatalf("oom_kill = %d", n)
	}
	if s := strings.TrimSpace(readFile(dir + "/memory.swap.current")); s != "0" {
		t.Fatalf("swap in use: %s", s)
	}
	if s := strings.TrimSpace(readFile(dir + "/memory.swap.max")); s != "0" {
		t.Fatalf("memory.swap.max = %s", s)
	}
	buf := make([]byte, 16)
	if n, err := syscall.Getxattr(dir, "user.oomd_omit", buf); err != nil || string(buf[:n]) != "1" {
		t.Fatalf("user.oomd_omit = %q, %v: systemd-oomd may pick this scope", buf[:max(n, 0)], err)
	}
	// Real pressure: the scope stalled for reclaim, for well over 20 s of
	// the run. some total is in microseconds.
	var total int64
	for _, line := range strings.Split(readFile(dir+"/memory.pressure"), "\n") {
		if rest, ok := strings.CutPrefix(line, "some "); ok {
			for _, f := range strings.Fields(rest) {
				if v, ok := strings.CutPrefix(f, "total="); ok {
					total, _ = strconv.ParseInt(v, 10, 64)
				}
			}
		}
	}
	fmt.Printf("pressure-some-total-us=%d\n", total)
	// Pressure is reported, not asserted: how much stall the page cache churn
	// causes depends on the disk (62 ms on a CI runner, seconds on a laptop),
	// so it cannot be made a reliable pass or fail.
}

// In the fallback the root has no RLIMIT_NPROC of its own and a helper has
// the user's thread count plus the headroom, at most the hard limit.
func TestFallbackLimitsHelpersOnly(t *testing.T) {
	var outer syscall.Rlimit
	if err := syscall.Getrlimit(rlimitNproc, &outer); err != nil {
		t.Fatal(err)
	}
	before := userTasks()
	out, err := runNested(t, "TestNestedNproc", time.Minute, envSandbox+"=fallback")
	if err != nil {
		t.Fatalf("nested root: %v\n%s", err, out)
	}
	var rootCur, rootMax, helperCur, helperMax uint64
	for _, line := range strings.Split(out, "\n") {
		fmt.Sscanf(line, "root-nproc %d %d", &rootCur, &rootMax)
		fmt.Sscanf(line, "nproc %d %d", &helperCur, &helperMax)
	}
	if rootCur != outer.Cur || rootMax != outer.Max {
		t.Errorf("the root's RLIMIT_NPROC is %d/%d, not untouched %d/%d\n%s", rootCur, rootMax, outer.Cur, outer.Max, out)
	}
	if helperMax != outer.Max {
		t.Errorf("the helper's hard limit changed: %d\n%s", helperMax, out)
	}
	if want := nprocLimit(uint64(before), outer.Max); helperCur > want+nprocHeadroom || helperCur < nprocHeadroom || (outer.Max > want && helperCur >= outer.Max) {
		t.Errorf("the helper's soft limit %d is not about %d (the user's %d threads + %d)\n%s", helperCur, want, before, nprocHeadroom, out)
	}
}

func TestNestedNproc(t *testing.T) {
	nested(t, "TestNestedNproc")
	var r syscall.Rlimit
	if err := syscall.Getrlimit(rlimitNproc, &r); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("root-nproc %d %d\n", r.Cur, r.Max)
	out, err := Command(t, "nproc").Output()
	if err != nil {
		t.Fatal(err)
	}
	fmt.Print(string(out))
}

// The scope's owner kills an orphan at exit; a test binary of another package
// started inside the scope does not sweep.
func TestOwnerSweepsOrphans(t *testing.T) {
	needScope(t)
	out, err := runNested(t, "TestNestedOrphan", time.Minute)
	if err != nil {
		t.Fatalf("nested root: %v\n%s", err, out)
	}
	if !strings.Contains(out, "child-did-not-sweep") {
		t.Fatalf("the child test binary swept the scope, or never ran:\n%s", out)
	}
	dir := orphanCgroup(t, out)
	testwait.ForUpTo(t, 10*time.Second, "the orphan to be swept with its scope", func() bool { return cgroupEmpty(dir) })
}

// alive reports whether pid is a running process (a zombie is not).
func alive(pid int) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	return i >= 0 && i+2 < len(s) && s[i+2] != 'Z'
}

func TestNestedOrphan(t *testing.T) {
	nested(t, "TestNestedOrphan")
	out, err := Command(t, "orphan-maker").Output()
	if err != nil {
		t.Fatal(err)
	}
	fmt.Print(string(out))
	var pid int
	fmt.Sscanf(string(out), "orphan=%d", &pid)
	if !alive(pid) {
		t.Fatal("the orphan is not running")
	}
	// A second test binary inside this scope runs to its end and must not
	// sweep: it inherited the owner mark, and its pid is not the owner's.
	cmd := exec.Command(copyExe(t, "child.test"), "-test.run=^TestNestedChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), envNested+"=TestNestedChild")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child test binary: %v\n%s", err, b)
	}
	if !alive(pid) {
		t.Fatal("the child test binary swept the scope")
	}
	fmt.Println("child-did-not-sweep")
}

func TestNestedChild(t *testing.T) { nested(t, "TestNestedChild") }

// The -race process packages fit the cap the agent host (2 GiB, 1 CPU) gets:
// half its memory, 1 GiB. They are built here, outside the cap, and run in
// scopes of their own. The CPU is not limited: the memory is the question, and
// the one-CPU timing of these packages is the one-cpu CI job's.
func TestRaceProcessPackagesFitAgentCap(t *testing.T) {
	needScope(t)
	if testing.Short() {
		t.Skip("builds and runs two race test binaries")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("no go tool")
	}
	root := moduleRoot(t)
	for _, pkg := range []string{"./sdk/go/supervisor/process", "./sdk/go/internal/procobs"} {
		bin := filepath.Join(t.TempDir(), filepath.Base(pkg)+".test")
		build := exec.Command("go", "test", "-race", "-c", "-o", bin, pkg)
		build.Dir = root
		build.Env = append(os.Environ(), "GOWORK=off")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", pkg, err, out)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		cmd := exec.CommandContext(ctx, bin, "-test.short", "-test.count=1")
		cmd.Dir = filepath.Join(root, pkg)
		cmd.Env = nestedEnv(envLimits + "=memory=1G")
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil || strings.Contains(string(out), "memory limit killed") {
			t.Errorf("%s under a 1 GiB cap: %v\n%s", pkg, err, tail(string(out)))
		}
	}
}

func tail(s string) string {
	if len(s) > 4000 {
		return s[len(s)-4000:]
	}
	return s
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	list := exec.Command("go", "list", "-m", "-f", "{{.Dir}}")
	list.Env = append(os.Environ(), "GOWORK=off")
	out, err := list.Output()
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}

// Started directly under an outer scope, the binary re-execs with the same
// pid; its scope needs a name of its own.
func TestReExecUnderAnOuterScope(t *testing.T) {
	needScope(t)
	exe := copyExe(t, "outer.test")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=4G", "-p", "MemorySwapMax=0", "-p", "TasksMax=4096",
		"--", exe, "-test.run=^TestNestedChild$", "-test.v", "-test.count=1")
	cmd.Env = nestedEnv(envNested + "=TestNestedChild")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: TestNestedChild") {
		t.Fatalf("a test binary started under a scope: %v\n%s", err, out)
	}
}

// anonBytes is the anonymous memory the cgroup holds.
func anonBytes(dir string) int64 {
	for _, line := range strings.Split(readFile(dir+"/memory.stat"), "\n") {
		if v, ok := strings.CutPrefix(line, "anon "); ok {
			n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			return n
		}
	}
	return 0
}

// orphanCgroup is the scope the nested root printed. Scope names carry a
// random part, so they are never reused: at the end of the test, whatever is
// still in the scope is killed by its cgroup, and no pid is signalled.
func orphanCgroup(t *testing.T, out string) string {
	t.Helper()
	var dir string
	for _, line := range strings.Split(out, "\n") {
		if v, ok := strings.CutPrefix(line, "cgroup="); ok {
			dir = strings.TrimSpace(v)
		}
	}
	// Only a scope under the slice that is not this root's own: a nested root
	// whose scope failed to start would print its parent's, and the Cleanup
	// below would kill the outer root.
	if dir == "" || !strings.HasPrefix(dir, "/sys/fs/cgroup/") || !strings.Contains(dir, "/"+sliceName+"/") || dir == ownCgroupDir() {
		t.Fatalf("no scope cgroup of its own under %s in the output:\n%s", sliceName, out)
	}
	t.Cleanup(func() {
		if _, err := os.Stat(dir); err == nil {
			_ = os.WriteFile(dir+"/cgroup.kill", []byte("1"), 0)
		}
	})
	return dir
}

// cgroupEmpty reports whether the scope is gone or holds no process.
func cgroupEmpty(dir string) bool {
	b, err := os.ReadFile(dir + "/cgroup.procs")
	return err != nil || strings.TrimSpace(string(b)) == ""
}

// The sweep runs when the tests end, which a test run that times out never
// does: it panics. The scope has a runtime limit of the test timeout and a
// slack, and systemd ends it with its orphans.
func TestScopeEndsAfterATestTimeout(t *testing.T) {
	needScope(t)
	out, err := runNestedArgs(t, "TestNestedTimeout", 2*time.Minute, []string{"-test.timeout=3s"}, envSlack+"=3s")
	if err == nil {
		t.Fatalf("the nested root did not time out:\n%s", out)
	}
	dir := orphanCgroup(t, out)
	if cgroupEmpty(dir) {
		t.Fatal("the orphan is already gone before the scope ended")
	}
	testwait.ForUpTo(t, 30*time.Second, "the scope's runtime limit to end the orphan", func() bool { return cgroupEmpty(dir) })
}

func TestNestedTimeout(t *testing.T) {
	nested(t, "TestNestedTimeout")
	out, err := Command(t, "orphan-maker").Output()
	if err != nil {
		t.Fatal(err)
	}
	fmt.Print(string(out))
	time.Sleep(time.Minute) // testwait:ok the test timeout ends this
}
