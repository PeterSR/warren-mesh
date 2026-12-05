package process

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/internal/warrentest"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
	"golang.org/x/sys/unix"
)

func init() {
	if warrentest.HelperName() == "main-thread-exit" {
		// Keeps the helper on the main thread.
		runtime.LockOSThread()
	}
}

func TestMain(m *testing.M) {
	// The backend starts its helpers through this executable.
	warrentest.Main(m, warrentest.Dispatch(func() (bool, int) {
		ok, err := RunHelper(os.Args[1:])
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return true, 1
		}
		return ok, 0
	}))
}

// The programs and children tests launch, as helpers of this executable.
func init() {
	// Launched as a program by a test: become unreadable to the user's
	// other processes, or leave the launch's process group, and then run
	// until stopped.
	warrentest.RegisterHelper("nondumpable", func() int {
		if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
			return 2
		}
		fmt.Println("ready")
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
		return 0
	})
	warrentest.RegisterHelper("leave-group", func() int {
		// Join the group of the supervisor that started it.
		group, err := syscall.Getpgid(os.Getppid())
		if err != nil || syscall.Setpgid(0, group) != nil {
			return 2
		}
		fmt.Println("ready")
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
		return 0
	})
	// Start a child that clears its environment, in a new session or in
	// this group, and record its pid. A setsid-child program runs on
	// until stopped; a group-child program exits at once.
	warrentest.RegisterHelper("setsid-child", func() int { return startChild(true) })
	warrentest.RegisterHelper("group-child", func() int { return startChild(false) })
	// Writes a burst of lines when asked to stop, then ignores the rest.
	warrentest.RegisterHelper("burst-on-term", func() int {
		term := make(chan os.Signal, 1)
		signal.Notify(term, syscall.SIGTERM)
		signal.Ignore(syscall.SIGPIPE)
		fmt.Println("ready")
		<-term
		for i := 0; i < 100; i++ {
			fmt.Printf("burst-%03d\n", i)
		}
		time.Sleep(time.Hour) // testwait:ok ignores the stop until killed
		return 0
	})
	// Keeps forking in the launch's group for forkLeaves*forkEvery, a fixed
	// small number of short-lived children (at most forkLeaves+2 processes
	// ever), so it cannot run away, whatever the stop does.
	warrentest.RegisterHelper("fork-loop", forkLoop)
	warrentest.RegisterHelper("fork-leaf", func() int {
		signal.Ignore(syscall.SIGTERM, syscall.SIGPIPE)
		time.Sleep(100 * time.Millisecond) // testwait:ok a short-lived child
		return 0
	})
	// A child that starts a grandchild in a session of its own once the
	// trigger file exists, and records both pids.
	warrentest.RegisterHelper("spawner", func() int {
		_ = os.WriteFile(os.Getenv("CHILD_PIDFILE"), []byte(strconv.Itoa(os.Getpid())), 0o600)
		fmt.Println("tick")
		for {
			if _, err := os.Stat(os.Getenv("TRIGGER")); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond) // testwait:ok waits for the test's trigger
		}
		g := selfCommand("ignores-term", "CHILD_PIDFILE="+os.Getenv("GRANDCHILD_PIDFILE"))
		g.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if err := g.Start(); err != nil {
			return 2
		}
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
		return 0
	})
	// A child: log until stopped, and end on SIGTERM only when asked.
	warrentest.RegisterHelper("ends-on-term", func() int { return logUntilStopped(false) })
	warrentest.RegisterHelper("ignores-term", func() int { return logUntilStopped(true) })
	warrentest.RegisterHelper("main-thread-exit", func() int {
		// End the main thread and keep running on another.
		fmt.Println("ready")
		go func() {
			time.Sleep(time.Hour) // testwait:ok runs until the test stops it
		}()
		syscall.RawSyscall(syscall.SYS_EXIT, 0, 0, 0)
		return 0
	})
}

// selfCommand is this executable as the helper mode, with env as its whole
// environment besides what Self adds, and the output of the caller.
func selfCommand(mode string, env ...string) *exec.Cmd {
	path, _ := warrentest.Self(mode)
	cmd := exec.Command(path)
	cmd.Env = warrentest.Env(mode, env)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd
}

func startChild(newSession bool) int {
	child := selfCommand(os.Getenv("CHILD_MODE"), "CHILD_PIDFILE="+os.Getenv("CHILD_PIDFILE"),
		"TRIGGER="+os.Getenv("TRIGGER"), "GRANDCHILD_PIDFILE="+os.Getenv("GRANDCHILD_PIDFILE"))
	if newSession {
		child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	}
	if err := child.Start(); err != nil {
		return 2
	}
	fmt.Println("ready")
	if !newSession {
		return 0
	}
	time.Sleep(time.Hour) // testwait:ok runs until the test stops it
	return 0
}

// The fork-loop program's bounds: one generation-1 process starts at most
// forkLeaves short-lived leaves, one at a time, one every forkEvery, each
// living 100 ms, so about five are alive at once and the whole run is at most
// forkLeaves+2 processes. It lasts forkLeaves*forkEvery (20 s), far past any
// stop's grace; a test that stops it is what ends it.
const (
	forkLeaves = 1000
	forkEvery  = 20 * time.Millisecond
)

// forkLoop is the program: it starts generation 1, which, once the file
// FORK_DIR/start exists, starts a leaf every forkEvery and appends the time
// of each start, in nanoseconds, to FORK_DIR/forks. Generation 1 takes up
// SIGTERM: it appends a "term" line and keeps forking, so the lines after it
// are forks the stop did not prevent.
func forkLoop() int {
	signal.Ignore(syscall.SIGTERM, syscall.SIGPIPE)
	if os.Getenv("FORK_GEN") == "" {
		g := selfCommand("fork-loop", append(os.Environ(), "FORK_GEN=1")...)
		if err := g.Start(); err != nil {
			return 2
		}
		fmt.Println("ready")
		time.Sleep(time.Minute) // testwait:ok bounded: the test's cleanup kills the group
		return 0
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	dir := os.Getenv("FORK_DIR")
	for {
		if _, err := os.Stat(filepath.Join(dir, "start")); err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond) // testwait:ok waits for the test's trigger
	}
	log, err := os.OpenFile(filepath.Join(dir, "forks"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return 2
	}
	var mu sync.Mutex
	go func() {
		for range term {
			mu.Lock()
			fmt.Fprintln(log, "term")
			mu.Unlock()
		}
	}()
	for range forkLeaves {
		leaf := selfCommand("fork-leaf", os.Environ()...)
		if err := leaf.Start(); err != nil {
			return 2
		}
		mu.Lock()
		fmt.Fprintln(log, time.Now().UnixNano())
		mu.Unlock()
		go func() { _ = leaf.Wait() }()
		time.Sleep(forkEvery) // testwait:ok the fork rate
	}
	time.Sleep(time.Minute) // testwait:ok bounded, like the program
	return 0
}

func logUntilStopped(ignoreTerm bool) int {
	if ignoreTerm {
		signal.Ignore(syscall.SIGTERM, syscall.SIGPIPE)
	}
	_ = os.WriteFile(os.Getenv("CHILD_PIDFILE"), []byte(strconv.Itoa(os.Getpid())), 0o600)
	for {
		fmt.Println("tick")
		time.Sleep(50 * time.Millisecond) // testwait:ok a child that logs until stopped
	}
}

func testBinary(path string) (supervisor.Binary, error) {
	hash, err := supervisor.HashFile(path)
	return supervisor.Binary{Path: path, SHA256: hash}, err
}

func TestLaunchRecordsDoNotAccumulate(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	bin, err := testBinary(sh)
	if err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state})
	ctx := context.Background()
	for i, script := range []string{"exit 0", "exit 3", "sleep 30; exit 0", "exit 0", "sleep 30; exit 0"} {
		l := supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "warren", Instance: "i1", Nonce: supervisor.Nonce(),
			Args: []string{"-c", script}, Log: filepath.Join(state, "logs", "x.log")}
		if err := backend.Start(ctx, l); err != nil {
			t.Fatal(err)
		}
		if script[0] == 'e' {
			testwait.For(t, fmt.Sprintf("launch %d to exit", i), func() bool {
				p, err := backend.Inspect(ctx, l)
				if err != nil {
					t.Fatal(err)
				}
				return !p.Running && p.Exit != nil
			})
		}
		grace := time.Duration(0)
		if script[0] == 's' {
			grace = time.Second
		}
		if err := backend.Stop(ctx, l, grace); err != nil {
			t.Fatalf("iter %d: %v", i, err)
		}
		entries, err := os.ReadDir(filepath.Join(state, "exec-launches"))
		if err != nil || len(entries) != 0 {
			t.Fatalf("after launch %d the records remain: %v %v", i, entries, err)
		}
	}
}

func TestStopUnknownLaunchLeavesNoRecords(t *testing.T) {
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state})
	l := supervisor.Launch{Mesh: "alpha", Nonce: supervisor.Nonce()}
	for i := 0; i < 3; i++ {
		if err := backend.Stop(context.Background(), l, 0); err != nil {
			t.Fatal(err)
		}
	}
	entries, _ := os.ReadDir(filepath.Join(state, "exec-launches"))
	if len(entries) != 0 {
		t.Fatalf("records for a launch that never ran: %v", entries)
	}
}

func TestSweepRemovesOrphanedStopRecords(t *testing.T) {
	state := t.TempDir()
	b := New(supervisor.Seed{StateDir: state}).(*execBackend)
	if err := os.MkdirAll(b.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	orphan, live := supervisor.Nonce(), supervisor.Nonce()
	for _, f := range []string{orphan + ".stop", orphan + ".lock", live + ".stop", live + ".lock", live + ".pid"} {
		if err := os.WriteFile(filepath.Join(b.dir, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	b.born = time.Now().Add(-time.Minute) // testwait:ok a fixed instant in the past, not a wait
	b.sweep()
	entries, _ := os.ReadDir(b.dir)
	if len(entries) != 3 {
		t.Fatalf("sweep left %v", entries)
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), live) {
			t.Fatalf("orphan record kept: %s", e.Name())
		}
	}
}

// A launch's own process that runs another image than the launch's binary
// (the binary changed between the launch's check and its exec, or the
// program exec'd something else) is a mismatch to Inspect, and Stop ends it
// rather than failing on it forever.
func TestStopEndsLaunchRunningAnotherImage(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	sleep, _ = filepath.EvalSymlinks(sleep)
	bin, err := testBinary(sh)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := testBinary(sleep); err != nil || other.SHA256 == bin.SHA256 {
		t.Skip("sleep is not an image of its own: ", err)
	}
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state})
	ctx := context.Background()
	l := supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		Args: []string{"-c", "exec " + sleep + " 30"}, Log: filepath.Join(state, "logs", "x.log")}
	if err := backend.Start(ctx, l); err != nil {
		t.Fatal(err)
	}
	var pid int
	testwait.For(t, "the launch to run another image", func() bool {
		var p supervisor.Process
		p, err = backend.Inspect(ctx, l)
		pid = p.PID
		return err != nil
	})
	if !errors.Is(err, supervisor.ErrImageMismatch) || pid <= 1 {
		t.Fatalf("inspect: pid %d, %v", pid, err)
	}
	if err := backend.Stop(ctx, l, time.Second); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("pid %d still runs after stop: %v", pid, err)
	}
	if p, err := backend.Inspect(ctx, l); err != nil || p.Running {
		t.Fatalf("after stop: %+v %v", p, err)
	}
}

// Env secrets live only in the program's own environment: the record-logs
// helper, which outlives the supervisor, gets none of the launch's
// environment.
func TestLogHelperGetsNoSecretEnv(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	bin, err := testBinary(sh)
	if err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state})
	ctx := context.Background()
	const secret = "s3cret-value-for-the-program-only"
	l := supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		Args: []string{"-c", "sleep 30; exit 0"}, SecretEnv: map[string]string{"API_TOKEN": secret},
		Env: map[string]string{"PLAIN": "x"}, Log: filepath.Join(state, "logs", "app.log")}
	if err := backend.Start(ctx, l); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Stop(context.Background(), l, 0) })
	var pid int
	var env []byte
	testwait.For(t, "the program to run", func() bool {
		p, err := backend.Inspect(ctx, l)
		pid = p.PID
		if err != nil || !p.Running {
			return false
		}
		// Past the launch helper's exec: the image is the program's, and
		// its environment is set up (it reads empty until the exec is done).
		exe, _ := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		env, err = os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
		return exe == sh && err == nil && len(env) > 0
	})
	if !strings.Contains(string(env), "API_TOKEN="+secret) {
		t.Fatalf("the program does not hold its secret: %q", env)
	}
	var helper int
	testwait.For(t, "the record-logs helper of the program", func() bool {
		ents, _ := os.ReadDir("/proc")
		for _, e := range ents {
			n, err := strconv.Atoi(e.Name())
			if err != nil {
				continue
			}
			cmd, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", n))
			stat, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", n))
			if !strings.Contains(string(cmd), RecordLogsCommand) {
				continue
			}
			// The ppid is the fourth field, after the parenthesised name.
			if f := strings.Fields(string(stat[strings.LastIndexByte(string(stat), ')')+1:])); len(f) > 1 && f[1] == strconv.Itoa(pid) {
				helper = n
				return true
			}
		}
		return false
	})
	env, err = os.ReadFile(fmt.Sprintf("/proc/%d/environ", helper))
	if err != nil {
		t.Fatal(err)
	}
	// Neither the secrets nor the launch's token: the helper has a marker of
	// its own, derived from the nonce.
	if !strings.Contains(string(env), helperEnvName+"="+helperMarker(l.Nonce)) {
		t.Errorf("the record-logs helper has no marker of its own: %q", env)
	}
	for _, v := range []string{secret, "API_TOKEN", "PLAIN=x", "WARREN_LAUNCH", l.Nonce} {
		if strings.Contains(string(env), v) {
			t.Errorf("the record-logs helper's environment holds %q", v)
		}
	}
}

// launchSelf starts this test executable as the program of a launch, doing
// what mode says, with the extra KEY=value variables in its environment, and
// waits until it has.
func launchSelf(t *testing.T, mode string, extra ...string) (*execBackend, supervisor.Launch) {
	t.Helper()
	exe, selfEnv := warrentest.Self(mode)
	bin, err := testBinary(exe)
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range extra {
		k, v, _ := strings.Cut(kv, "=")
		selfEnv[k] = v
	}
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state}).(*execBackend)
	l := supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		Env: selfEnv, Log: filepath.Join(state, "logs", "app", "i1.log")}
	if err := backend.Start(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Stop(context.Background(), l, 0) })
	// A program that was refused by the harness (exit 3, 4 or 5) says why in
	// its log: show it when the test fails, a launch timeout among them.
	t.Cleanup(func() {
		if t.Failed() {
			raw, _ := os.ReadFile(l.Log)
			t.Logf("the launch log of %s:\n%s", mode, raw)
		}
	})
	testwait.For(t, "the program to be ready", func() bool {
		raw, _ := os.ReadFile(l.Log)
		return strings.Contains(string(raw), "ready")
	})
	return backend, l
}

// A launch's process that is not dumpable has an environment and an
// executable the supervisor cannot read. It is still the launch's own (its
// pid and start time are the recorded ones): Inspect reports it as
// unverifiable with its pid, and Stop ends it.
func TestStopEndsUnreadableLaunch(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads the environment of a process that is not dumpable")
	}
	backend, l := launchSelf(t, "nondumpable")
	ctx := context.Background()
	p, err := backend.Inspect(ctx, l)
	if !errors.Is(err, supervisor.ErrUnverifiable) || p.PID <= 1 || p.Running {
		t.Fatalf("inspect: %+v, %v", p, err)
	}
	if err := backend.Stop(ctx, l, time.Second); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := syscall.Kill(p.PID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("pid %d still runs after stop: %v", p.PID, err)
	}
	if p, err := backend.Inspect(ctx, l); err != nil || p.Running {
		t.Fatalf("after stop: %+v %v", p, err)
	}
}

// A launch's process that left its process group is signalled alone.
func TestStopEndsLaunchThatLeftItsGroup(t *testing.T) {
	backend, l := launchSelf(t, "leave-group")
	ctx := context.Background()
	p, err := backend.Inspect(ctx, l)
	if err != nil || !p.Running {
		t.Fatalf("inspect: %+v, %v", p, err)
	}
	if pgid, err := syscall.Getpgid(p.PID); err != nil || pgid == p.PID {
		t.Fatalf("pid %d is in group %d (%v), its own", p.PID, pgid, err)
	}
	if err := backend.Stop(ctx, l, time.Second); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := syscall.Kill(p.PID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("pid %d still runs after stop: %v", p.PID, err)
	}
}

// A stop signals the launch's whole process group, the record-logs helper
// with it. The helper outlives the program: what the program logs while it
// shuts down is recorded, and the program is not killed by a broken pipe
// before it has finished (docker compose stopped that way left its
// containers running).
func TestStopKeepsTheLogHelperUntilTheProgramIsDone(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	bin, err := testBinary(sh)
	if err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	done := filepath.Join(state, "done")
	backend := New(supervisor.Seed{StateDir: state})
	l := supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		Args: []string{"-c", `trap 'sleep 0.5; echo stopping; sleep 0.5; echo stopped cleanly; touch "$DONE"; exit 0' TERM; echo ready; while :; do sleep 0.1; done`},
		Env:  map[string]string{"DONE": done}, Log: filepath.Join(state, "logs", "app.log")}
	ctx := context.Background()
	if err := backend.Start(ctx, l); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Stop(context.Background(), l, 0) })
	testwait.For(t, "the program to be ready", func() bool {
		raw, _ := os.ReadFile(l.Log)
		return strings.Contains(string(raw), "ready")
	})
	if err := backend.Stop(ctx, l, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(done); err != nil {
		t.Fatalf("the program did not finish its shutdown: %v", err)
	}
	testwait.For(t, "the shutdown lines in the log", func() bool {
		raw, _ := os.ReadFile(l.Log)
		return strings.Contains(string(raw), "stopping") && strings.Contains(string(raw), "stopped cleanly")
	})
}
