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
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
	"golang.org/x/sys/unix"
)

func init() {
	if os.Getenv(testProgram) == "main-thread-exit" {
		// Keeps TestMain on the main thread.
		runtime.LockOSThread()
	}
}

func TestMain(m *testing.M) {
	// The backend starts its helpers through this executable.
	if ok, err := RunHelper(os.Args[1:]); ok {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	// Launched as a program by a test: become unreadable to the user's
	// other processes, or leave the launch's process group, and then run
	// until stopped.
	switch os.Getenv(testProgram) {
	case "nondumpable":
		if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
			os.Exit(2)
		}
		fmt.Println("ready")
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
	case "leave-group":
		// Join the group of the supervisor that started it.
		group, err := syscall.Getpgid(os.Getppid())
		if err != nil || syscall.Setpgid(0, group) != nil {
			os.Exit(2)
		}
		fmt.Println("ready")
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
	case "setsid-child", "group-child":
		// Start a child that clears its environment, in a new session or in
		// this group, and record its pid. A setsid-child program runs on
		// until stopped; a group-child program exits at once.
		child := exec.Command(os.Args[0])
		child.Env = []string{testProgram + "=" + os.Getenv("CHILD_MODE"), "CHILD_PIDFILE=" + os.Getenv("CHILD_PIDFILE"),
			"TRIGGER=" + os.Getenv("TRIGGER"), "GRANDCHILD_PIDFILE=" + os.Getenv("GRANDCHILD_PIDFILE")}
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if os.Getenv(testProgram) == "setsid-child" {
			child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		}
		if err := child.Start(); err != nil {
			os.Exit(2)
		}
		fmt.Println("ready")
		if os.Getenv(testProgram) == "group-child" {
			os.Exit(0)
		}
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
	case "burst-on-term":
		// Writes a burst of lines when asked to stop, then ignores the rest.
		term := make(chan os.Signal, 1)
		signal.Notify(term, syscall.SIGTERM)
		signal.Ignore(syscall.SIGPIPE)
		fmt.Println("ready")
		<-term
		for i := 0; i < 100; i++ {
			fmt.Printf("burst-%03d\n", i)
		}
		time.Sleep(time.Hour) // testwait:ok ignores the stop until killed
	case "fork-loop":
		// Forks a fixed, small number of generations in the launch's group:
		// each process starts one child, ignoring SIGTERM, and exits, and the
		// last one sleeps (one live child at a time, at most forkGenerations
		// processes ever). It cannot run away, whatever the stop does.
		signal.Ignore(syscall.SIGTERM, syscall.SIGPIPE)
		gen, _ := strconv.Atoi(os.Getenv("FORK_GEN"))
		if gen == 0 {
			fmt.Println("ready")
		}
		if gen >= forkGenerations {
			time.Sleep(time.Minute) // testwait:ok bounded: the test's cleanup kills the group
			os.Exit(0)
		}
		g := exec.Command(os.Args[0])
		g.Env = append(os.Environ(), "FORK_GEN="+strconv.Itoa(gen+1))
		g.Stdout, g.Stderr = os.Stdout, os.Stderr
		if err := g.Start(); err != nil {
			os.Exit(2)
		}
		if gen == 0 {
			time.Sleep(time.Minute) // testwait:ok bounded, like the last generation
		}
		os.Exit(0)
	case "spawner":
		// A child that starts a grandchild in a session of its own once the
		// trigger file exists, and records both pids.
		_ = os.WriteFile(os.Getenv("CHILD_PIDFILE"), []byte(strconv.Itoa(os.Getpid())), 0o600)
		fmt.Println("tick")
		for {
			if _, err := os.Stat(os.Getenv("TRIGGER")); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond) // testwait:ok waits for the test's trigger
		}
		g := exec.Command(os.Args[0])
		g.Env = []string{testProgram + "=ignores-term", "CHILD_PIDFILE=" + os.Getenv("GRANDCHILD_PIDFILE")}
		g.Stdout, g.Stderr = os.Stdout, os.Stderr
		g.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if err := g.Start(); err != nil {
			os.Exit(2)
		}
		time.Sleep(time.Hour) // testwait:ok runs until the test stops it
	case "ends-on-term", "ignores-term":
		// A child: log until stopped, and end on SIGTERM only when asked.
		if os.Getenv(testProgram) == "ignores-term" {
			signal.Ignore(syscall.SIGTERM, syscall.SIGPIPE)
		}
		_ = os.WriteFile(os.Getenv("CHILD_PIDFILE"), []byte(strconv.Itoa(os.Getpid())), 0o600)
		for {
			fmt.Println("tick")
			time.Sleep(50 * time.Millisecond) // testwait:ok a child that logs until stopped
		}
	case "main-thread-exit":
		// End the main thread and keep running on another.
		fmt.Println("ready")
		go func() {
			time.Sleep(time.Hour) // testwait:ok runs until the test stops it
		}()
		syscall.RawSyscall(syscall.SYS_EXIT, 0, 0, 0)
	}
	os.Exit(m.Run())
}

// testProgram names what this executable does when a test launches it as
// a program.
const testProgram = "PROCESS_TEST_PROGRAM"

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
// what mode says, and waits until it has.
// forkGenerations bounds the fork-loop program: at most this many processes.
const forkGenerations = 30

func launchSelf(t *testing.T, mode string) (*execBackend, supervisor.Launch) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin, err := testBinary(exe)
	if err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state}).(*execBackend)
	l := supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		Env: map[string]string{testProgram: mode}, Log: filepath.Join(state, "logs", "app", "i1.log")}
	if err := backend.Start(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Stop(context.Background(), l, 0) })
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
