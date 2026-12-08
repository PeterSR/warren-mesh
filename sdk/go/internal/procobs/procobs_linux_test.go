package procobs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/warrentest"
)

// mainThreadExit is the helper that makes this executable a child that ends
// only its main thread and keeps running on another: what a process looks
// like while a thread other than its main one execs, and what a program that
// exits its main thread first looks like for as long as it runs.
const mainThreadExit = "main-thread-exit"

func init() {
	if warrentest.HelperName() == mainThreadExit {
		// Keeps the helper on the main thread.
		runtime.LockOSThread()
	}
}

func init() {
	warrentest.RegisterHelper(mainThreadExit, func() int {
		go func() {
			time.Sleep(time.Hour) // testwait:ok keeps the process alive without its main thread
		}()
		syscall.RawSyscall(syscall.SYS_EXIT, 0, 0, 0)
		return 0
	})
}

func TestMain(m *testing.M) { warrentest.Main(m) }

// both runs fn with a pidfd handle and with the fallback.
func both(t *testing.T, fn func(t *testing.T)) {
	for _, fallback := range []bool{false, true} {
		name := "pidfd"
		if fallback {
			name = "fallback"
		}
		t.Run(name, func(t *testing.T) {
			noPidfd = fallback
			t.Cleanup(func() { noPidfd = false })
			fn(t)
		})
	}
}

// start runs a child and reaps it at the end of the test.
func start(t *testing.T, cmd *exec.Cmd) *exec.Cmd {
	t.Helper()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd
}

// pastExec waits until the child pid runs path: exec.Cmd.Start can return
// while the child still runs this executable's image.
func pastExec(t *testing.T, pid int, path string) {
	t.Helper()
	want, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the child to exec "+want, func() bool {
		exe, _ := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		return exe == want
	})
	// The image is switched before the new environment is in place, which
	// reads empty until then.
	testwait.For(t, "the child's environment to be in place", func() bool {
		env, _ := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
		return len(env) > 0
	})
}

func state(t *testing.T, pid int) string {
	t.Helper()
	st, err := readStat(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		t.Fatalf("stat of %d: %v", pid, err)
	}
	return st.state
}

func sum(t *testing.T, path string) string {
	t.Helper()
	s, err := fsutil.SHA256File(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func is(want string) func(string) bool { return func(s string) bool { return s == want } }

// A process whose main thread has ended while another thread runs has not
// exited (during an exec from a non-main thread, or for a program that ends
// its main thread first). Before, the zombie main thread made it look gone,
// and a supervisor failed a starting self-update candidate. It is alive,
// and its image reads through the live thread: Running.
func TestMainThreadExitIsRunning(t *testing.T) {
	both(t, func(t *testing.T) {
		cmd := warrentest.Command(t, mainThreadExit)
		start(t, cmd)
		pid := cmd.Process.Pid
		testwait.For(t, "the main thread to be a zombie", func() bool { return state(t, pid) == "Z" })
		h, err := Open(pid, "")
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		if h.Exited() {
			t.Fatal("a process with a live thread is taken for exited")
		}
		obs, err := Observe(context.Background(), Spec{PID: pid, Image: is(sum(t, os.Args[0]))})
		if err != nil || obs.State != Running || obs.PID != pid {
			t.Fatalf("observe: %+v %v", obs, err)
		}
	})
}

// An exited process that nobody has reaped yet (a zombie) and one that has
// been reaped are Exited.
func TestZombieAndReapedAreExited(t *testing.T) {
	both(t, func(t *testing.T) {
		cmd := start(t, exec.Command("sh", "-c", "exit 0"))
		pid := cmd.Process.Pid
		testwait.For(t, "the child to be a zombie", func() bool { return state(t, pid) == "Z" })
		start, err := Identity(pid)
		if err != nil {
			t.Fatal(err)
		}
		h, err := Open(pid, start)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		if !h.Exited() {
			t.Fatal("a zombie is taken for alive")
		}
		obs, err := Observe(context.Background(), Spec{PID: pid, Start: start, Image: is("x")})
		if err != nil || obs.State != Exited {
			t.Fatalf("zombie: %+v %v", obs, err)
		}
		_ = cmd.Wait()
		if !h.Exited() {
			t.Fatal("a reaped process is taken for alive")
		}
		obs, err = Observe(context.Background(), Spec{PID: pid, Start: start, Image: is("x")})
		if err != nil || obs.State != Exited {
			t.Fatalf("reaped: %+v %v", obs, err)
		}
	})
}

// The environment of a process that exits between two reads of
// /proc/<pid>/environ comes back cut short, with no error: the kernel
// returns end of file once the address space is gone, and a reader that
// reads 512 bytes first (os.ReadFile does) gets the first 512. Before, that
// truncated environment was judged as the process's, and the launch was
// reported as "launch or mesh mismatch" (warren-systemd: "unit launch
// identity mismatch"). Now the process is found exited after the read, and
// the read does not count.
func TestEnvironmentCutShortByExitIsExited(t *testing.T) {
	both(t, func(t *testing.T) {
		sleep, err := exec.LookPath("sleep")
		if err != nil {
			t.Skip(err)
		}
		cmd := exec.Command(sleep, "30")
		// The entry that names the process comes after 512 bytes.
		cmd.Env = []string{"FILLER=" + strings.Repeat("x", 1000), "NAME=the-process"}
		start(t, cmd)
		pid := cmd.Process.Pid
		pastExec(t, pid, sleep)
		var raw []byte
		afterFirstRead = func() {
			afterFirstRead = nil
			_ = cmd.Process.Kill()
			testwait.For(t, "the child to be a zombie", func() bool { return state(t, pid) == "Z" })
		}
		t.Cleanup(func() { afterFirstRead = nil })
		h, err := Open(pid, "")
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		raw, err = h.environ()
		if err != nil || len(raw) == 0 || len(raw) >= 1000 || holds(raw, []string{"NAME=the-process"}) {
			t.Fatalf("the read was not cut short by the exit: %d bytes, %v", len(raw), err)
		}
		// The same exit, now inside an observation.
		cmd2 := exec.Command(sleep, "30")
		cmd2.Env = cmd.Env
		start(t, cmd2)
		pid2 := cmd2.Process.Pid
		pastExec(t, pid2, sleep)
		afterFirstRead = func() {
			afterFirstRead = nil
			_ = cmd2.Process.Kill()
			testwait.For(t, "the child to be a zombie", func() bool { return state(t, pid2) == "Z" })
		}
		obs, err := Observe(context.Background(), Spec{PID: pid2, Env: []string{"NAME=the-process"}, Image: is(sum(t, sleep))})
		if err != nil || obs.State != Exited {
			t.Fatalf("observe: %+v %v", obs, err)
		}
	})
}

// A read of a stat file of a process being reaped fails with ESRCH, not
// ENOENT. Before 7ca0de6 that was an error; it is gone.
func TestStatOfProcessBeingReapedIsExited(t *testing.T) {
	cmd := start(t, exec.Command("sleep", "30"))
	pid := cmd.Process.Pid
	readStatFile = func(string) ([]byte, error) {
		return nil, &os.PathError{Op: "read", Path: "stat", Err: syscall.ESRCH}
	}
	t.Cleanup(func() { readStatFile = os.ReadFile })
	both(t, func(t *testing.T) {
		if _, err := Open(pid, ""); !errors.Is(err, ErrGone) {
			t.Fatalf("open: %v", err)
		}
		if _, err := Identity(pid); !errors.Is(err, ErrGone) {
			t.Fatalf("identity: %v", err)
		}
		obs, err := Observe(context.Background(), Spec{PID: pid, Start: "1"})
		if err != nil || obs.State != Exited {
			t.Fatalf("observe: %+v %v", obs, err)
		}
	})
}

// A pid that another process holds (another start time), and a record from
// an earlier boot, are Exited, and Open refuses them.
func TestAnotherProcessOrBootIsExited(t *testing.T) {
	both(t, func(t *testing.T) {
		cmd := start(t, exec.Command("sleep", "30"))
		pid := cmd.Process.Pid
		real, err := Identity(pid)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Open(pid, real+"0"); !errors.Is(err, ErrGone) {
			t.Fatalf("open with another start: %v", err)
		}
		obs, err := Observe(context.Background(), Spec{PID: pid, Start: real + "0"})
		if err != nil || obs.State != Exited {
			t.Fatalf("another start: %+v %v", obs, err)
		}
		obs, err = Observe(context.Background(), Spec{PID: pid, Start: real, Boot: "an-earlier-boot"})
		if err != nil || obs.State != Exited {
			t.Fatalf("earlier boot: %+v %v", obs, err)
		}
		boot, err := BootID()
		if err != nil || boot == "" {
			t.Fatalf("boot id %q: %v", boot, err)
		}
		obs, err = Observe(context.Background(), Spec{PID: pid, Start: real, Boot: boot})
		if err != nil || obs.State != Running {
			t.Fatalf("this boot: %+v %v", obs, err)
		}
	})
}

// While the launch lock is held the process is Launching, and no read of it
// is made; once it is free, its reads decide.
func TestLaunchLockIsLaunching(t *testing.T) {
	both(t, func(t *testing.T) {
		sleep, err := exec.LookPath("sleep")
		if err != nil {
			t.Skip(err)
		}
		cmd := start(t, exec.Command(sleep, "30"))
		pid := cmd.Process.Pid
		pastExec(t, pid, sleep)
		lock := filepath.Join(t.TempDir(), "x.lock")
		f, err := os.OpenFile(lock, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := fsutil.TryLock(f); err != nil {
			t.Fatal(err)
		}
		spec := Spec{PID: pid, LaunchLock: lock, Image: is("not the image")}
		if obs, err := Observe(context.Background(), spec); err != nil || obs.State != Launching {
			t.Fatalf("lock held: %+v %v", obs, err)
		}
		f.Close()
		if obs, err := Observe(context.Background(), spec); err != nil || obs.State != Mismatch {
			t.Fatalf("lock free: %+v %v", obs, err)
		}
		spec.Image = is(sum(t, sleep))
		if obs, err := Observe(context.Background(), spec); err != nil || obs.State != Running {
			t.Fatalf("lock free: %+v %v", obs, err)
		}
		if err := os.Remove(lock); err != nil {
			t.Fatal(err)
		}
		if obs, err := Observe(context.Background(), spec); err != nil || obs.State != Running {
			t.Fatalf("no lock file: %+v %v", obs, err)
		}
	})
}

// An environment without the expected entries is foreign once the settle
// window has passed; the Exit function is asked only for an exited process.
func TestForeignEnvironmentAndExitStatus(t *testing.T) {
	old := settle
	settle = 50 * time.Millisecond
	t.Cleanup(func() { settle = old })
	both(t, func(t *testing.T) {
		cmd := exec.Command("sleep", "30")
		cmd.Env = []string{"NAME=other"}
		start(t, cmd)
		pid := cmd.Process.Pid
		asked := false
		code := 3
		exit := func(context.Context) (*Exit, error) {
			asked = true
			return &Exit{Code: &code}, nil
		}
		_, err := Observe(context.Background(), Spec{PID: pid, Env: []string{"NAME=this"}, Exit: exit})
		if !errors.Is(err, ErrForeign) || asked {
			t.Fatalf("foreign: %v, exit asked %v", err, asked)
		}
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		obs, err := Observe(context.Background(), Spec{PID: pid, Env: []string{"NAME=this"}, Exit: exit})
		if err != nil || obs.State != Exited || obs.Exit == nil || *obs.Exit.Code != 3 {
			t.Fatalf("exited: %+v %v", obs, err)
		}
	})
}

// Signal goes through the handle to the process it refers to, and reports
// one that has exited.
func TestSignalThroughHandle(t *testing.T) {
	both(t, func(t *testing.T) {
		cmd := start(t, exec.Command("sleep", "30"))
		h, err := Open(cmd.Process.Pid, "")
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		if err := h.Signal(syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()
		if !h.Exited() {
			t.Fatal("not exited after SIGKILL")
		}
		if err := h.Signal(syscall.SIGKILL); !errors.Is(err, ErrGone) {
			t.Fatalf("signal after exit: %v", err)
		}
	})
}

// Under load, processes that are alive are never found exited and
// processes that have exited are never found running, while other
// processes start, exec and exit around them.
func TestObserveUnderChurn(t *testing.T) {
	if testing.Short() {
		t.Skip("starts many processes")
	}
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip(err)
	}
	anyImage := func(string) bool { return true }
	both(t, func(t *testing.T) {
		ctx := context.Background()
		var mu sync.Mutex
		var problems []string
		fail := func(format string, args ...any) {
			mu.Lock()
			problems = append(problems, fmt.Sprintf(format, args...))
			mu.Unlock()
		}
		stop := make(chan struct{})
		var churn, observers sync.WaitGroup
		// Churn: short processes that exec and exit.
		for i := 0; i < 4; i++ {
			churn.Go(func() {
				for {
					select {
					case <-stop:
						return
					default:
					}
					if err := exec.Command("sh", "-c", "exec "+sleep+" 0").Run(); err != nil {
						fail("churn: %v", err)
						return
					}
				}
			})
		}
		for i := 0; i < 8; i++ {
			observers.Go(func() {
				for round := 0; round < 25; round++ {
					c := exec.Command("sh", "-c", "exec "+sleep+" 30")
					if err := c.Start(); err != nil {
						fail("start: %v", err)
						return
					}
					pid := c.Process.Pid
					// Inspected from its fork through its exec: never Exited
					// while it lives.
					for n := 0; n < 20; n++ {
						obs, err := Observe(ctx, Spec{PID: pid, Image: anyImage})
						if err != nil || obs.State != Running {
							fail("live pid %d: %+v %v", pid, obs, err)
						}
					}
					id, err := Identity(pid)
					if err != nil {
						fail("identity of live pid %d: %v", pid, err)
					}
					_ = c.Process.Kill()
					_ = c.Wait()
					obs, err := Observe(ctx, Spec{PID: pid, Start: id, Image: anyImage})
					if err != nil || obs.State != Exited {
						fail("reaped pid %d: %+v %v", pid, obs, err)
					}
				}
			})
		}
		finished := make(chan struct{})
		go func() {
			observers.Wait()
			close(finished)
		}()
		testwait.Closed(t, finished, "the observers to finish")
		close(stop)
		churn.Wait()
		for _, p := range problems {
			t.Error(p)
		}
	})
}

// A live process whose environment lacks the expected entries and whose
// image does not change (a program that rewrote its environment memory) is
// foreign at once, not after the settle window.
func TestForeignWithoutExecEvidenceIsDecidedAtOnce(t *testing.T) {
	both(t, func(t *testing.T) {
		cmd := exec.Command("sleep", "30")
		cmd.Env = []string{"NAME=other"}
		start(t, cmd)
		began := time.Now()
		_, err := Observe(context.Background(), Spec{PID: cmd.Process.Pid, Env: []string{"NAME=this"}})
		if !errors.Is(err, ErrForeign) {
			t.Fatalf("got %v, want ErrForeign", err)
		}
		if d := time.Since(began); d > settle/4 {
			t.Fatalf("took %v with a %v settle window: no exec was in flight", d, settle)
		}
	})
}
