package process

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func shBinary(t *testing.T) supervisor.Binary {
	t.Helper()
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	bin, err := testBinary(sh)
	if err != nil {
		t.Fatal(err)
	}
	return bin
}

func shLaunch(bin supervisor.Binary, state, script string) supervisor.Launch {
	return supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		Args: []string{"-c", script}, Log: filepath.Join(state, "logs", "app.log")}
}

// The supervisor that started a launch reaps it (cmd.Wait) before it writes
// the exit status. Before, an Inspect between the two found the process
// gone with no status, and the supervisor recorded an unknown signal: a
// restart: on-failure program that exited 0 was restarted as failed. Now
// Inspect waits for the status: it never reports that exit without it.
func TestCleanExitIsNeverReportedWithoutItsStatus(t *testing.T) {
	bin := shBinary(t)
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state})
	reaped, release := make(chan struct{}), make(chan struct{})
	exitRecorded = func() {
		close(reaped)
		<-release
	}
	t.Cleanup(func() { exitRecorded = nil })
	l := shLaunch(bin, state, "exit 0")
	if err := backend.Start(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, reaped, "the launch to be reaped")
	// Reaped, its status not yet written: Inspect waits for it, here until
	// its context ends.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	p, err := backend.Inspect(ctx, l)
	cancel()
	if err == nil && !p.Running && p.Exit == nil {
		t.Fatalf("a reaped launch reported exited with no status: %+v", p)
	}
	if err == nil {
		t.Fatalf("inspect before the status was written: %+v", p)
	}
	close(release)
	p, err = backend.Inspect(context.Background(), l)
	if err != nil || p.Running || p.Exit == nil || p.Exit.Code == nil || *p.Exit.Code != 0 {
		t.Fatalf("inspect: %+v %v", p, err)
	}
	if err := backend.Stop(context.Background(), l, 0); err != nil {
		t.Fatal(err)
	}
}

// A program whose main thread ends while its other threads run is running.
// Before, its zombie main thread made Inspect take it for an exec in
// progress for two seconds and then for exited, and the supervisor counted
// an exit and could start another copy while it still ran.
func TestProgramWithoutMainThreadIsRunning(t *testing.T) {
	backend, l := launchSelf(t, "main-thread-exit")
	ctx := context.Background()
	p, err := backend.Inspect(ctx, l)
	if err != nil || !p.Running {
		t.Fatalf("inspect: %+v %v", p, err)
	}
	testwait.For(t, "the main thread to be a zombie", func() bool {
		raw, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p.PID))
		f := strings.Fields(string(raw[strings.LastIndexByte(string(raw), ')')+1:]))
		return len(f) > 0 && f[0] == "Z"
	})
	if p, err := backend.Inspect(ctx, l); err != nil || !p.Running {
		t.Fatalf("inspect with the main thread gone: %+v %v", p, err)
	}
	if err := backend.Stop(ctx, l, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(p.PID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("pid %d still runs after stop: %v", p.PID, err)
	}
}

// A record an earlier version wrote has no boot id: the launch's
// environment then proves the process is the launch's, as before.
func TestRecordWithoutBootID(t *testing.T) {
	bin := shBinary(t)
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state}).(*execBackend)
	ctx := context.Background()
	l := shLaunch(bin, state, "sleep 30; exit 0")
	if err := backend.Start(ctx, l); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Stop(context.Background(), l, 0) })
	base := backend.base(l)
	testwait.For(t, "the helper to have exec'd the program", func() bool {
		f, err := os.Open(base + ".lock")
		if err != nil {
			return false
		}
		defer f.Close()
		return fsutil.TryLock(f) == nil
	})
	record, ok, err := readRecord(base)
	if err != nil || !ok || record.BootID == "" {
		t.Fatalf("record %+v %v %v", record, ok, err)
	}
	record.BootID = ""
	raw, _ := json.Marshal(record)
	if err := os.WriteFile(base+".pid", raw, 0o600); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the program's environment to be judged", func() bool {
		p, err := backend.Inspect(ctx, l)
		return err == nil && p.Running
	})
	other := l
	other.Mesh = "beta"
	if _, err := backend.Inspect(ctx, other); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("another mesh's launch: %v", err)
	}
}

// Many short launches, inspected concurrently while they start (the helper
// execs from whichever thread Go runs it on), run and exit: a running one is
// never found gone, an exited one always comes with its own status, and no
// inspection fails.
func TestInspectLaunchesUnderChurn(t *testing.T) {
	if testing.Short() {
		t.Skip("starts many processes")
	}
	bin := shBinary(t)
	state := t.TempDir()
	backend := New(supervisor.Seed{StateDir: state})
	ctx := context.Background()
	var mu sync.Mutex
	var problems []string
	fail := func(format string, args ...any) {
		mu.Lock()
		problems = append(problems, fmt.Sprintf(format, args...))
		mu.Unlock()
	}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Go(func() {
			for i := 0; i < 8; i++ {
				code := (w + i) % 3
				script := fmt.Sprintf("exit %d", code)
				long := i%2 == 1
				if long {
					script = "sleep 30; exit 0"
				}
				l := shLaunch(bin, state, script)
				l.Instance = fmt.Sprintf("w%di%d", w, i)
				if err := backend.Start(ctx, l); err != nil {
					fail("start: %v", err)
					return
				}
				if long {
					// Inspected from right after Start, through the helper's
					// exec: running every time.
					for n := 0; n < 40; n++ {
						p, err := backend.Inspect(ctx, l)
						if err != nil || !p.Running {
							fail("%s inspection %d: %+v %v", l.Instance, n, p, err)
							break
						}
					}
				} else {
					for {
						p, err := backend.Inspect(ctx, l)
						if err != nil {
							fail("%s: %v", l.Instance, err)
							break
						}
						if p.Running {
							continue
						}
						if p.Exit == nil || p.Exit.Code == nil || *p.Exit.Code != code {
							fail("%s exited with %+v, want code %d", l.Instance, p.Exit, code)
						}
						break
					}
				}
				if err := backend.Stop(ctx, l, 0); err != nil {
					fail("stop %s: %v", l.Instance, err)
				}
			}
		})
	}
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	testwait.Closed(t, finished, "the launches to finish")
	for _, p := range problems {
		t.Error(p)
	}
	if entries, err := os.ReadDir(filepath.Join(state, "exec-launches")); err != nil || len(entries) != 0 {
		t.Fatalf("records remain: %v %v", entries, err)
	}
}
