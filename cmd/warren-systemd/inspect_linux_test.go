package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// fakeUnit stands in for systemd's report of one unit: its main pid, or
// once exited, how the main process ended.
type fakeUnit struct {
	mu     sync.Mutex
	unit   string
	pid    int
	code   string // ExecMainCode once the main pid is 0
	status string
	// pidShows, when positive, is how many more shows report pid before the
	// unit reports its exit.
	pidShows int
	shows    int
}

func (f *fakeUnit) install(t *testing.T) {
	t.Helper()
	old := ctl
	ctl = func(ctx context.Context, args ...string) ([]byte, error) {
		if len(args) == 0 || args[0] != "show" || args[len(args)-1] != f.unit {
			return nil, fmt.Errorf("unexpected systemctl %v", args)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.shows++
		pid := f.pid
		if f.pidShows > 0 {
			if f.pidShows--; f.pidShows == 0 {
				f.pid = 0
			}
		}
		code, status := "0", "0"
		if pid == 0 {
			code, status = f.code, f.status
		}
		return fmt.Appendf(nil, "Id=%s\nLoadState=loaded\nMainPID=%d\nActiveState=active\nExecMainCode=%s\nExecMainStatus=%s\nExecMainStartTimestamp=Thu 2026-12-03 10:00:00 UTC\n",
			f.unit, pid, code, status), nil
	}
	t.Cleanup(func() { ctl = old })
}

func shLaunch(t *testing.T) (supervisor.Launch, string) {
	t.Helper()
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip(err)
	}
	sh, _ = filepath.EvalSymlinks(sh)
	sum, err := supervisor.HashFile(sh)
	if err != nil {
		t.Fatal(err)
	}
	return supervisor.Launch{Binary: supervisor.Binary{Path: sh, SHA256: sum}, Mesh: "m", Program: "app", Instance: "i1",
		Nonce: supervisor.Nonce()}, sh
}

// pastExec waits until the child pid runs path.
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
}

// startAs runs sh with the environment of launch l (or another launch's) as
// a unit's main process would have it.
func startAs(t *testing.T, sh string, l supervisor.Launch, script string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(sh, "-c", script)
	for k, v := range l.Environment() {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd
}

// The unit's main pid is judged by the SDK's observation: the launch's own
// process running its binary is running.
func TestInspectJudgesTheMainPID(t *testing.T) {
	l, sh := shLaunch(t)
	cmd := startAs(t, sh, l, "sleep 30; exit 0")
	f := &fakeUnit{unit: unit(l), pid: cmd.Process.Pid}
	f.install(t)
	p, err := backend{}.Inspect(context.Background(), l)
	if err != nil || !p.Running || p.PID != cmd.Process.Pid || p.Since.IsZero() {
		t.Fatalf("inspect: %+v %v", p, err)
	}
}

// A main process that has exited while systemd still reports its pid is
// reported with the status systemd then records, never without one.
func TestInspectWaitsForTheExitStatus(t *testing.T) {
	l, sh := shLaunch(t)
	cmd := startAs(t, sh, l, "exit 0")
	_ = cmd.Wait()
	f := &fakeUnit{unit: unit(l), pid: cmd.Process.Pid, pidShows: 3, code: "1", status: "0"}
	f.install(t)
	p, err := backend{}.Inspect(context.Background(), l)
	if err != nil || p.Running || p.Exit == nil || p.Exit.Code == nil || *p.Exit.Code != 0 {
		t.Fatalf("inspect: %+v %v", p, err)
	}
}

// A pid systemd reported for the unit that, by the time it is read, is
// another process's (the main process ended and its pid was taken) is not
// a mismatch of the launch: systemd is asked again and reports the exit.
// Before, this was "unit launch identity mismatch". The process is told by
// its image, not its environment, which a program may rewrite.
func TestInspectAsksAgainWhenThePIDIsAnotherProcess(t *testing.T) {
	l, _ := shLaunch(t)
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip(err)
	}
	cmd := exec.Command(sleep, "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	// Start can return while the child still runs this test's image, which
	// the backend accepts as its own launch helper before the exec.
	pastExec(t, cmd.Process.Pid, sleep)
	f := &fakeUnit{unit: unit(l), pid: cmd.Process.Pid, pidShows: 1, code: "2", status: "KILL"}
	f.install(t)
	p, err := backend{}.Inspect(context.Background(), l)
	if err != nil || p.Running || p.Exit == nil || p.Exit.Signal != "KILL" {
		t.Fatalf("inspect: %+v %v", p, err)
	}
	// Reported for the unit for good, it is the error it is.
	f.mu.Lock()
	f.pid, f.pidShows = cmd.Process.Pid, 0
	f.mu.Unlock()
	if _, err := (backend{}).Inspect(context.Background(), l); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("a foreign main process: %v", err)
	}
}

// A main process that rewrote its environment memory (as postgres and nginx
// do) is the unit's all the same, and is judged at once.
func TestInspectIgnoresTheEnvironment(t *testing.T) {
	l, sh := shLaunch(t)
	cmd := exec.Command(sh, "-c", "sleep 30; exit 0")
	cmd.Env = []string{"NOTHING=here"}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	f := &fakeUnit{unit: unit(l), pid: cmd.Process.Pid}
	f.install(t)
	p, err := backend{}.Inspect(context.Background(), l)
	if err != nil || !p.Running {
		t.Fatalf("inspect: %+v %v", p, err)
	}
}

func (f *fakeUnit) showCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.shows
}

// A main process Inspect found running is observed through its handle
// afterwards, without a systemctl per look: the supervisor inspects every
// launch several times a second. Once it exits, systemd is asked again and
// its status is reported.
func TestInspectRemembersARunningMainProcess(t *testing.T) {
	l, sh := shLaunch(t)
	cmd := startAs(t, sh, l, "sleep 30; exit 0")
	pastExec(t, cmd.Process.Pid, sh)
	f := &fakeUnit{unit: unit(l), pid: cmd.Process.Pid, code: "2", status: "KILL"}
	f.install(t)
	b := backend{live: newLiveUnits()}
	ctx := context.Background()
	first, err := b.Inspect(ctx, l)
	if err != nil || !first.Running {
		t.Fatalf("inspect: %+v %v", first, err)
	}
	shows := f.showCount()
	for range 20 {
		p, err := b.Inspect(ctx, l)
		if err != nil || !p.Running || p.PID != cmd.Process.Pid || !p.Since.Equal(first.Since) {
			t.Fatalf("remembered inspect: %+v %v", p, err)
		}
	}
	if n := f.showCount(); n != shows {
		t.Fatalf("%d systemctl shows for 20 inspects of a running unit", n-shows)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	f.mu.Lock()
	f.pid = 0
	f.mu.Unlock()
	p, err := b.Inspect(ctx, l)
	if err != nil || p.Running || p.Exit == nil || p.Exit.Signal != "KILL" {
		t.Fatalf("inspect after the exit: %+v %v", p, err)
	}
	if f.showCount() == shows {
		t.Fatal("the exit was reported without asking systemd")
	}
	b.live.mu.Lock()
	n := len(b.live.units)
	b.live.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d units still remembered after the exit", n)
	}
}
