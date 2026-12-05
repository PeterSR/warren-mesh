package process

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/procobs"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

// A program that writes a burst when it is asked to stop and ignores the
// rest is killed at the grace deadline, and every line it wrote is in the
// log: the record-logs helper is not killed with it, but given time to
// reach the end of the pipe. The helper is held stopped past the deadline,
// so it has read none of the burst when the writers die.
func TestStopRecordsTheBurstWrittenBeforeTheKill(t *testing.T) {
	backend, l := launchSelf(t, "burst-on-term")
	record, ok, err := readRecord(backend.base(l))
	if err != nil || !ok || record.HelperPID == 0 || record.HelperIdentity == "" {
		t.Fatalf("the record does not name the helper: %+v %v %v", record, ok, err)
	}
	if err := syscall.Kill(record.HelperPID, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	// Resumed after the deadline, inside the drain.
	resume := time.AfterFunc(600*time.Millisecond, func() { _ = syscall.Kill(record.HelperPID, syscall.SIGCONT) })
	defer resume.Stop()
	t.Cleanup(func() { _ = syscall.Kill(record.HelperPID, syscall.SIGCONT) })
	if err := backend.Stop(context.Background(), l, 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(l.Log)
	for i := 0; i < 100; i++ {
		if want := fmt.Sprintf("burst-%03d", i); !strings.Contains(string(raw), want) {
			t.Fatalf("%s is not in the log", want)
		}
	}
	testwait.For(t, "the launch's processes to be gone", func() bool { return len(launchProcesses(l.Nonce)) == 0 })
}

// A remembered process that cannot be signalled is dropped once, with a
// note, and a stop does not wait for it.
func TestTrackerDropsAMemberItCannotSignal(t *testing.T) {
	if err := syscall.Kill(1, 0); err != syscall.EPERM {
		t.Skipf("pid 1 can be signalled by this user (%v)", err)
	}
	h, err := procobs.Open(1, "")
	if err != nil {
		t.Skip(err)
	}
	var notes []string
	tr := newTracker(filepath.Join(t.TempDir(), "none"), func(format string, args ...any) {
		notes = append(notes, fmt.Sprintf(format, args...))
	})
	defer tr.close()
	tr.members[1] = h
	if !tr.alive() {
		t.Fatal("pid 1 is not alive")
	}
	tr.signal(syscall.Signal(0), false)
	tr.signal(syscall.Signal(0), false)
	if tr.alive() || len(tr.members) != 0 {
		t.Errorf("the member stays: %v", tr.members)
	}
	if len(notes) != 1 {
		t.Errorf("notes: %q, want one", notes)
	}
}

// A child that left the launch's session and forks after the program is
// gone is found through the child.
func TestTrackerFindsDescendantsOfAMember(t *testing.T) {
	backend, l, pidFile := launchWithChildEnv(t, "setsid-child", "spawner")
	child := childPID(t, pidFile)
	tr := newTracker(backend.base(l), nil)
	defer tr.close()
	tr.scan()
	if tr.members[child] == nil {
		t.Fatalf("the child %d is not tracked: %v", child, tr.members)
	}
	// The program ends, the child is reparented, and forks.
	record, _, _ := readRecord(backend.base(l))
	if err := syscall.Kill(record.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the program to end", func() bool { return !running(record.PID) })
	grand := filepath.Join(filepath.Dir(pidFile), "grand.pid")
	if err := os.WriteFile(filepath.Join(filepath.Dir(pidFile), "trigger"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var g int
	testwait.For(t, "the grandchild to start", func() bool {
		raw, err := os.ReadFile(grand)
		_, e := fmt.Sscan(string(raw), &g)
		return err == nil && e == nil && g > 0
	})
	t.Cleanup(func() {
		_ = syscall.Kill(g, syscall.SIGKILL)
		_ = syscall.Kill(child, syscall.SIGKILL)
	})
	tr.scan()
	if tr.members[g] == nil {
		t.Errorf("the grandchild %d is not tracked: %v", g, tr.members)
	}
}

// A program that forks while it is stopped leaves nothing behind, and the
// record-logs helper is not left stopped: the group is frozen before its
// members are killed. The program forks a fixed few generations (see
// forkGenerations), so it cannot run away; run this package only under
// `systemd-run --user --scope -p MemoryMax=2G -p TasksMax=512 --`.
func TestStopEndsAGroupThatKeepsForking(t *testing.T) {
	backend, l := launchSelf(t, "fork-loop")
	record, ok, err := readRecord(backend.base(l))
	if err != nil || !ok || record.HelperPID == 0 {
		t.Fatalf("the record does not name the helper: %+v %v %v", record, ok, err)
	}
	// Whatever happens, the group does not outlive the test.
	t.Cleanup(func() { _ = syscall.Kill(-record.PID, syscall.SIGKILL) })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := backend.Stop(ctx, l, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the launch's processes to be gone", func() bool { return len(launchProcesses(l.Nonce)) == 0 })
}

// A stop that is cancelled while it waits for the helper still ends the
// helper: it is not left running with nobody to kill it.
func TestDrainHelperKillsTheHelperWhenCancelled(t *testing.T) {
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	reaped := make(chan struct{})
	go func() { _ = cmd.Wait(); close(reaped) }()
	id, err := procobs.Identity(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	record := processRecord{HelperPID: cmd.Process.Pid, HelperIdentity: id}
	if err := drainHelper(ctx, record); err == nil {
		t.Error("a cancelled drain reported no error")
	}
	testwait.For(t, "the helper to be gone", func() bool {
		select {
		case <-reaped:
			return true
		default:
			return false
		}
	})
}

// procState returns the state letter from /proc/<pid>/stat, or 0 when the
// process is gone.
func procState(pid int) byte {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	i := strings.LastIndexByte(string(raw), ')')
	if i < 0 || i+2 >= len(raw) {
		return 0
	}
	return raw[i+2]
}

// killGroup freezes the whole group before it kills the members, and the
// helper goes on afterwards. A synthetic group of a helper and three members
// (four processes in all) stands for the launch.
func TestKillGroupFreezesTheMembersAndResumesTheHelper(t *testing.T) {
	start := func(pgid int) (*exec.Cmd, chan struct{}) {
		cmd := exec.Command("sleep", "60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: pgid}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		reaped := make(chan struct{})
		go func() { _ = cmd.Wait(); close(reaped) }()
		return cmd, reaped
	}
	helper, _ := start(0)
	pgid := helper.Process.Pid
	var members []*exec.Cmd
	var reaped []chan struct{}
	for range 3 {
		m, r := start(pgid)
		members = append(members, m)
		reaped = append(reaped, r)
	}
	id, err := procobs.Identity(pgid)
	if err != nil {
		t.Fatal(err)
	}
	record := processRecord{PID: pgid, HelperPID: pgid, HelperIdentity: id}
	called := false
	err = killGroup(record, func() {
		called = true
		for _, m := range members {
			// The stop is taken up by the process a moment after the signal.
			pid := m.Process.Pid
			testwait.For(t, fmt.Sprintf("member %d to be stopped", pid), func() bool { return procState(pid) == 'T' })
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if !called {
		t.Fatal("afterFreeze was not called")
	}
	for _, r := range reaped {
		testwait.For(t, "a member to be gone", func() bool {
			select {
			case <-r:
				return true
			default:
				return false
			}
		})
	}
	testwait.For(t, "the helper to be resumed", func() bool {
		s := procState(pgid)
		return s == 'S' || s == 'R'
	})
}
