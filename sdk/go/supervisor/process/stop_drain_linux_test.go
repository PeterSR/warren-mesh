package process

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/internal/procobs"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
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

// A program that forks while it is stopped leaves nothing behind: the group
// is frozen before its members are killed. The program forks one short-lived
// leaf at a time, a bounded 1000 of them, and does not end at the stop's
// SIGTERM. The test does not ask how many forks the grace let through, which
// is a matter of scheduling. It looks at the one moment that matters, the
// freeze (the after-freeze seam), and checks every freeze the stop makes: the
// members, every thread of them, are stopped; the first freeze finds the
// program's forking process alive and stopped, so it was still forking at the
// kill and the bound did not end it; and nothing forks across the freeze. That
// the record-logs helper is resumed is the claim of
// TestKillGroupFreezesTheMembersAndResumesTheHelper, not of this test (the
// stop ends the helper at the end anyway). The test binary runs in a capped
// scope (warrentest.Main).
func TestStopEndsAGroupThatKeepsForking(t *testing.T) {
	const grace = 200 * time.Millisecond
	dir := t.TempDir()
	backend, l := launchSelf(t, "fork-loop", "FORK_DIR="+dir)
	record, ok, err := readRecord(backend.base(l))
	if err != nil || !ok || record.HelperPID == 0 {
		t.Fatalf("the record does not name the helper: %+v %v %v", record, ok, err)
	}
	// Whatever happens, the group does not outlive the test.
	t.Cleanup(func() { _ = syscall.Kill(-record.PID, syscall.SIGKILL) })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := os.WriteFile(filepath.Join(dir, "start"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the program to be forking", func() bool { return forkCount(dir) >= 3 })
	// The seam is called once for each freeze: the stop loop's kill and, when
	// the helper outlives it, the orphan sweep after. Each call checks
	// itself, so a later one cannot hide an earlier one's fork.
	calls := 0
	forker := 0
	backend.afterFreeze = func() {
		calls++
		waitGroupStopped(t, record.PID)
		if calls == 1 {
			// The forking process is the leader's child: alive (not a
			// zombie) and frozen.
			pids, _ := procobs.GroupMembers(record.PID)
			for _, pid := range pids {
				if pid != record.PID && pid != record.HelperPID && parentOf(pid) == record.PID {
					if frozen, alive := processFrozen(pid); frozen && alive {
						forker = pid
					}
				}
			}
		}
		frozen := forkCount(dir)
		if frozen >= forkLeaves {
			t.Errorf("freeze %d: %d forks: the bound ended the forking, not the stop", calls, frozen)
		}
		time.Sleep(5 * forkEvery) // testwait:ok forking would show in this long
		if later := forkCount(dir); later != frozen {
			t.Errorf("freeze %d: the group forked %d more while it was frozen", calls, later-frozen)
		}
	}
	t.Cleanup(func() { backend.afterFreeze = nil })
	if err := backend.Stop(ctx, l, grace); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the launch's processes to be gone", func() bool { return len(launchProcesses(l.Nonce)) == 0 })
	if calls == 0 {
		t.Fatal("the group was killed without being frozen")
	}
	if forker == 0 {
		t.Error("the forking process was not alive and frozen at the first freeze: it was not forking then")
	}
}

// parentOf is the parent pid of a process, 0 when it is gone.
func parentOf(pid int) int {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	i := strings.LastIndexByte(string(raw), ')')
	if i < 0 {
		return 0
	}
	f := strings.Fields(string(raw[i+1:]))
	if len(f) < 2 {
		return 0
	}
	n, _ := strconv.Atoi(f[1])
	return n
}

// stoppedState is a state letter of a process that runs no more: stopped by a
// signal (T) or a tracer (t).
func stoppedState(st byte) bool { return st == 'T' || st == 't' }

// vforkWait reports whether a thread sleeps in a vfork-style clone, until its
// child execs or exits: the child is frozen too, so the thread cannot run on,
// and it shows as D (Go starts every program that way). Any other D (a write
// on a lock, say) ends by itself, so it is waited out. The syscall file reads
// "nr arg0 ..." with the number in decimal and the arguments in hex. The
// numbers are the ones of the architectures named; on any other nothing is
// recognised, so the wait is longer and never wrong.
func vforkWait(pid int, task string) bool {
	raw, _ := os.ReadFile(fmt.Sprintf("/proc/%d/task/%s/syscall", pid, task))
	f := strings.Fields(string(raw))
	if len(f) < 2 {
		return false
	}
	nr, _ := strconv.ParseUint(f[0], 10, 64)
	flags, _ := strconv.ParseUint(f[1], 0, 64)
	const cloneVfork = 0x4000
	var vfork, clone uint64
	switch runtime.GOARCH {
	case "amd64":
		vfork, clone = 58, 56
	case "arm64", "riscv64", "loong64":
		clone = 220
	default:
		return false
	}
	switch nr {
	case 435: // clone3, on every architecture
		return true
	case vfork:
		return vfork != 0
	case clone:
		return flags&cloneVfork != 0
	}
	return false
}

// processFrozen reports, for a process, whether it is alive (some thread is
// not a zombie) and whether it is frozen: every one of its threads is stopped,
// a zombie, or asleep in a vfork wait. A process that is gone is frozen and
// not alive. The main thread alone is not enough: a thread can still be
// finishing a write when the main one has stopped, and the main one can be in
// a vfork wait while the freeze lands.
func processFrozen(pid int) (frozen, alive bool) {
	tasks, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	if err != nil {
		return true, false
	}
	frozen = true
	for _, task := range tasks {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%s/stat", pid, task.Name()))
		if err != nil {
			continue
		}
		i := strings.LastIndexByte(string(raw), ')')
		if i < 0 || i+2 >= len(raw) {
			continue
		}
		st := raw[i+2]
		if st != 'Z' {
			alive = true
		}
		if !stoppedState(st) && st != 'Z' && !(st == 'D' && vforkWait(pid, task.Name())) {
			frozen = false
		}
	}
	return frozen, alive
}

// waitGroupStopped waits until every member of the group is frozen (see
// processFrozen).
func waitGroupStopped(t *testing.T, pgid int) {
	t.Helper()
	testwait.For(t, "the group's members to be stopped", func() bool {
		pids, err := procobs.GroupMembers(pgid)
		if err != nil {
			return false
		}
		for _, pid := range pids {
			if frozen, _ := processFrozen(pid); !frozen {
				return false
			}
		}
		return true
	})
}

// forkLines are the lines of the fork-loop program's log: a start time for
// each leaf, and "term" where the group's leader took up SIGTERM.
func forkLines(dir string) []string {
	raw, _ := os.ReadFile(filepath.Join(dir, "forks"))
	return strings.Fields(string(raw))
}

// forkCount is how many leaves the fork-loop program has started so far.
func forkCount(dir string) int {
	n := 0
	for _, f := range forkLines(dir) {
		if f != "term" {
			n++
		}
	}
	return n
}

// The freeze is what ends a program that is still forking after the grace:
// once killGroup has frozen the group, nothing forks until the kill. The
// grace is waited out here, with the program forking all the while, and the
// forks counted across the freeze.
func TestKillGroupFreezesAGroupThatIsStillForking(t *testing.T) {
	dir := t.TempDir()
	backend, l := launchSelf(t, "fork-loop", "FORK_DIR="+dir)
	record, ok, err := readRecord(backend.base(l))
	if err != nil || !ok || record.HelperPID == 0 {
		t.Fatalf("the record does not name the helper: %+v %v %v", record, ok, err)
	}
	t.Cleanup(func() { _ = syscall.Kill(-record.PID, syscall.SIGKILL) })
	if err := os.WriteFile(filepath.Join(dir, "start"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// Past a grace of 200 ms the program is still forking.
	testwait.For(t, "forking to go on past the grace", func() bool { return forkCount(dir) >= 200/20 })
	before := forkCount(dir)
	if before >= forkLeaves {
		t.Fatalf("the program had finished forking (%d) before the kill", before)
	}
	var frozen, later int
	err = killGroup(record, func() {
		// A member takes up the stop a moment after the signal.
		waitGroupStopped(t, record.PID)
		frozen = forkCount(dir)
		time.Sleep(5 * forkEvery) // testwait:ok forking would show in this long
		later = forkCount(dir)
	})
	if err != nil {
		t.Fatal(err)
	}
	if later != frozen {
		t.Errorf("the group forked %d more while it was frozen", later-frozen)
	}
	if frozen >= forkLeaves {
		t.Errorf("%d forks at the freeze: the program had finished", frozen)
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
