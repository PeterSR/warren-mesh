package process

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/warrentest"
)

// launchWithChild launches this test executable as a program in mode, which
// starts a child in childMode that has cleared its environment.
func launchWithChild(t *testing.T, mode, childMode string) (*execBackend, supervisor.Launch, string) {
	t.Helper()
	return launchWithChildEnv(t, mode, childMode)
}

// launchWithChildEnv is launchWithChild; the child also gets the paths of a
// trigger file and of a grandchild's pid file, in the state directory.
func launchWithChildEnv(t *testing.T, mode, childMode string) (*execBackend, supervisor.Launch, string) {
	t.Helper()
	exe, env := warrentest.Self(mode)
	bin, err := testBinary(exe)
	if err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	pidFile := filepath.Join(state, "child.pid")
	maps.Copy(env, map[string]string{"CHILD_MODE": childMode, "CHILD_PIDFILE": pidFile,
		"TRIGGER": filepath.Join(state, "trigger"), "GRANDCHILD_PIDFILE": filepath.Join(state, "grand.pid")})
	backend := New(supervisor.Seed{StateDir: state}).(*execBackend)
	l := supervisor.Launch{Binary: bin, Mesh: "alpha", Program: "app", Instance: "i1", Nonce: supervisor.Nonce(),
		Env: env, Log: filepath.Join(state, "logs", "app", "i1.log")}
	if err := backend.Start(context.Background(), l); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Stop(context.Background(), l, 0) })
	testwait.For(t, "the child to log", func() bool {
		raw, _ := os.ReadFile(l.Log)
		_, err := os.Stat(pidFile)
		return strings.Contains(string(raw), "tick") && err == nil
	})
	return backend, l, pidFile
}

// running reports whether pid is a live process (a zombie awaiting its
// reaper is not).
func running(pid int) bool {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	state := strings.Fields(string(raw[strings.LastIndexByte(string(raw), ')')+1:]))
	return len(state) > 0 && state[0] != "Z" && state[0] != "X"
}

// launchProcesses are the live processes that carry the launch's marker, or
// the record-logs helper's own.
func launchProcesses(nonce string) []int {
	var out []int
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || !running(pid) {
			continue
		}
		env, _ := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
		e := "\x00" + string(env)
		if strings.Contains(e, "\x00WARREN_LAUNCH="+nonce+"\x00") || strings.Contains(e, "\x00"+helperEnvName+"="+helperMarker(nonce)+"\x00") {
			out = append(out, pid)
		}
	}
	return out
}

func childPID(t *testing.T, pidFile string) int {
	t.Helper()
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func requireNoneLeft(t *testing.T, l supervisor.Launch, child int) {
	t.Helper()
	// A killed process is gone as soon as Stop returns, but a SIGTERM'd
	// one may still be a moment from its reaper.
	testwait.For(t, "the launch's processes to be gone", func() bool {
		return !running(child) && len(launchProcesses(l.Nonce)) == 0
	})
}

// A program's child that left the launch's session and cleared its
// environment holds the log pipe open. Stop still ends it with the program,
// and the record-logs helper ends with the pipe.
func TestStopEndsDescendantInNewSession(t *testing.T) {
	backend, l, pidFile := launchWithChild(t, "setsid-child", "ends-on-term")
	child := childPID(t, pidFile)
	begin := time.Now()
	if err := backend.Stop(context.Background(), l, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took > 2500*time.Millisecond {
		t.Errorf("stop took %v: the child was not asked to end", took)
	}
	requireNoneLeft(t, l, child)
}

// A child that ignores SIGTERM in a new session is killed once the grace is
// over, the helper with it.
func TestStopKillsDescendantIgnoringTerm(t *testing.T) {
	backend, l, pidFile := launchWithChild(t, "setsid-child", "ignores-term")
	child := childPID(t, pidFile)
	if err := backend.Stop(context.Background(), l, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	requireNoneLeft(t, l, child)
}

// When the program has already exited and left a child in its group that
// ignores SIGTERM and holds the log pipe, Stop ends the group, the helper
// included, after the grace.
func TestStopKillsOrphanedGroupWithoutEnvironment(t *testing.T) {
	backend, l, pidFile := launchWithChild(t, "group-child", "ignores-term")
	child := childPID(t, pidFile)
	testwait.For(t, "the program to exit", func() bool {
		p, err := backend.Inspect(context.Background(), l)
		return err == nil && !p.Running
	})
	if !running(child) {
		t.Fatal("the child ended with the program")
	}
	if err := backend.Stop(context.Background(), l, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	requireNoneLeft(t, l, child)
}
