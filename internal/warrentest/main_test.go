package warrentest

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// noSuite is a test pattern that matches nothing. Every bare child these
// tests start gets it, so a guard that fails runs no tests in the child: it
// exits 0 instead of exit 5 and starts nothing else. The fork-bomb shape,
// made harmless.
const noSuite = "-test.run=^$"

const dispatchedCode = 77

func init() {
	RegisterHelper("exit-code", func() int {
		n, _ := strconv.Atoi(os.Getenv("WARREN_TEST_EXIT_CODE"))
		return n
	})
	RegisterHelper("bare-child", bareChild)
	RegisterHelper("inherit-child", func() int {
		// Its own mode is gone from the environment, its name is not.
		if os.Getenv(envHelper) != "" || HelperName() != "inherit-child" {
			return 98
		}
		cmd := exec.Command(selfPath(), noSuite)
		cmd.Env = os.Environ()
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return exitCode(cmd.Run())
	})
}

func TestMain(m *testing.M) {
	Main(m, Dispatch(func() (bool, int) {
		if len(os.Args) > 1 && os.Args[1] == "dispatched" {
			return true, dispatchedCode
		}
		return false, 0
	}))
}

// bareChild is a helper that starts the test binary again with a rebuilt,
// empty environment and no mode, and exits with its code.
func bareChild() int {
	cmd := exec.Command(selfPath(), noSuite)
	cmd.Env = []string{}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return exitCode(cmd.Run())
}

func exitCode(err error) int {
	var ee *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &ee):
		return ee.ExitCode()
	}
	return 99
}

func run(t *testing.T, cmd *exec.Cmd) (int, string) {
	t.Helper()
	out, err := cmd.CombinedOutput()
	if err != nil && !errors.As(err, new(*exec.ExitError)) {
		t.Fatal(err)
	}
	return exitCode(err), string(out)
}

// A helper that starts the binary again with no mode, and an environment of
// its own, is refused: its parent runs the same executable.
func TestBareChildOfAHelperIsRefused(t *testing.T) {
	code, out := run(t, Command(t, "bare-child"))
	if code != exitNoMode {
		t.Fatalf("exit %d, want %d: %s", code, exitNoMode, out)
	}
	if !strings.Contains(out, "has no mode") {
		t.Errorf("no reason given: %s", out)
	}
}

// The inherited root alone refuses a child whose parent is not the test
// binary: the child was reparented, or its parent is a shell.
func TestChildWithTheInheritedRootIsRefused(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil || runtime.GOOS == "windows" {
		t.Skip("needs a POSIX sh", err)
	}
	// Through a shell that does not exec its command (the trailing ":"), so
	// the child's parent is the shell and only the root can refuse it.
	cmd := exec.Command(sh, "-c", `"$0" `+noSuite+`; r=$?; :; exit $r`, selfPath())
	cmd.Env = append(os.Environ(), envRoot+"=1:"+selfPath())
	if code, out := run(t, cmd); code != exitNoMode {
		t.Fatalf("exit %d, want %d: %s", code, exitNoMode, out)
	}
}

// Dispatch runs before the guard: a product child that carries no helper
// name, started with an empty environment by a test binary, is not refused.
func TestDispatchRunsBeforeTheGuard(t *testing.T) {
	cmd := exec.Command(selfPath(), "dispatched", noSuite)
	cmd.Env = []string{}
	if code, out := run(t, cmd); code != dispatchedCode {
		t.Fatalf("exit %d, want %d: %s", code, dispatchedCode, out)
	}
}

func TestHelperExitsWithItsResult(t *testing.T) {
	cmd := Command(t, "exit-code")
	cmd.Env = append(cmd.Env, "WARREN_TEST_EXIT_CODE=42")
	if code, out := run(t, cmd); code != 42 {
		t.Fatalf("exit %d, want 42: %s", code, out)
	}
}

func TestUnknownHelperAndDepth(t *testing.T) {
	unknown := Command(t, "no-such-helper")
	if code, out := run(t, unknown); code != exitUnknownHelper {
		t.Errorf("unknown helper: exit %d, want %d: %s", code, exitUnknownHelper, out)
	}
	// Depth 4 asks for a helper at depth 5.
	deep := Command(t, "exit-code")
	deep.Env = append(deep.Env, envDepth+"="+strconv.Itoa(maxDepth+1))
	if code, out := run(t, deep); code != exitTooDeep {
		t.Errorf("depth %d: exit %d, want %d: %s", maxDepth+1, code, exitTooDeep, out)
	}
	// The deepest allowed helper runs.
	last := Command(t, "exit-code")
	last.Env = append(last.Env, envDepth+"="+strconv.Itoa(maxDepth))
	if code, out := run(t, last); code != 0 {
		t.Errorf("depth %d: exit %d: %s", maxDepth, code, out)
	}
}

// Self deepens by one generation and carries the root.
func TestSelfCarriesDepthAndRoot(t *testing.T) {
	path, env := Self("x")
	if path != selfPath() || env[envHelper] != "x" || env[envDepth] != strconv.Itoa(depth()+1) {
		t.Errorf("Self = %q %v", path, env)
	}
	if env[envRoot] != os.Getenv(envRoot) || env[envRoot] == "" {
		t.Errorf("root = %q, want %q", env[envRoot], os.Getenv(envRoot))
	}
}

// The root names its own pid and executable, and is not a runaway for it.
func TestRootIsNotARunaway(t *testing.T) {
	if depth() != 0 || os.Getenv(envHelper) != "" {
		t.Skip("not the root")
	}
	want := strconv.Itoa(os.Getpid()) + ":" + selfPath()
	if got := os.Getenv(envRoot); got != want {
		t.Fatalf("%s = %q, want %q", envRoot, got, want)
	}
	if runaway(want, os.Getpid(), selfPath()) {
		t.Error("the root is a runaway of itself")
	}
}

func TestRunaway(t *testing.T) {
	self := selfPath()
	tests := []struct {
		name string
		root string
		pid  int
		want bool
	}{
		{"no root", "", 10, false},
		{"malformed root", "garbage", 10, false},
		{"bad pid", "x:" + self, 10, false},
		{"the root after its own re-exec", "10:" + self, 10, false},
		{"another pid, this executable", "11:" + self, 10, true},
		{"another executable", "11:/no/such/other-test-binary", 10, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := runaway(tt.root, tt.pid, self); got != tt.want {
				t.Errorf("runaway(%q, %d) = %v, want %v", tt.root, tt.pid, got, tt.want)
			}
		})
	}
}

// A fuzz worker, which go test starts from the test binary, is not refused.
func TestFuzzWorkerIsNotRefused(t *testing.T) {
	cmd := exec.Command(selfPath(), "-test.fuzzworker", noSuite)
	cmd.Env = append(os.Environ(), envRoot+"=1:"+selfPath())
	if code, out := run(t, cmd); code != 0 {
		t.Fatalf("exit %d, want 0: %s", code, out)
	}
}

// A symlink and a hardlink to the test binary, under another path, are the
// same executable.
func TestSameExeSeesSymlinksAndHardlinks(t *testing.T) {
	self := selfPath()
	dir := t.TempDir()
	sym := filepath.Join(dir, "sym")
	if err := os.Symlink(self, sym); err != nil {
		t.Skip(err)
	}
	if !sameExe(sym, self) {
		t.Error("a symlink is not recognised")
	}
	hard := filepath.Join(dir, "hard")
	if err := os.Link(self, hard); err != nil {
		t.Skip(err)
	}
	if !sameExe(hard, self) {
		t.Error("a hardlink is not recognised")
	}
	if !runaway("11:"+hard, 10, self) || !runaway("11:"+sym, 10, self) {
		t.Error("a root named through a link is not a runaway")
	}
	if sameExe(filepath.Join(dir, "missing"), self) {
		t.Error("a missing path is recognised")
	}
}

// A helper that starts the binary again with the environment it was given,
// not Self's, starts a child with no mode: the helper's mode is not
// inherited, so the child is refused instead of running the helper again.
func TestHelperModeIsNotInherited(t *testing.T) {
	code, out := run(t, Command(t, "inherit-child"))
	if code != exitNoMode {
		t.Fatalf("exit %d, want %d: %s", code, exitNoMode, out)
	}
}

// Self refuses to run before Main has: such a package has no guard.
func TestSelfPanicsWithoutMain(t *testing.T) {
	// It changes a global: this test must not be parallel.
	t.Cleanup(func() { mainRan.Store(true) })
	mainRan.Store(false)
	defer func() {
		if r := recover(); r == nil || !strings.Contains(r.(string), "TestMain") {
			t.Errorf("recovered %v", r)
		}
	}()
	Self("x")
	t.Error("Self did not panic")
}

// Depth is trusted from the environment, so a helper started with its name
// alone, by the test binary, would read depth 0: it is refused.
func TestHelperWithNoDepthStartedByTheBinaryIsRefused(t *testing.T) {
	cmd := exec.Command(selfPath(), noSuite)
	cmd.Env = []string{envHelper + "=exit-code"}
	if code, out := run(t, cmd); code != exitNoDepth {
		t.Fatalf("exit %d, want %d: %s", code, exitNoDepth, out)
	}
}

// A child with no mode, a rebuilt environment and a parent that is a shell
// (neither the root marker nor the parent check can see it) is refused by
// the lock the root holds on its executable.
func TestRebuiltEnvironmentUnderAShellIsRefusedByTheLock(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil || runtime.GOOS == "windows" {
		t.Skip("needs a POSIX sh", err)
	}
	cmd := exec.Command(sh, "-c", `"$0" `+noSuite+`; r=$?; :; exit $r`, selfPath())
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	if code, out := run(t, cmd); code != exitLocked {
		t.Fatalf("exit %d, want %d: %s", code, exitLocked, out)
	}
}

func TestParseDepth(t *testing.T) {
	for v, want := range map[string]int{"": 0, "0": 0, "3": 3} {
		if n, err := parseDepth(v); err != nil || n != want {
			t.Errorf("parseDepth(%q) = %d, %v", v, n, err)
		}
	}
	for _, v := range []string{"-1", "x", "1.5", " 2"} {
		if _, err := parseDepth(v); err == nil {
			t.Errorf("parseDepth(%q) did not fail", v)
		}
	}
	bad := Command(t, "exit-code")
	bad.Env = append(bad.Env, envDepth+"=-1")
	if code, out := run(t, bad); code != exitTooDeep {
		t.Errorf("negative depth: exit %d, want %d: %s", code, exitTooDeep, out)
	}
}

func TestEnvReplacesSelfsVariables(t *testing.T) {
	env := Env("x", []string{"A=1", envHelper + "=old", envDepth + "=9"})
	got := map[string]string{}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		if _, dup := got[k]; dup {
			t.Errorf("%s twice in %v", k, env)
		}
		got[k] = v
	}
	if got["A"] != "1" || got[envHelper] != "x" || got[envDepth] != strconv.Itoa(depth()+1) {
		t.Errorf("env = %v", env)
	}
}
