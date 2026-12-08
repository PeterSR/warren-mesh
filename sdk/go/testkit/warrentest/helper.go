package warrentest

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testproc"
)

// selfPath is this test binary's path.
func selfPath() string {
	exe, err := os.Executable()
	if err != nil {
		exe = os.Args[0]
	}
	if real, err := filepath.EvalSymlinks(exe); err == nil {
		exe = real
	}
	return exe
}

// Self is this test binary's path and the environment that starts it as
// the named helper, one generation deeper. It needs no t, so a launcher
// (supervisor.Launch.Env), a product under test, or a helper starting its
// own child can use it. Merge env into whatever environment the child gets.
func Self(name string) (path string, env map[string]string) {
	if !mainRan.Load() {
		panic("warrentest: Self or Command used in a package whose TestMain does not call warrentest.Main; its children would run the whole suite")
	}
	env = map[string]string{
		envHelper: name,
		envDepth:  strconv.Itoa(depth() + 1),
	}
	// What the sandbox decided travels with the child, which a launcher
	// gives an environment of its own: without it the child would take itself
	// for unscoped and measure the machine at its start.
	for _, k := range []string{envRoot, envScopeOwner, envSandbox, envTasks} {
		if v := os.Getenv(k); v != "" {
			env[k] = v
		}
	}
	return selfPath(), env
}

// Env is base, an environment a caller rebuilt for the child, with what
// starts it as the named helper added (Self's variables, replacing any of
// the same names in base).
func Env(name string, base []string) []string {
	_, add := Self(name)
	var out []string
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if _, dup := add[k]; !dup {
			out = append(out, kv)
		}
	}
	for k, v := range add {
		out = append(out, k+"="+v)
	}
	return out
}

// Command is exec.Cmd for Self(name), attached with testproc.Attach. At the
// end of t the child is killed, and waited for unless the test did. Its
// environment is this process's plus Self's.
func Command(t testing.TB, name string, args ...string) *exec.Cmd {
	t.Helper()
	path, env := Self(name)
	cmd := exec.Command(path, args...)
	cmd.Env = os.Environ()
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	testproc.Attach(cmd)
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait() // reaps it; an error if the test already waited
		}
	})
	return cmd
}

// helperName is read when the process starts, before Main unsets the
// environment variable so a helper's children do not inherit the mode.
var helperName = os.Getenv(envHelper)

// HelperName is the helper this process was started as, or "". For code that
// must act before Main runs, in an init function.
func HelperName() string { return helperName }
