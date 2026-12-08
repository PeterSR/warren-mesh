package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// Asking for help works before any mesh exists: usage goes to stdout and the
// exit status is 0.
func TestHelpWithoutAMesh(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "warren")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("cannot build the command: %v\n%s", err, out)
	}
	empty := t.TempDir()
	for _, arg := range []string{"--help", "-h", "help"} {
		cmd := exec.Command(exe, arg)
		cmd.Env = scratchEnv(empty, "WARREN_RUNTIME_DIR="+empty, "WARREN_STATE_DIR="+empty, "WARREN_MESH=")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("%s: %v\n%s", arg, err, stderr.String())
		}
		if !strings.HasPrefix(stdout.String(), "usage: warren <command>") || stderr.Len() != 0 {
			t.Errorf("%s: stdout %.60q, stderr %q", arg, stdout.String(), stderr.String())
		}
	}
}

// scratchEnv is the environment for a test that runs the built command: the
// Warren directories and every place the command would look for a real
// install (HOME and the XDG directories) are under dir, so nothing a test
// runs, `node run` and `mesh` commands included, can touch the machine's own
// node.
func scratchEnv(dir string, warren ...string) []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "XDG_") || strings.HasPrefix(kv, "HOME=") || strings.HasPrefix(kv, "WARREN_") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "HOME="+dir,
		"XDG_STATE_HOME="+filepath.Join(dir, "xs"), "XDG_RUNTIME_DIR="+filepath.Join(dir, "xr"),
		"XDG_CONFIG_HOME="+filepath.Join(dir, "xc"), "XDG_DATA_HOME="+filepath.Join(dir, "xd"))
	return append(env, warren...)
}
