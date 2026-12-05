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
		cmd.Env = append(os.Environ(), "WARREN_RUNTIME_DIR="+empty, "WARREN_STATE_DIR="+empty, "WARREN_MESH=")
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
