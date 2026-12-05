package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestHoistGlobalFlags(t *testing.T) {
	for _, c := range []struct{ in, want []string }{
		{[]string{"status"}, []string{"status"}},
		{[]string{"status", "--mesh", "x"}, []string{"status", "--mesh", "x"}},
		{[]string{"--mesh", "x", "status"}, []string{"status", "--mesh", "x"}},
		{[]string{"--mesh=x", "-node", "n", "peers", "list"}, []string{"peers", "list", "--mesh=x", "-node", "n"}},
		{[]string{"--state-dir", "/s", "--runtime-dir=/r", "logs", "-f", "web"}, []string{"logs", "-f", "web", "--state-dir", "/s", "--runtime-dir=/r"}},
		{[]string{"--help"}, []string{"--help"}},
		{[]string{"--mesh", "x"}, []string{"--mesh", "x"}},
		{[]string{"--mesh", "x", "--debug", "status"}, []string{"status", "--mesh", "x", "--debug"}},
		{[]string{"--mesh", "a", "status", "--mesh", "a"}, []string{"status", "--mesh", "a", "--mesh", "a"}},
	} {
		if got, err := hoistGlobalFlags(c.in); err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%v: got %v (%v), want %v", c.in, got, err, c.want)
		}
	}
}

// The mesh flag works before the command as it does after it.
func TestHoistGlobalFlagsErrors(t *testing.T) {
	for _, in := range [][]string{
		{"--mesh"},
		{"--bogus", "status"},
		{"--mesh", "a", "status", "--mesh", "b"},
		{"--mesh=a", "status", "--mesh", "b"},
	} {
		if got, err := hoistGlobalFlags(in); err == nil {
			t.Errorf("%v: no error, got %v", in, got)
		}
	}
}

func TestMeshFlagBeforeCommand(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "warren")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Skipf("cannot build the command: %v\n%s", err, out)
	}
	empty := t.TempDir()
	run := func(args ...string) string {
		cmd := exec.Command(exe, args...)
		cmd.Env = append(os.Environ(), "WARREN_RUNTIME_DIR="+empty, "WARREN_STATE_DIR="+empty, "WARREN_MESH=")
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		_ = cmd.Run()
		return out.String()
	}
	after := run("status", "--mesh", "Bad_Name")
	before := run("--mesh", "Bad_Name", "status")
	if !strings.Contains(after, "not a lower case DNS label") {
		t.Fatalf("the mesh name was not checked after the command: %q", after)
	}
	if before != after {
		t.Fatalf("flag before the command differs:\nbefore: %q\nafter:  %q", before, after)
	}
}
