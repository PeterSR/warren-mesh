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

func TestSplitGlobalFlags(t *testing.T) {
	for _, c := range []struct{ in, rest, lead []string }{
		{[]string{"status"}, []string{"status"}, nil},
		{[]string{"status", "--mesh", "x"}, []string{"status", "--mesh", "x"}, nil},
		{[]string{"--mesh", "x", "status"}, []string{"status"}, []string{"--mesh", "x"}},
		{[]string{"--mesh=x", "-node", "n", "peers", "list"}, []string{"peers", "list"}, []string{"--mesh=x", "-node", "n"}},
		{[]string{"--state-dir", "/s", "--runtime-dir=/r", "logs", "-f", "web"}, []string{"logs", "-f", "web"}, []string{"--state-dir", "/s", "--runtime-dir=/r"}},
		{[]string{"--help"}, []string{"--help"}, nil},
		{[]string{"--debug", "--help"}, []string{"--help"}, nil},
		{[]string{"--mesh", "x", "-h"}, []string{"-h"}, nil},
		{[]string{"--mesh", "x"}, nil, []string{"--mesh", "x"}},
		{[]string{"--mesh", "aa", "--", "status"}, nil, []string{"--mesh", "aa"}},
		{[]string{"--bogus", "--help"}, []string{"--help"}, nil},
		{[]string{"--mesh", "a", "run", "--", "--mesh", "b"}, []string{"run", "--", "--mesh", "b"}, []string{"--mesh", "a"}},
		{[]string{"--mesh", "x", "--debug", "status"}, []string{"status"}, []string{"--mesh", "x", "--debug"}},
		{[]string{"--mesh", "a", "status", "--mesh", "a"}, []string{"status", "--mesh", "a"}, []string{"--mesh", "a"}},
		{[]string{"--mesh", "x", "apply", "-f"}, []string{"apply", "-f"}, []string{"--mesh", "x"}},
	} {
		rest, lead, err := splitGlobalFlags(c.in)
		if err != nil || !reflect.DeepEqual(rest, c.rest) || !reflect.DeepEqual(lead, c.lead) {
			t.Errorf("%v: got %v %v (%v), want %v %v", c.in, rest, lead, err, c.rest, c.lead)
		}
	}
}

func TestSplitGlobalFlagsErrors(t *testing.T) {
	for _, in := range [][]string{
		{"--mesh"},
		{"--bogus", "status"},
		{"--mesh", "a", "status", "--mesh", "b"},
		{"--mesh=a", "status", "--mesh", "b"},
		{"--mesh", "a", "--mesh", "b", "status"},
		{"--debug", "status", "--debug=false"},
		{"--debug", "--debug=false", "status"},
		{"--mesh", "-x", "status"},
		{"--mesh", "-h"},
	} {
		if rest, lead, err := splitGlobalFlags(in); err == nil {
			t.Errorf("%v: no error, got %v %v", in, rest, lead)
		}
	}
}

// The mesh flag works before the command as it does after it.
func TestMeshFlagBeforeCommand(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "warren")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("cannot build the command: %v\n%s", err, out)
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
	if out := run("--mesh", "x", "apply", "-f"); !strings.Contains(out, "needs an argument") {
		t.Fatalf("a missing -f value was not reported (the mesh flag swallowed?): %q", out)
	}
	after := run("status", "--mesh", "Bad_Name")
	before := run("--mesh", "Bad_Name", "status")
	if !strings.Contains(after, "not a lower case DNS label") {
		t.Fatalf("the mesh name was not checked after the command: %q", after)
	}
	// Flags after a bare -- are positional: they neither override the mesh nor
	// are they parsed as flags.
	dashes := run("--mesh", "Bad_Name", "status", "--", "x", "--mesh", "good")
	if dashes != after {
		t.Fatalf("a flag after -- changed the mesh:\n%q\nwant %q", dashes, after)
	}
	if out := run("status", "--", "a", "-b"); strings.Contains(out, "not defined") {
		t.Fatalf("a flag after -- was parsed: %q", out)
	}
	if out := run("--mesh", "aa", "--", "status"); !strings.Contains(out, "usage") {
		t.Fatalf("no command did not print usage: %q", out)
	}
	if before != after {
		t.Fatalf("flag before the command differs:\nbefore: %q\nafter:  %q", before, after)
	}
}
