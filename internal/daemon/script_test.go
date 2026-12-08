//go:build unix

package daemon

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

const scriptRefusal = "is a script (#!); Warren runs only executables it can check by hash. Use the interpreter as the path and the script as an argument, for example path: /usr/bin/python3, args: [app.py]"

func writeScript(t *testing.T, dir, name string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\nexec sleep 1000\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

// A Program or Service whose local path is a script is refused at apply.
func TestApplyRefusesLocalScript(t *testing.T) {
	d := start(t, tmp(t))
	script := writeScript(t, t.TempDir(), "app.sh")
	_, err := d.Apply(t.Context(), "", []Manifest{prog("app", script)})
	if err == nil || !strings.Contains(err.Error(), script+" "+scriptRefusal) {
		t.Fatalf("script program: %v", err)
	}
	if objs, _ := d.Objects(object.KindProgram, "", ""); len(objs) != 0 {
		t.Fatalf("a refused Program was stored: %d", len(objs))
	}
	// The interpreter as the path and the script as an argument is fine.
	apply(t, d, prog("app", "/bin/sh", script))
}

// A path that is only a script on the node that runs it is not stopped at
// apply but reported as the program's detail, and never launched.
func TestScriptAtReconcileIsReportedNotLaunched(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	dir := t.TempDir()
	path := filepath.Join(dir, "app.sh")
	if err := os.WriteFile(path, []byte("\x7fELF"), 0o755); err != nil {
		t.Fatal(err)
	}
	apply(t, n.d, prog("app", path), service("app", "app", nil))
	// The file on this node turns out to be a script by the time the node
	// looks (it was another node's file, or it changed): an unrelated change
	// makes the node look again. The supervisor may be launching the old
	// file right now (a write to it would fail with ETXTBSY during that
	// exec), so the script replaces it by rename, as an update would.
	if err := os.Rename(writeScript(t, dir, "app.sh.new"), path); err != nil {
		t.Fatal(err)
	}
	apply(t, n.d, man(object.KindExternalProgram, "other", map[string]any{}))
	p, _ := n.program("app")
	if p.State != "failed" || !strings.Contains(p.Detail, path+" "+scriptRefusal) || p.PID != 0 || p.Restarts != 0 {
		t.Fatalf("script program: %+v", p)
	}
	// Interpreter plus script argument runs.
	apply(t, n.d, prog("interp", sleeperExe, path))
	n.wantState("interp", supervisor.StateRunning)
}

// A program that execs another binary (a wrapper) runs an image Warren did
// not check: the supervisor stops it, and the program's detail says why and
// how to fix it.
func TestWrapperExecIsReported(t *testing.T) {
	n := meshOf(t, "laptop")[0]
	sh, err := filepath.EvalSymlinks("/bin/sh")
	if err != nil {
		t.Skip(err)
	}
	apply(t, n.d, prog("wrap", sh, "-c", "exec "+sleeperExe))
	var p ProgramStatus
	testwait.For(t, "the wrapper to be stopped", func() bool {
		p, _ = n.program("wrap")
		return p.LastExit != nil && p.State != supervisor.StateRunning
	})
	if p.Detail != supervisor.ImageMismatchReason(sh) || p.State == supervisor.StateRunning || p.LastExit == nil {
		t.Fatalf("wrapper program: %+v", p)
	}
}
