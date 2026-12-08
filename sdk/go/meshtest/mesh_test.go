package meshtest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestParseStatusRefusesAShapeWithNoState(t *testing.T) {
	for _, raw := range []string{`{}`, `[]`, ``, `not json`, `{"members": 2}`} {
		if _, err := parseStatus([]byte(raw)); err == nil {
			t.Errorf("parseStatus(%q) accepted", raw)
		}
	}
	s, err := parseStatus([]byte(`{"state":"active","members":2,"peers":[{"up":true}],"links":{"tcp":{"up":true}},"programs":[{"name":"amr","state":"running"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if s.State != "active" || s.Members != 2 || !s.Peers[0].Up || !s.Links["tcp"].Up || s.program("amr") != "running" {
		t.Fatalf("decoded %+v", s)
	}
}

// WaitProgram's predicate holds for the named program in the named state, and
// for nothing else.
func TestProgramIs(t *testing.T) {
	s := status{Prog: []struct{ Name, State string }{{"amr", "starting"}, {"tcp", "running"}}}
	for _, c := range []struct {
		name, state string
		want        bool
	}{{"amr", "running", false}, {"amr", "starting", true}, {"tcp", "running", true}, {"nosuch", "running", false}, {"nosuch", "", true}} {
		if got := s.programIs(c.name, c.state); got != c.want {
			t.Errorf("programIs(%q, %q) = %v, want %v", c.name, c.state, got, c.want)
		}
	}
}

func TestAssembleRefusesAnExtraThatReplacesABinary(t *testing.T) {
	bins := t.TempDir()
	writeSet(t, bins, "warren", "warren-exec")
	extra := filepath.Join(t.TempDir(), "warren")
	if err := os.WriteFile(extra, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	m := &Mesh{artifacts: filepath.Join(t.TempDir(), "bin")}
	if err := m.assemble(bins, []string{extra}); err == nil || !strings.Contains(err.Error(), "Options.Extra") {
		t.Fatalf("err = %v", err)
	}
	// An extra of another name is copied, as a copy and not a link; the stamp
	// is not.
	other := filepath.Join(t.TempDir(), "mine")
	if err := os.WriteFile(other, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	m = &Mesh{artifacts: filepath.Join(t.TempDir(), "bin")}
	if err := m.assemble(bins, []string{other}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"warren", "warren-exec", "mine", "systemctl"} {
		if _, err := os.Lstat(filepath.Join(m.artifacts, n)); err != nil {
			t.Errorf("%s: %v", n, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(m.artifacts, StampFile)); err == nil {
		t.Error("the stamp was copied into the artifacts")
	}
	a, _ := os.Stat(filepath.Join(bins, "warren"))
	b, _ := os.Stat(filepath.Join(m.artifacts, "warren"))
	if os.SameFile(a, b) {
		t.Error("the artifact shares its inode with the caller's file")
	}
}

func executable(t *testing.T, dir, name, body string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

// A bare name is looked up in the node's PATH, the artifacts first, and never
// in the process's; a name with a separator is taken as it is.
func TestCommandResolvesOnTheNodePath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the programs are shell scripts")
	}
	hostDir, artifacts, later, inherited := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	executable(t, hostDir, "warren", "echo host")
	executable(t, hostDir, "hostonly", "echo hostonly")
	scratch := executable(t, artifacts, "warren", "echo scratch")
	executable(t, artifacts, "extra", "echo extra")
	executable(t, later, "warren", "echo later")
	executable(t, inherited, "warren", "echo inherited")
	executable(t, inherited, "fromtest", "echo fromtest")
	other := executable(t, t.TempDir(), "otherprog", "echo other")
	if err := os.WriteFile(filepath.Join(artifacts, "notexec"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", hostDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	n := &Node{name: "a", m: &Mesh{}, env: []string{"PATH=" + artifacts + string(os.PathListSeparator) + inherited + string(os.PathListSeparator) + later, "HOME=/nowhere"}}

	run := func(name string) (string, error) {
		cmd := n.Command(context.Background(), name)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	if out, err := run("warren"); err != nil || out != "scratch" {
		t.Errorf("warren: %q %v, want the artifacts copy", out, err)
	}
	if out, err := run("extra"); err != nil || out != "extra" {
		t.Errorf("extra: %q %v", out, err)
	}
	// The node's PATH goes on after the artifacts with the one the test had when
	// New ran, so a name the artifacts lack falls through to it (a tool a Program
	// needs from the host); the artifacts always win for a name they hold.
	if out, err := run("fromtest"); err != nil || out != "fromtest" {
		t.Errorf("a name on the inherited PATH: %q %v", out, err)
	}
	for _, name := range []string{"hostonly", "notexec", "nosuch"} {
		out, err := run(name)
		if err == nil || !strings.Contains(err.Error(), "node's PATH") {
			t.Errorf("%s: %q %v, want an error naming the node's PATH", name, out, err)
		}
	}
	if out, err := run(scratch); err != nil || out != "scratch" {
		t.Errorf("by path: %q %v", out, err)
	}
	// The command carries the node's environment, and Run adds to it.
	if cmd := n.Command(context.Background(), "warren"); !contains(cmd.Env, "HOME=/nowhere") {
		t.Errorf("env %v", cmd.Env)
	}
	if out, err := n.Run([]string{"X=1"}, "extra"); err != nil || strings.TrimSpace(out) != "extra" {
		t.Errorf("Run: %q %v", out, err)
	}
	// A PATH in extraEnv is honoured: for the lookup of the name, and for the
	// program.
	if out, err := n.Run([]string{"PATH=" + filepath.Dir(other)}, "otherprog"); err != nil || strings.TrimSpace(out) != "other" {
		t.Errorf("Run with PATH in extraEnv: %q %v", out, err)
	}
	if out, err := n.Run([]string{"PATH=" + filepath.Dir(other)}, "extra"); err == nil || !strings.Contains(err.Error(), "node's PATH") {
		t.Errorf("a name the replaced PATH lacks was found: %q %v", out, err)
	}
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

func TestLookPathSkipsRelativeDirectories(t *testing.T) {
	dir := t.TempDir()
	executable(t, dir, "prog", "true")
	t.Chdir(dir)
	if p, err := lookPath(".", "prog"); err == nil {
		t.Errorf("found %s through a relative PATH entry", p)
	}
	if _, err := exec.LookPath("true"); err != nil {
		t.Skip("no true")
	}
}
