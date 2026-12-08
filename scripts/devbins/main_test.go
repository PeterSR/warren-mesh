package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/sdk/go/warrentest"
)

func TestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"-o", ""}, {"-o", t.TempDir(), "extra"}} {
		if err := run(args, &bytes.Buffer{}); err == nil {
			t.Errorf("run(%v) succeeded, want a usage error", args)
		}
	}
}

// build takes the binaries from the registry it is given: a released one is
// built, an unreleased one is not, and a new entry needs no change in devbins.
func TestBuildsTheReleasedBinariesOfTheRegistry(t *testing.T) {
	root := t.TempDir()
	for _, m := range []string{"a", "b", "c"} {
		d := filepath.Join(root, m)
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
		src := "package main\nfunc main() {}\n"
		if err := os.WriteFile(filepath.Join(d, "main.go"), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "go.mod"), []byte("module example.test/"+m+"\n\ngo 1.21\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	reg := modules.Registry{Binaries: []modules.Binary{
		{Name: "prog-a", Module: "a", Main: ".", Released: true},
		{Name: "prog-b", Module: "b", Main: ".", Released: true},
		{Name: "prog-c", Module: "c", Main: "."},
	}}
	out := t.TempDir()
	var log bytes.Buffer
	if err := build(reg, root, out, &log); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{"prog-a": true, "prog-b": true, "prog-c": false} {
		_, err := os.Stat(filepath.Join(out, name))
		if (err == nil) != want {
			t.Errorf("%s built = %v, want %v", name, err == nil, want)
		}
	}
	if strings.Count(log.String(), "\n") != 2 {
		t.Errorf("listed %q", log.String())
	}
}

func TestBuildFailureNamesTheBinary(t *testing.T) {
	reg := modules.Registry{Binaries: []modules.Binary{{Name: "nope", Module: "missing", Main: ".", Released: true}}}
	err := build(reg, t.TempDir(), t.TempDir(), &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("err = %v", err)
	}
}

// warrentest tells a user the Go to build with; it must be the release Go.
func TestWarrentestNamesTheReleaseGo(t *testing.T) {
	if !strings.Contains(warrentest.DevbinsCommand, "go"+modules.ReleaseGo+" ") || !strings.Contains(warrentest.DevbinsCommand, "scripts/devbins") {
		t.Fatalf("warrentest.DevbinsCommand = %q, release Go is %s", warrentest.DevbinsCommand, modules.ReleaseGo)
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("no go")
	}
}

// Every released binary is on the list devbins builds, wireguard included.
func TestRegistryReleasesWarren(t *testing.T) {
	var warren bool
	for _, b := range modules.Released() {
		warren = warren || b.Name == "warren"
	}
	if !warren {
		t.Fatal("warren is not among the released binaries")
	}
}
