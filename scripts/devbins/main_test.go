package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/sdk/go/meshtest"
)

// fakeTool is a tool whose builds write a script that answers `version`, and
// that remembers what it was asked to build.
func fakeTool(reg modules.Registry, goVersion string) (*tool, *[]string, *bytes.Buffer) {
	var built []string
	var out bytes.Buffer
	tl := &tool{
		reg: reg, root: "/repo", stdout: &out, goos: "linux", goarch: "amd64",
		goVersion: func(string) string { return goVersion },
		build: func(b modules.Binary, dest string) error {
			built = append(built, b.Name)
			return os.WriteFile(dest, []byte("#!/bin/sh\necho fake-version\n"), 0o755)
		},
		version:   func(string) string { return "fake-version" },
		buildInfo: func(string) (string, string, error) { return "go" + modules.ReleaseGo, "abc123", nil },
		commit:    func() (string, bool) { return "abc123", true },
		env:       []string{toolchain},
	}
	return tl, &built, &out
}

func TestUsage(t *testing.T) {
	tl, _, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	for _, args := range [][]string{nil, {"-o", ""}, {"-o", t.TempDir(), "extra"}} {
		if err := tl.run(args); err == nil {
			t.Errorf("run(%v) succeeded, want a usage error", args)
		}
	}
}

// With the real registry the tool builds exactly the released binaries, wireguard
// included, and lists them and records them in the stamp.
func TestBuildsExactlyTheReleasedRegistry(t *testing.T) {
	tl, built, out := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	dir := filepath.Join(t.TempDir(), "bin")
	if err := tl.run([]string{"-o", dir}); err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, b := range modules.Repo.Released() {
		want = append(want, b.Name)
	}
	if !slices.Equal(*built, want) {
		t.Fatalf("built %v, want %v", *built, want)
	}
	if !slices.Contains(want, "warren-link-wireguard-netstack") || !slices.Contains(want, "warren") {
		t.Fatalf("the registry's released set lacks warren or wireguard: %v", want)
	}
	var st stamp
	raw, err := os.ReadFile(filepath.Join(dir, stampFile))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(st.Binaries, want) || st.Version != "fake-version" || st.Go != "go"+modules.ReleaseGo || st.Commit != "abc123" || !st.Dirty {
		t.Fatalf("stamp %+v", st)
	}
	if strings.Count(out.String(), "\n") != len(want) {
		t.Fatalf("listed %q", out.String())
	}
	assertNoWorkDirs(t, filepath.Dir(dir))
}

// assertNoWorkDirs fails if devbins left a work directory beside the target.
func assertNoWorkDirs(t *testing.T, parent string) {
	t.Helper()
	entries, _ := os.ReadDir(parent)
	for _, e := range entries {
		if strings.Contains(e.Name(), ".devbins-") || strings.Contains(e.Name(), ".old-") {
			t.Errorf("devbins left %s", e.Name())
		}
	}
}

// An unreleased binary is not built, and neither is one the host's platform is
// not in the list of.
func TestSkipsUnreleasedAndOtherPlatforms(t *testing.T) {
	reg := modules.Registry{Binaries: []modules.Binary{
		{Name: "a", Module: "a", Main: ".", Released: true, Platforms: modules.Platforms},
		{Name: "b", Module: "b", Main: "."},
		{Name: "c", Module: "c", Main: ".", Released: true, Platforms: []string{"linux/arm64"}},
	}}
	tl, built, _ := fakeTool(reg, "")
	if err := tl.run([]string{"-o", filepath.Join(t.TempDir(), "bin")}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(*built, []string{"a"}) {
		t.Fatalf("built %v", *built)
	}
}

// A binary that needs the release Go is refused, before any build, when the Go
// is another; with the release Go it is built.
func TestReleaseGoCheck(t *testing.T) {
	reg := modules.Registry{Binaries: []modules.Binary{
		{Name: "plain", Module: "p", Main: ".", Released: true},
		{Name: "needs", Module: "n", Main: ".", Released: true, GoToolchain: modules.ToolchainRelease},
	}}
	for _, c := range []struct {
		goVersion string
		ok        bool
	}{{"go" + modules.ReleaseGo, true}, {"go1.0.0", false}, {"", false}, {modules.ReleaseGo, false}} {
		tl, built, _ := fakeTool(reg, c.goVersion)
		dir := filepath.Join(t.TempDir(), "bin")
		err := tl.run([]string{"-o", dir})
		if (err == nil) != c.ok {
			t.Errorf("go version %q: err = %v, want ok = %v", c.goVersion, err, c.ok)
		}
		if !c.ok {
			if len(*built) != 0 {
				t.Errorf("go version %q: built %v before refusing", c.goVersion, *built)
			}
			if _, err := os.Stat(dir); err == nil {
				t.Errorf("go version %q: left %s", c.goVersion, dir)
			}
		}
	}
}

func TestToolchainIsTheReleaseGo(t *testing.T) {
	if toolchain != "GOTOOLCHAIN=go"+modules.ReleaseGo {
		t.Fatalf("toolchain = %q", toolchain)
	}
}

// A failed build leaves nothing at the target, and an earlier output there is
// kept.
func TestFailedBuildLeavesNothing(t *testing.T) {
	reg := modules.Registry{Binaries: []modules.Binary{{Name: "a", Module: "a", Main: ".", Released: true}, {Name: "b", Module: "b", Main: ".", Released: true}}}
	tl, _, _ := fakeTool(reg, "")
	dir := filepath.Join(t.TempDir(), "bin")
	if err := tl.run([]string{"-o", dir}); err != nil {
		t.Fatal(err)
	}
	tl.build = func(b modules.Binary, dest string) error {
		if b.Name == "b" {
			return errors.New("boom")
		}
		return os.WriteFile(dest, nil, 0o755)
	}
	if err := tl.run([]string{"-o", dir}); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "a")); err != nil {
		t.Fatalf("the earlier output is gone: %v", err)
	}
	assertNoWorkDirs(t, filepath.Dir(dir))
}

func TestRefusesAForeignDirectory(t *testing.T) {
	tl, built, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "precious"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := tl.run([]string{"-o", dir}); err == nil || len(*built) != 0 {
		t.Fatalf("err = %v, built %v", err, *built)
	}
	if _, err := os.Stat(filepath.Join(dir, "precious")); err != nil {
		t.Fatal(err)
	}
}

// What devbins writes is what meshtest.Bins accepts: the stamp name and shape
// agree, and Bins takes the directory.
func TestOutputIsWhatMeshtestAccepts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the fake warren is a shell script")
	}
	if stampFile != meshtest.StampFile {
		t.Fatalf("stamp file %q here, %q in meshtest", stampFile, meshtest.StampFile)
	}
	tl, _, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	dir := filepath.Join(t.TempDir(), "bin")
	if err := tl.run([]string{"-o", dir}); err != nil {
		t.Fatal(err)
	}
	t.Setenv(meshtest.BinEnv, dir)
	if got := meshtest.Bins(t); got != dir {
		t.Fatalf("Bins = %q, want %q", got, dir)
	}
}

// A directory that happens to be named <target>.tmp is not devbins' to remove.
func TestLeavesASiblingTmpAlone(t *testing.T) {
	tl, _, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	parent := t.TempDir()
	precious := filepath.Join(parent, "bin.tmp")
	if err := os.MkdirAll(precious, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(precious, "file"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ { // the second run replaces the first output
		if err := tl.run([]string{"-o", filepath.Join(parent, "bin")}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(filepath.Join(precious, "file")); err != nil {
		t.Fatalf("the sibling was removed: %v", err)
	}
	assertNoWorkDirs(t, parent)
}

// What was built is checked, not only what was asked for: a binary built with
// another Go, one that cannot be read, or one from another commit is refused,
// and nothing is left at the target.
func TestBuiltBinariesAreChecked(t *testing.T) {
	for name, info := range map[string]func(string) (string, string, error){
		"another Go":       func(string) (string, string, error) { return "go1.0.0", "abc123", nil },
		"no Go":            func(string) (string, string, error) { return "", "abc123", nil },
		"another commit":   func(string) (string, string, error) { return "go" + modules.ReleaseGo, "def456", nil },
		"unreadable build": func(string) (string, string, error) { return "", "", errors.New("not a Go binary") },
	} {
		tl, _, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
		tl.buildInfo = info
		dir := filepath.Join(t.TempDir(), "bin")
		if err := tl.run([]string{"-o", dir}); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if _, err := os.Stat(dir); err == nil {
			t.Errorf("%s: left %s", name, dir)
		}
	}
	// A binary without vcs information is fine, and so is a checkout that is not git.
	tl, _, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	tl.buildInfo = func(string) (string, string, error) { return "go" + modules.ReleaseGo, "", nil }
	tl.commit = func() (string, bool) { return "", false }
	if err := tl.run([]string{"-o", filepath.Join(t.TempDir(), "bin")}); err != nil {
		t.Fatal(err)
	}
}

// The real tool builds with the release toolchain, whatever the caller's.
func TestRealToolSetsTheToolchain(t *testing.T) {
	tl := newTool(modules.Repo, t.TempDir(), &bytes.Buffer{})
	if !slices.Contains(tl.env, "GOTOOLCHAIN=go"+modules.ReleaseGo) {
		t.Fatalf("env %v", tl.env)
	}
}
