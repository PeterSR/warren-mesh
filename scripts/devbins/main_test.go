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
	"time"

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
		rename:    os.Rename,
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

// A file a user put in an earlier output is not deleted with it: the directory is
// replaced only when it is exactly what its devbins.json lists.
func TestReplacesOnlyAnExactEarlierOutput(t *testing.T) {
	tl, _, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	dir := filepath.Join(t.TempDir(), "bin")
	if err := tl.run([]string{"-o", dir}); err != nil {
		t.Fatal(err)
	}
	mine := filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(mine, []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := tl.run([]string{"-o", dir}); err == nil {
		t.Fatal("a directory with a foreign file was replaced")
	}
	if _, err := os.Stat(mine); err != nil {
		t.Fatalf("the user's file is gone: %v", err)
	}
	os.Remove(mine)
	if err := os.Mkdir(filepath.Join(dir, "warren"+"-sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := tl.run([]string{"-o", dir}); err == nil {
		t.Fatal("a directory with a foreign subdirectory was replaced")
	}
	// A directory that has the name of a listed binary is no binary either.
	os.Remove(filepath.Join(dir, "warren"+"-sub"))
	raw, err := os.ReadFile(filepath.Join(dir, stampFile))
	if err != nil {
		t.Fatal(err)
	}
	var st stamp
	if err := json.Unmarshal(raw, &st); err != nil || len(st.Binaries) == 0 {
		t.Fatalf("stamp: %v %+v", err, st)
	}
	listed := filepath.Join(dir, st.Binaries[0])
	if err := os.Remove(listed); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(listed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := tl.run([]string{"-o", dir}); err == nil {
		t.Fatal("a directory in place of a listed binary was replaced")
	}
}

// swap puts the new output in place: the old one is moved aside first (so that
// there is never a moment without one), and put back if the new one cannot be
// moved in.
func TestSwap(t *testing.T) {
	setup := func(t *testing.T) (parent, tmp, dir string) {
		parent = t.TempDir()
		tmp, dir = filepath.Join(parent, "new"), filepath.Join(parent, "bin")
		for _, d := range []string{tmp, dir} {
			if err := os.Mkdir(d, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		os.WriteFile(filepath.Join(tmp, "f"), []byte("new"), 0o644)
		os.WriteFile(filepath.Join(dir, "f"), []byte("old"), 0o644)
		return
	}
	read := func(dir string) string { b, _ := os.ReadFile(filepath.Join(dir, "f")); return string(b) }

	t.Run("replaces, moving the old one aside before the new one in", func(t *testing.T) {
		parent, tmp, dir := setup(t)
		var steps []string
		rename := func(from, to string) error {
			// At the moment the new output is moved in, the old one is not at dir
			// any more and not yet gone.
			if to == dir {
				_, err := os.Stat(dir)
				steps = append(steps, "in:dirGone="+boolStr(os.IsNotExist(err)))
			} else {
				steps = append(steps, "aside")
			}
			return os.Rename(from, to)
		}
		if err := swap(rename, tmp, dir, true); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(steps, ","); got != "aside,in:dirGone=true" {
			t.Fatalf("steps %s", got)
		}
		if read(dir) != "new" {
			t.Fatalf("dir holds %q", read(dir))
		}
		assertNoWorkDirs(t, parent)
	})
	t.Run("puts the old output back when the new cannot be moved in", func(t *testing.T) {
		parent, tmp, dir := setup(t)
		rename := func(from, to string) error {
			if from == tmp {
				return errors.New("no")
			}
			return os.Rename(from, to)
		}
		if err := swap(rename, tmp, dir, true); err == nil {
			t.Fatal("no error")
		}
		if read(dir) != "old" {
			t.Fatalf("dir holds %q, want the old output back", read(dir))
		}
		assertNoWorkDirs(t, parent)
	})
	t.Run("moves in when there is nothing to replace", func(t *testing.T) {
		parent := t.TempDir()
		tmp, dir := filepath.Join(parent, "new"), filepath.Join(parent, "bin")
		os.Mkdir(tmp, 0o755)
		os.WriteFile(filepath.Join(tmp, "f"), []byte("new"), 0o644)
		if err := swap(os.Rename, tmp, dir, false); err != nil || read(dir) != "new" {
			t.Fatalf("%v %q", err, read(dir))
		}
	})
}

func boolStr(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

// The hidden work directories of an interrupted run are removed on the next run
// once they are an hour old; a young one (a run in progress) and anything else
// are left.
func TestRemovesStaleWorkDirs(t *testing.T) {
	tl, _, _ := fakeTool(modules.Repo, "go"+modules.ReleaseGo)
	parent := t.TempDir()
	old := time.Now().Add(-2 * time.Hour) // testwait:ok a file time in the past, not a wait
	stale := []string{".bin.devbins-111", ".bin.old-222"}
	keep := []string{".bin.devbins-young", ".other.devbins-333", ".bin.devbins-file", "bin.devbins-4"}
	for _, n := range append(append([]string{}, stale...), keep...) {
		if err := os.Mkdir(filepath.Join(parent, n), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range append(append([]string{}, stale...), ".other.devbins-333", "bin.devbins-4") {
		if err := os.Chtimes(filepath.Join(parent, n), old, old); err != nil {
			t.Fatal(err)
		}
	}
	if err := tl.run([]string{"-o", filepath.Join(parent, "bin")}); err != nil {
		t.Fatal(err)
	}
	for _, n := range stale {
		if _, err := os.Stat(filepath.Join(parent, n)); err == nil {
			t.Errorf("%s was not removed", n)
		}
	}
	for _, n := range keep {
		if _, err := os.Stat(filepath.Join(parent, n)); err != nil {
			t.Errorf("%s was removed: %v", n, err)
		}
	}
}
