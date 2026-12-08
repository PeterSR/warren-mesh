package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/modules"
)

const placeholder = "v0.0.0-00010101000000-000000000000"

// releaseRepo is a git repository with the synthetic registry's modules.
func releaseRepo(t *testing.T, release string) (*tool, string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	dir := t.TempDir()
	api := modules.Root + "/api"
	writeTree(t, dir, map[string]string{
		"go.mod":                 mod(modules.Root, "1.26.0", "require "+api+" "+placeholder+"\nreplace "+api+" => ./api\n"),
		"api/go.mod":             mod(api, "1.26.0", ""),
		"api/version/version.go": "package version\n\nconst Release = \"" + release + "\"\n",
		"bin/p-x/go.mod":         mod(modules.Root+"/bin/p-x", "1.26.0", "require "+api+" "+placeholder+"\nreplace "+api+" => ../../api\n"),
		"bin/p-y/go.mod":         mod(modules.Root+"/bin/p-y", "1.26.0", "require "+api+" "+placeholder+"\nreplace "+api+" => ../../api\n"),
	})
	tl, _, _ := newTool(synth(), dir)
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"}, args...)...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q")
	git("add", "-A")
	git("commit", "-q", "-m", "one")
	return tl, dir
}

func TestReleasePrep(t *testing.T) {
	tl, dir := releaseRepo(t, "0.2.0")
	if err := tl.releasePrep([]string{"0.3.0"}); err == nil {
		t.Error("release-prep accepted a version that differs from Release")
	}
	if err := tl.releasePrep([]string{"0.2.0-rc.1"}); err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{".", "bin/p-x", "bin/p-y"} {
		data, _ := os.ReadFile(filepath.Join(dir, filepath.FromSlash(m), "go.mod"))
		g := parseGoMod(string(data))
		if got := g.Requires[modules.Root+"/api"]; got != "v0.2.0-rc.1" {
			t.Errorf("%s requires %q", m, got)
		}
		if len(g.Replaces) != 1 {
			t.Errorf("%s lost its replace: %v", m, g.Replaces)
		}
	}
	if err := tl.releasePrep(nil); err == nil {
		t.Error("no version accepted")
	}
}

func TestReleaseCheck(t *testing.T) {
	tl, dir := releaseRepo(t, "0.2.0")
	tag := func(name string) {
		cmd := exec.Command("git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "tag.gpgsign=false", "tag", name)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
	}
	if err := tl.releaseCheck([]string{"v0.2.0"}); err == nil {
		t.Fatal("a tree still on the placeholder passed")
	}
	if err := tl.releasePrep([]string{"0.2.0"}); err != nil {
		t.Fatal(err)
	}
	commit := func(msg string) {
		for _, a := range [][]string{{"add", "-A"}, {"-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "commit", "-q", "-m", msg}} {
			cmd := exec.Command("git", a...)
			cmd.Dir = dir
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		}
	}
	commit("prep")
	err := tl.releaseCheck([]string{"v0.2.0"})
	if err == nil {
		t.Fatal("a release without its SDK tag passed")
	}
	tag("api/v0.2.0")
	if err := tl.releaseCheck([]string{"v0.2.0"}); err != nil {
		t.Fatalf("a good release failed: %v", err)
	}
	if err := tl.releaseCheck([]string{"v0.2.1"}); err == nil {
		t.Error("a wrong version passed")
	}
	// a later commit leaves the tag behind
	if err := os.WriteFile(filepath.Join(dir, "x.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	commit("later")
	if err := tl.releaseCheck([]string{"v0.2.0"}); err == nil || !strings.Contains(err.Error(), "problems") {
		t.Errorf("a tag that is not at HEAD passed: %v", err)
	}
}

func TestStandaloneEdits(t *testing.T) {
	tl, _ := releaseRepo(t, "0.2.0")
	tmp := t.TempDir()
	api := modules.Root + "/api"
	writeTree(t, tmp, map[string]string{
		"go.mod":         mod(modules.Root, "1.26.0", "require "+api+" "+placeholder+"\nreplace "+api+" => ./api\n"),
		"bin/p-x/go.mod": mod(modules.Root+"/bin/p-x", "1.26.0", "require "+api+" "+placeholder+"\nreplace "+api+" => ../../api\n"),
		"bin/p-y/go.mod": mod(modules.Root+"/bin/p-y", "1.26.0", "require "+api+" "+placeholder+"\nreplace "+api+" => ../../api\n"),
	})
	if err := tl.standaloneEdits(tmp, "0.2.0"); err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{".", "bin/p-x", "bin/p-y"} {
		data, _ := os.ReadFile(filepath.Join(tmp, filepath.FromSlash(m), "go.mod"))
		g := parseGoMod(string(data))
		if g.Requires[api] != "v0.2.0" || len(g.Replaces) != 0 {
			t.Errorf("%s: requires %q, replaces %v", m, g.Requires[api], g.Replaces)
		}
	}
}
