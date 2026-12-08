package modules

import (
	"context"
	"debug/buildinfo"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestBuildArgsAndEnv(t *testing.T) {
	got := BuildArgs(BuildOptions{Trimpath: true, BuildVCS: "true", Ldflags: "-s"}, "./cmd/x", "/out/x")
	want := []string{"build", "-trimpath", "-buildvcs=true", "-ldflags", "-s", "-o", "/out/x", "./cmd/x"}
	if !slices.Equal(got, want) {
		t.Fatalf("args %v, want %v", got, want)
	}
	if got := BuildArgs(BuildOptions{}, ".", "d"); !slices.Equal(got, []string{"build", "-o", "d", "."}) {
		t.Fatalf("plain args %v", got)
	}
	env := BuildEnv(BuildOptions{GOOS: "linux", GOARCH: "arm64", ExtraEnv: []string{"X=1"}})
	for _, w := range []string{"GOWORK=off", "CGO_ENABLED=0", "GOOS=linux", "GOARCH=arm64", "X=1"} {
		if !slices.Contains(env, w) {
			t.Errorf("env %v lacks %s", env, w)
		}
	}
	if env := BuildEnv(BuildOptions{}); slices.ContainsFunc(env, func(s string) bool { return s == "GOOS=" || s == "GOARCH=" }) {
		t.Errorf("empty target set: %v", env)
	}
}

// Build makes a program without cgo, from a module outside any workspace.
func TestBuildIsCgoFree(t *testing.T) {
	root := t.TempDir()
	d := filepath.Join(root, "m")
	if err := os.Mkdir(d, 0o755); err != nil {
		t.Fatal(err)
	}
	for f, c := range map[string]string{"main.go": "package main\nfunc main() {}\n", "go.mod": "module example.test/m\n\ngo 1.21\n"} {
		if err := os.WriteFile(filepath.Join(d, f), []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	dest := filepath.Join(root, "prog")
	t.Setenv("CGO_ENABLED", "1") // a host that has it on
	if err := Build(context.Background(), root, Binary{Name: "prog", Module: "m", Main: "."}, "", dest); err != nil {
		t.Fatal(err)
	}
	bi, err := buildinfo.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range bi.Settings {
		if s.Key == "CGO_ENABLED" && s.Value != "0" {
			t.Fatalf("CGO_ENABLED=%s", s.Value)
		}
	}
}
