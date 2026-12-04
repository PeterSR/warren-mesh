package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestControlDirMustBePrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mode is not checked on Windows")
	}
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil { // the base of the private directory below
		t.Fatal(err)
	}
	open := filepath.Join(root, "open")
	if err := os.Mkdir(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := checkControlDir(filepath.Join(open, "control.sock")); err == nil {
		t.Error("a control socket in a directory open to others was used")
	}
	private := filepath.Join(root, "private")
	if err := os.Mkdir(private, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := checkControlDir(filepath.Join(private, "control.sock")); err != nil {
		t.Errorf("a private directory: %v", err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(private, link); err != nil {
		t.Fatal(err)
	}
	if err := checkControlDir(filepath.Join(link, "control.sock")); err == nil {
		t.Error("a directory that is a symlink was used")
	}
	if err := checkControlDir(filepath.Join(root, "missing", "control.sock")); err != nil {
		t.Errorf("a missing directory is left to the dial: %v", err)
	}
	// The base above the mesh's directory is checked as well: someone who
	// made it first could swap the mesh's directory.
	inOpen := filepath.Join(open, "mesh")
	if err := os.Mkdir(inOpen, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := checkControlDir(filepath.Join(inOpen, "control.sock")); err == nil {
		t.Error("a control socket under a base open to others was used")
	}
	inLink := filepath.Join(link, "mesh")
	if err := os.Mkdir(inLink, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := checkControlDir(filepath.Join(inLink, "control.sock")); err == nil {
		t.Error("a control socket under a base that is a symlink was used")
	}
}

func TestReadSecretFiles(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "pw")
	if err := os.WriteFile(p, []byte("hunter2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readSecretFiles([]string{"password=" + p})
	if err != nil || string(got["password"]) != "hunter2\n" {
		t.Fatalf("%q %v", got, err)
	}
	for _, bad := range [][]string{{"password"}, {"=" + p}, {"a=" + p, "a=" + p}, {"a=" + filepath.Join(dir, "missing")}} {
		if _, err := readSecretFiles(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

func TestPickMeshSeveral(t *testing.T) {
	t.Setenv("WARREN_MESH", "")
	base := t.TempDir()
	mk := func(mesh, file string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(base, mesh), 0o700); err != nil {
			t.Fatal(err)
		}
		if file != "" {
			if err := os.WriteFile(filepath.Join(base, mesh, file), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got, err := pickMesh("", base); err != nil || got != DefaultMesh {
		t.Fatalf("no meshes: %q %v", got, err)
	}
	mk("alpha", "node.key")
	mk("lib", "node.key") // not a mesh name: the shared store on darwin
	mk("empty", "")
	if got, err := pickMesh("", base); err != nil || got != "alpha" {
		t.Fatalf("sole mesh: %q %v", got, err)
	}
	mk("beta", "seed.yaml")
	_, err := pickMesh("", base)
	if err == nil || !strings.Contains(err.Error(), "alpha, beta") || !strings.Contains(err.Error(), "--mesh") {
		t.Fatalf("several meshes and no choice: %v", err)
	}
	t.Setenv("WARREN_MESH", "beta")
	if got, err := pickMesh("", base); err != nil || got != "beta" {
		t.Fatalf("env: %q %v", got, err)
	}
	if got, err := pickMesh("alpha", base); err != nil || got != "alpha" {
		t.Fatalf("flag beats env: %q %v", got, err)
	}
	for _, bad := range []string{"..", "a/b", `a\b`, "A", "a.b", "lib", "con", "com1", "LPT9", "a_b", "-a", strings.Repeat("a", 17), "alpha\x00"} {
		if _, err := pickMesh(bad, base); err == nil {
			t.Errorf("mesh name %q accepted", bad)
		}
	}
	// A symlinked mesh directory is not a mesh.
	if err := os.Symlink(filepath.Join(base, "alpha"), filepath.Join(base, "linked")); err != nil {
		t.Fatal(err)
	}
	if got := meshesHere(base); len(got) != 2 {
		t.Fatalf("meshes here: %v", got)
	}
}

func TestYAMLOutputIsCleaned(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{"kind": "Program", "metadata": map[string]string{"name": "a\u202eb"},
		"spec": map[string]string{"path": "/x\u0085\u009by\x1b[2J"}})
	out, err := toYAML(raw)
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsAny(string(out), "\x1b\u202e\u0085\u009b") || !strings.Contains(string(out), "kind: Program") {
		t.Fatalf("remote YAML not cleaned: %q", out)
	}
}
