package main

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
)

// A mesh name that would put a socket path over the platform limit is
// refused before the installer takes a lock, stores a binary or writes a
// record, and the error says how long a name can be here.
func TestInstallRefusesLongRuntimeDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket path limits")
	}
	root := t.TempDir()
	state, lib := filepath.Join(root, "s"), filepath.Join(root, "l")
	// A runtime base that fits a short name but not 16 bytes.
	base := "/" + strings.Repeat("r", 25) // 26 bytes: room for 10 to 11 bytes of name
	mesh := "abcdefghijklmnop"
	opt := daemon.InstallOptions{Mesh: mesh, StateDir: filepath.Join(state, mesh), RuntimeDir: filepath.Join(base, mesh), LibDir: lib}
	err := install(context.Background(), opt, installFlags{Preset: "linux-exec"}, nil)
	if err == nil || !strings.Contains(err.Error(), "too long for this host") || !strings.Contains(err.Error(), "longest mesh name that fits") {
		t.Fatalf("install: %v", err)
	}
	for _, p := range []string{state, lib, base} {
		if _, err := os.Lstat(p); err == nil {
			t.Errorf("%s was created", p)
		}
	}
	if got := meshesHere(state); len(got) != 0 {
		t.Fatalf("meshes here: %v", got)
	}
	// The short name fits under the same base.
	if err := daemon.CheckRuntime(base, "a"); err != nil {
		t.Fatalf("short name: %v", err)
	}
	// A base too long for any name says so.
	if err := daemon.CheckRuntime(strings.Repeat("/x", platform.MaxSunPath/2), "a"); err == nil || !strings.Contains(err.Error(), "too long for any mesh name") {
		t.Fatalf("base too long for any name: %v", err)
	}
}

func TestOfflineStoreClaimsSelectedMesh(t *testing.T) {
	lib, base := filepath.Join(t.TempDir(), "lib"), t.TempDir() // a lib is made private
	t.Setenv("WARREN_LIB_DIR", lib)
	t.Setenv("WARREN_MESH", "")
	mk := func(mesh string) {
		if err := os.MkdirAll(filepath.Join(base, mesh), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(base, mesh, "node.key"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if s, note, err := offlineStore("", base); err != nil || s.Mesh != "" || note != "" {
		t.Fatalf("no meshes: %+v %q %v", s, note, err)
	}
	mk("alpha")
	if s, _, err := offlineStore("", base); err != nil || s.Mesh != "alpha" {
		t.Fatalf("sole mesh: %+v %v", s, err)
	}
	mk("beta")
	s, note, err := offlineStore("", base)
	if err != nil || s.Mesh != "" || !strings.Contains(note, "first hour") {
		t.Fatalf("several meshes, none chosen: %+v %q %v", s, note, err)
	}
	s, _, err = offlineStore("beta", base)
	if err != nil || s.Mesh != "beta" {
		t.Fatalf("chosen: %+v %v", s, err)
	}
	src := filepath.Join(t.TempDir(), "tool")
	if err := os.WriteFile(src, []byte("tool bytes"), 0o700); err != nil {
		t.Fatal(err)
	}
	h, _, err := s.PutFile(src)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(lib, "refs", "beta.claims"))
	if err != nil || !strings.Contains(string(raw), "sha256:"+h) {
		t.Fatalf("not claimed for beta: %q %v", raw, err)
	}
	if _, _, err := offlineStore("../x", base); err == nil {
		t.Fatal("bad mesh name accepted")
	}
}
