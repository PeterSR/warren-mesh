package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
)

// An install, even one that goes on to fail, first cleans the tombstones an
// interrupted uninstall left and voids its retry record, so that a later
// uninstall of this install does not count as a retry.
func TestInstallVoidsWhatAnUninstallLeft(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "ui")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	base := filepath.Join(root, "s")
	state, run, lib := filepath.Join(base, "m"), filepath.Join(root, "r", "m"), filepath.Join(root, "l")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	stray := filepath.Join(base, ".m.removing-abc")
	record := filepath.Join(base, "m.uninstall.json")
	if err := os.MkdirAll(filepath.Join(stray, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(record, []byte(`{"Backup":"/x.tar.gz","Install":""}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// A state that already holds an install: the half-removed case.
	if err := os.WriteFile(filepath.Join(state, "install.json"), []byte(`{"Mode":"init"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	opt := daemon.InstallOptions{Mesh: "m", StateDir: state, RuntimeDir: run, LibDir: lib, Supervisor: "/bin/true"}
	// Fails after the cleaning: link values cannot go with --supervisor.
	f := installFlags{LinkConfigs: rawMap(map[string][]byte{"tcp": []byte(`{"a":1}`)})}
	if err := install(context.Background(), opt, f, nil); err == nil {
		t.Fatal("install succeeded")
	}
	for _, p := range []string{stray, record} {
		if _, err := os.Lstat(p); err == nil {
			t.Errorf("%s is left", p)
		}
	}
}
