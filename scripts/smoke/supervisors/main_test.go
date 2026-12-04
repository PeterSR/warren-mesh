package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestChmodReadable(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	files := map[string]os.FileMode{
		filepath.Join(dir, "plain"):  0o600,
		filepath.Join(dir, "exec"):   0o700,
		filepath.Join(sub, "nested"): 0o600,
	}
	for f, m := range files {
		if err := os.WriteFile(f, nil, m); err != nil {
			t.Fatal(err)
		}
	}
	if err := chmodReadable(dir); err != nil {
		t.Fatal(err)
	}
	want := map[string]os.FileMode{
		dir:                          0o755,
		sub:                          0o755,
		filepath.Join(dir, "plain"):  0o644,
		filepath.Join(dir, "exec"):   0o755,
		filepath.Join(sub, "nested"): 0o644,
	}
	for path, mode := range want {
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := fi.Mode().Perm(); got != mode {
			t.Errorf("%s: mode %o, want %o", path, got, mode)
		}
	}
}

func TestRunCmd(t *testing.T) {
	if err := runCmd(context.Background(), nil, nil, nil, "go", "version"); err != nil {
		t.Fatal(err)
	}
	if err := runCmd(context.Background(), nil, nil, nil, "go", "no-such-subcommand"); err == nil {
		t.Fatal("a failing command succeeded")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runCmd(ctx, nil, nil, nil, "go", "version"); err == nil {
		t.Fatal("ran after cancel")
	}
}
