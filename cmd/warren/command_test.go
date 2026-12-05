package main

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// An install places the running warren in the command directory, and
// never replaces a file that is there already.
func TestPlaceCommand(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no command is placed on Windows")
	}
	dir := filepath.Join(t.TempDir(), "bin")
	t.Setenv("PATH", "/usr/bin")
	var out bytes.Buffer
	placeCommand(&out, dir)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(exe)
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "warren")
	got, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("placed command: %v", err)
	}
	if fi, err := os.Stat(target); err != nil || fi.Mode().Perm() != 0o755 {
		t.Fatalf("placed command mode: %v %v", fi.Mode(), err)
	}
	if !strings.Contains(out.String(), "warren command: "+target) || !strings.Contains(out.String(), "is not on PATH") {
		t.Fatalf("output: %s", out.String())
	}

	if err := os.WriteFile(target, []byte("mine"), 0o755); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	placeCommand(&out, dir)
	if got, _ := os.ReadFile(target); string(got) != "mine" || !strings.Contains(out.String(), "exists and is kept") {
		t.Fatalf("an existing file was replaced or not told: %q %s", got, out.String())
	}
}

func TestCommandDir(t *testing.T) {
	t.Setenv("WARREN_BIN_DIR", "/opt/w/bin")
	if got := commandDir(); got != "/opt/w/bin" {
		t.Fatalf("WARREN_BIN_DIR: %s", got)
	}
	t.Setenv("WARREN_BIN_DIR", "")
	t.Setenv("HOME", "/home/x")
	if got := commandDir(); got != filepath.Join("/home/x", ".local", "bin") {
		t.Fatalf("default: %s", got)
	}
}
