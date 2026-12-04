package fsutil

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func write(t *testing.T, p, s string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestReadSmall(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "f")
	write(t, p, "hello")
	raw, fi, err := ReadSmallInfo(p, 5)
	if err != nil || string(raw) != "hello" || fi.Size() != 5 {
		t.Fatalf("got %q %v %v", raw, fi, err)
	}
	if _, err := ReadSmall(p, 4); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("over the limit: %v", err)
	}
	if _, err := ReadSmall(filepath.Join(dir, "none"), 5); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing: %v", err)
	}
	if _, err := ReadSmall(dir, 5); !errors.Is(err, ErrNotRegular) && runtime.GOOS != "windows" {
		t.Fatalf("directory: %v", err)
	}
}

func TestReadSmallSymlinks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	dir := t.TempDir()
	write(t, filepath.Join(dir, "f"), "hello")
	l := filepath.Join(dir, "l")
	if err := os.Symlink("f", l); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSmall(l, 5); !errors.Is(err, ErrNotRegular) {
		t.Fatalf("ReadSmall followed a symlink: %v", err)
	}
	if raw, err := ReadSmallFollow(l, 5); err != nil || string(raw) != "hello" {
		t.Fatalf("ReadSmallFollow: %q %v", raw, err)
	}
}

// What is checked is what is read: a path swapped for a large file after the
// open does not change what ReadSmall returns or what it refuses. Reading by
// path after a stat of the path would have read, or refused, the other file.
func TestReadSmallChecksTheOpenFileNotThePath(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "rec")
	write(t, p, "small")
	big := filepath.Join(dir, "big")
	write(t, big, strings.Repeat("x", 1<<16))
	afterOpen = func() {
		if err := os.Rename(big, p); err != nil {
			t.Error(err)
		}
	}
	defer func() { afterOpen = nil }()
	raw, err := ReadSmall(p, 100)
	if runtime.GOOS == "windows" {
		return // an open file cannot be replaced there
	}
	if err != nil || string(raw) != "small" {
		t.Fatalf("got %d bytes, %v; want the file that was opened", len(raw), err)
	}
}

func TestReadSmallDoesNotBlockOnAPipe(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no fifos")
	}
	p := filepath.Join(t.TempDir(), "fifo")
	if err := mkfifo(p); err != nil {
		t.Skip(err)
	}
	if _, err := ReadSmall(p, 10); !errors.Is(err, ErrNotRegular) {
		t.Fatalf("fifo: %v", err)
	}
}
