//go:build linux || darwin

package fsutil

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A file replaced by one of the same size and modification time has another
// stamp.
func TestStampSeesReplacement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "seed")
	if err := os.WriteFile(path, []byte("aaaa"), 0o600); err != nil {
		t.Fatal(err)
	}
	old, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	before := Stamp(old)
	tmp := filepath.Join(dir, "new")
	if err := os.WriteFile(tmp, []byte("bbbb"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(tmp, time.Time{}, old.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
	now, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if now.Size() != old.Size() || !now.ModTime().Equal(old.ModTime()) {
		t.Fatal("setup: size or mtime differ")
	}
	if Stamp(now) == before {
		t.Fatal("same stamp for a replaced file")
	}
}
