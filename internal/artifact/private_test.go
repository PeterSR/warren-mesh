package artifact

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// A lib directory, or its sha256/ below, that another user could write is
// refused: they could swap a binary between its hash check and its exec.
func TestLibMustBePrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("owner and mode are not checked on Windows")
	}
	data := []byte("binary")
	h := hexOf(data)
	open := func(t *testing.T, dir string) {
		t.Helper()
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	refused := func(t *testing.T, s *Store, what string) {
		t.Helper()
		if _, err := s.Put(h, "bin", bytes.NewReader(data), 0); err == nil || !strings.Contains(err.Error(), "mode 0755") {
			t.Errorf("put into %s: %v", what, err)
		}
		if _, err := s.Use(h); err == nil || !strings.Contains(err.Error(), "mode 0755") {
			t.Errorf("use from %s: %v", what, err)
		}
	}
	t.Run("lib open to others", func(t *testing.T) {
		lib := filepath.Join(t.TempDir(), "lib")
		open(t, lib)
		refused(t, &Store{Dir: lib}, "a lib open to others")
	})
	t.Run("sha256 open to others", func(t *testing.T) {
		lib := filepath.Join(t.TempDir(), "lib")
		s := &Store{Dir: lib}
		if _, err := s.Put(h, "bin", bytes.NewReader(data), 0); err != nil {
			t.Fatal(err)
		}
		open(t, filepath.Join(lib, "sha256"))
		if _, err := s.Path(h); err == nil || !strings.Contains(err.Error(), "mode 0755") {
			t.Errorf("path from a sha256/ open to others: %v", err)
		}
		refused(t, s, "a sha256/ open to others")
	})
	t.Run("lib owned by another user", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root owns /")
		}
		if _, err := (&Store{Dir: "/"}).Lock(); err == nil || !strings.Contains(err.Error(), "owned by uid") {
			t.Errorf("a lib owned by root: %v", err)
		}
	})
}
