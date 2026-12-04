package daemon

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// `install --supervisor <bare name>` looks the name up in PATH, but never
// through a relative entry: a binary planted in the directory the command
// runs from must not be hashed and installed as the supervisor.
func TestBinaryAtRefusesRelativePathEntries(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("PATH lookup differs on Windows")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "planted-sup"), []byte("\x7fELF planted"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "rel"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rel", "planted-sup"), []byte("\x7fELF planted"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	for _, path := range []string{".", "/nonexistent:", "rel", "/nonexistent:."} {
		t.Setenv("PATH", path)
		if b, err := binaryAt("planted-sup"); err == nil || !strings.Contains(err.Error(), "relative PATH entry") {
			t.Errorf("PATH=%q: %+v %v", path, b, err)
		}
	}
	// Through an absolute entry, or named by an explicit path, it is used.
	t.Setenv("PATH", dir)
	if b, err := binaryAt("planted-sup"); err != nil || b.Path != filepath.Join(dir, "planted-sup") {
		t.Errorf("absolute PATH entry: %+v %v", b, err)
	}
	t.Setenv("PATH", "")
	if b, err := binaryAt("./planted-sup"); err != nil || b.Path != filepath.Join(dir, "planted-sup") {
		t.Errorf("explicit relative path: %+v %v", b, err)
	}
}
