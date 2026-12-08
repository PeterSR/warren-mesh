package mesh

import (
	"os"
	"path/filepath"
	"testing"
)

// Leaving takes the program state with the key and the store, and leaves
// what is not the mesh's (logs, the lib directory) alone.
func TestWipeStateRemovesProgramState(t *testing.T) {
	dir := t.TempDir()
	for _, p := range []string{"node.key", "programs/app/key", "programs/.deleted-old-1/x", "logs/app/i1.log"} {
		path := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := WipeState(dir); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"node.key", "programs"} {
		if _, err := os.Lstat(filepath.Join(dir, p)); !os.IsNotExist(err) {
			t.Errorf("%s survived the wipe", p)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "logs/app/i1.log")); err != nil {
		t.Errorf("the wipe removed the logs: %v", err)
	}
}
