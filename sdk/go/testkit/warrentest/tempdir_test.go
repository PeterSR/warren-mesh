package warrentest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDiskTempDir(t *testing.T) {
	dir, ok := DiskTempDir()
	if ok && !onDisk(dir) {
		t.Fatalf("%s is not on a disk", dir)
	}
}

// With a memory backed TMPDIR, the root points it at a disk directory and
// removes that at the end.
func TestExportDiskTemp(t *testing.T) {
	if st, err := os.Stat("/dev/shm"); err != nil || !st.IsDir() || onDisk("/dev/shm") {
		t.Skip("no memory backed directory to test with")
	}
	t.Setenv("TMPDIR", "/dev/shm")
	// What a dead run left is swept by the next one.
	base, _ := DiskTempDir()
	dead, err := os.MkdirTemp(base, tempPrefix)
	if err != nil {
		t.Skip(err)
	}
	defer os.RemoveAll(dead)
	if err := os.WriteFile(filepath.Join(dead, ".testproc-owner"), []byte("999999999 1"), 0o600); err != nil {
		t.Fatal(err)
	}
	cleanup := exportDiskTemp()
	if _, err := os.Stat(dead); !os.IsNotExist(err) {
		t.Errorf("the directory of a dead run stayed: %v", err)
	}
	dir := os.Getenv("TMPDIR")
	if dir == "/dev/shm" || !onDisk(dir) || !strings.Contains(dir, "warrentest-tmp-") {
		cleanup()
		t.Fatalf("TMPDIR is %s", dir)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
	cleanup()
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("the directory stayed: %v", err)
	}
}
