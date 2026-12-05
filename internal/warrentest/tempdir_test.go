package warrentest

import (
	"os"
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
	cleanup := exportDiskTemp()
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
