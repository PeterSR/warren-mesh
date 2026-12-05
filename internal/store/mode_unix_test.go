//go:build unix

package store

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// These tests set syscall.Umask, which is process-wide: they must not use
// t.Parallel, or another test's files would be created with their umask.

// requirePrivate fails unless the state directory is 0700 and every file in
// it that exists is 0600, with the database and its -wal and -shm there.
func requirePrivate(t *testing.T, dir string, want ...string) {
	t.Helper()
	fi, err := os.Stat(dir)
	if err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("state directory: %v, %v", fi.Mode().Perm(), err)
	}
	for _, name := range want {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		if fi, err := e.Info(); err != nil || fi.Mode().Perm() != 0o600 {
			t.Errorf("%s has mode %v (%v), want 0600", e.Name(), fi.Mode().Perm(), err)
		}
	}
}

// The database and its -wal and -shm are private on a new store, whatever
// the umask, and an install made with wider modes is tightened when opened.
func TestStateFilesArePrivate(t *testing.T) {
	// The modes must not depend on the umask of whoever runs the test.
	defer syscall.Umask(syscall.Umask(0o022))
	e := newEnv(t)
	s := e.open()
	commitOwn(t, s, e.key, e.prog("bench", mustSeq(t, s), "/bin/a"), "first")
	requirePrivate(t, e.dir, "warren.db", "warren.db-wal", "warren.db-shm")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// What an earlier version left: everything 0644, the directory 0755.
	// Close may have removed the -wal and -shm, so make them as a crashed
	// daemon would leave them.
	s = e.open()
	commitOwn(t, s, e.key, e.prog("bench2", mustSeq(t, s), "/bin/b"), "second")
	defer s.Close()
	entries, _ := os.ReadDir(e.dir)
	for _, ent := range entries {
		if ent.Type().IsRegular() {
			if err := os.Chmod(filepath.Join(e.dir, ent.Name()), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.Chmod(e.dir, 0o755); err != nil {
		t.Fatal(err)
	}
	// A second open of the same directory is refused by the lock, so
	// release this one without removing the WAL files.
	s.lock.Close()
	s2, err := e.openErr()
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	requirePrivate(t, e.dir, "warren.db")
}

// A snapshot is a copy of the database: private too, whatever the umask,
// and one an earlier version left wide is tightened when the store opens.
func TestSnapshotsArePrivate(t *testing.T) {
	defer syscall.Umask(syscall.Umask(0o022))
	e := newEnv(t)
	s := e.open()
	commitOwn(t, s, e.key, e.prog("bench", mustSeq(t, s), "/bin/a"), "first")
	sn, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	snapDir := filepath.Join(e.dir, "snapshots")
	requirePrivate(t, snapDir, filepath.Base(sn.Path))
	if err := os.Chmod(filepath.Join(snapDir, filepath.Base(sn.Path)), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(snapDir, 0o755); err != nil {
		t.Fatal(err)
	}
	s.lock.Close()
	s2, err := e.openErr()
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	requirePrivate(t, snapDir, filepath.Base(sn.Path))
}

// The store tightens its own files only: one of someone else's in the same
// directory keeps its mode.
func TestStoreLeavesOtherFilesAlone(t *testing.T) {
	defer syscall.Umask(syscall.Umask(0o022))
	e := newEnv(t)
	if err := os.MkdirAll(e.dir, 0o755); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(e.dir, "seed.yaml")
	if err := os.WriteFile(other, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(other, 0o644); err != nil {
		t.Fatal(err)
	}
	s := e.open()
	defer s.Close()
	if fi, err := os.Stat(other); err != nil || fi.Mode().Perm() != 0o644 {
		t.Errorf("seed.yaml: %v, %v, want 0644", fi.Mode().Perm(), err)
	}
}
