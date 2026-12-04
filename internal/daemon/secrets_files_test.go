//go:build unix

package daemon

import (
	"os"
	"path/filepath"
	"testing"
)

// Writing secret files never follows a symlink out of the instance
// directory, replaces what is not a directory, and removes stale entries.
func TestSecretTreeStaysInInstance(t *testing.T) {
	root := tmp(t)
	inst := filepath.Join(root, "i1")
	outside := filepath.Join(root, "outside")
	for _, d := range []string{inst, outside} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// A program replaced secrets/ with a symlink to somewhere else.
	if err := os.Symlink(outside, filepath.Join(inst, "secrets")); err != nil {
		t.Fatal(err)
	}
	files := map[string]map[string][]byte{"db": {"password": []byte("one")}}
	if err := writeSecretTree(inst, files); err != nil {
		t.Fatal(err)
	}
	if ents, _ := os.ReadDir(outside); len(ents) != 0 {
		t.Fatalf("a write followed the symlink: %v", ents)
	}
	fi, err := os.Lstat(filepath.Join(inst, "secrets"))
	if err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		t.Fatalf("secrets/: %v %v", fi, err)
	}
	b, err := os.ReadFile(filepath.Join(inst, "secrets", "db", "password"))
	if err != nil || string(b) != "one" {
		t.Fatalf("value: %q %v", b, err)
	}
	if fi, _ := os.Stat(filepath.Join(inst, "secrets", "db", "password")); fi.Mode().Perm() != 0o600 {
		t.Fatalf("file mode %v", fi.Mode())
	}

	// A value replaced by a symlink to an outside file is replaced, not
	// written through; a stale value and a stale Secret go.
	target := filepath.Join(outside, "target")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	pw := filepath.Join(inst, "secrets", "db", "password")
	_ = os.Remove(pw)
	if err := os.Symlink(target, pw); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inst, "secrets", "db", "stale"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(inst, "secrets", "gone"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(inst, "secrets", "other")); err != nil {
		t.Fatal(err)
	}
	files["db"]["password"] = []byte("two")
	files["other"] = map[string][]byte{"v": []byte("three")}
	if err := writeSecretTree(inst, files); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(target); string(b) != "keep" {
		t.Fatalf("the outside file was written: %q", b)
	}
	if fi, err := os.Lstat(pw); err != nil || !fi.Mode().IsRegular() {
		t.Fatalf("password is not a regular file: %v %v", fi, err)
	}
	if b, _ := os.ReadFile(pw); string(b) != "two" {
		t.Fatalf("password %q", b)
	}
	for _, p := range []string{"secrets/db/stale", "secrets/gone"} {
		if _, err := os.Lstat(filepath.Join(inst, p)); err == nil {
			t.Errorf("%s survived", p)
		}
	}
	if ents, _ := os.ReadDir(outside); len(ents) != 1 {
		t.Fatalf("something was written outside: %v", ents)
	}

	// No file deliveries: secrets/ goes.
	if err := writeSecretTree(inst, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(inst, "secrets")); err == nil {
		t.Fatal("secrets/ survived")
	}
	if b, _ := os.ReadFile(target); string(b) != "keep" {
		t.Fatal("removing secrets/ reached outside")
	}
}
