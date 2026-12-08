//go:build linux || darwin

package fsutil

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A cached sum is used only while the file is the same: rewritten in place
// (same size) or replaced, the file is read again.
func TestSHA256FileCached(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "exe")
	// Files that changed just now are cached, except where said.
	settled = 0
	t.Cleanup(func() { settled = 2 * time.Second })
	write := func(p, content string) {
		t.Helper()
		if err := os.WriteFile(p, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want string) {
		t.Helper()
		got, err := SHA256FileCached(path)
		if err != nil {
			t.Fatal(err)
		}
		if want == "" {
			want, _ = SHA256File(path)
		}
		if got != want {
			t.Fatalf("cached sum %s, want %s", got, want)
		}
	}
	plant := func() {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		key, ok := openFileKey(f)
		hashCache.Lock()
		_, cached := hashCache.sums[key]
		if cached {
			hashCache.sums[key] = "planted"
		}
		hashCache.Unlock()
		if !ok || !cached {
			t.Fatal("the sum was not cached")
		}
	}
	write(path, "one")
	check("")
	// A hit returns the cached sum without reading the file.
	plant()
	check("planted")
	// Rewritten in place with the same size, even with the same
	// modification time: the change time moves, and the file is read again.
	// (On a kernel with coarse file times the rewrite is repeated until
	// the change time has moved, which is what makes it another file.)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	was := ctime(t, path)
	testwait.For(t, "the change time to move", func() bool {
		write(path, "two")
		return ctime(t, path) != was
	})
	if err := os.Chtimes(path, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	check("")
	// Replaced by rename: another inode, read again.
	write(filepath.Join(dir, "new"), "six")
	if err := os.Rename(filepath.Join(dir, "new"), path); err != nil {
		t.Fatal(err)
	}
	check("")
	plant()
	// A file that changed within settled is never cached.
	settled = time.Hour
	// (Again repeated until the change time has moved: on coarse file times
	// a same-size rewrite within the second is the same key, which the
	// planted sum would answer. In use a sum is kept only for a file that
	// last changed settled ago, so its next change always moves the key.)
	was = ctime(t, path)
	testwait.For(t, "the change time to move", func() bool {
		write(path, "ten")
		return ctime(t, path) != was
	})
	check("")
	f, _ := os.Open(path)
	key, _ := openFileKey(f)
	f.Close()
	hashCache.Lock()
	_, cached := hashCache.sums[key]
	hashCache.Unlock()
	if cached {
		t.Fatal("a file that just changed was cached")
	}
}

func ctime(t *testing.T, path string) int64 {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	key, ok := openFileKey(f)
	if !ok {
		t.Fatal("no file key")
	}
	return key.ctime
}
