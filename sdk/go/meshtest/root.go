package meshtest

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// A unix socket path is limited to 107 bytes on Linux. The longest socket path
// Warren makes under a runtime directory <runtime>/<mesh>/ is
// children/<24 bytes>/serve/<24 bytes>.sock, which is sockSuffix bytes (Warren
// checks it at start and refuses a runtime directory that is too deep).
const (
	maxSockPath = 107
	sockSuffix  = len("children/") + 24 + len("/serve/") + 24 + len(".sock")
)

// rootName is the length of the random name of a scratch root.
const rootName = 6

const (
	// ownerFile is held under an exclusive lock by the test that made a scratch
	// root for as long as the mesh lives. The lock is what says the owner is
	// alive; the file's text only says who it was, for a person who looks.
	ownerFile = "owner"
	// markerFile marks a parent directory as the package's, so that the sweep
	// never takes an unrelated directory of the same name for its own.
	markerFile = ".meshtest"
	// stale is how old a root with no owner file, or an empty one, must be
	// before it is swept: a root being made has none for a moment.
	stale = time.Hour
)

// parents are the directories scratch roots are made in, in the order they
// are tried: under the test's temporary directory, then under /tmp, which is
// short. Each is a directory of its own per user, so that the janitor knows
// where to look.
func parents() []string {
	name := "mt" + strconv.Itoa(os.Getuid())
	out := []string{filepath.Join(os.TempDir(), name)}
	if short := filepath.Join("/tmp", name); short != out[0] { // tmp:ok a short path for unix sockets, the limit is 107 bytes
		out = append(out, short)
	}
	return out
}

// fits reports whether sockets of a mesh of this name fit under a node of a
// root under parent. The runtime directory of a node is <root>/<node> (a node
// has a one byte name).
func fits(parent, mesh string) bool {
	return len(parent)+1+rootName+len("/a/")+len(mesh)+1+sockSuffix <= maxSockPath
}

func maxMesh(parent string) int {
	return maxSockPath - (len(parent) + 1 + rootName + len("/a/") + 1 + sockSuffix)
}

// ownerText says who made a root: the test's process id and start time, its
// PID namespace and the boot. It is for a person who wonders whose a root is;
// the lock on the file, not this text, says whether the owner is alive.
func ownerText() string {
	start, _ := startTime(os.Getpid())
	return fmt.Sprintf("pid %d\nstart %s\npidns %s\nboot %s\n", os.Getpid(), start, pidNamespace(), bootID())
}

// newRoot sweeps the roots of dead tests and makes a scratch root for a mesh of
// this name, with its owner file. It fails the test, saying why each candidate
// directory was not used, when none can be.
func newRoot(t testing.TB, mesh string) (root string, lock *os.File) {
	t.Helper()
	cands := parents()
	for _, p := range cands {
		sweep(p)
	}
	root, lock, err := newRootIn(cands, mesh)
	if err != nil {
		t.Fatalf("meshtest: %v", err)
	}
	return root, lock
}

// newRootIn makes a root under the first of the parents that is usable for a
// mesh of this name. The error lists why each was not.
func newRootIn(parents []string, mesh string) (string, *os.File, error) {
	var why []string
	for _, p := range parents {
		if !fits(p, mesh) {
			fit := "no mesh name fits there, the directory is too deep"
			if n := maxMesh(p); n >= 1 {
				fit = fmt.Sprintf("a mesh name of at most %d bytes fits there", n)
			}
			why = append(why, fmt.Sprintf("%s: sockets of a mesh named %q would pass the %d byte socket path limit (%s)", p, mesh, maxSockPath, fit))
			continue
		}
		root, lock, err := createRoot(p)
		if err != nil {
			why = append(why, fmt.Sprintf("%s: %v", p, err))
			continue
		}
		return root, lock, nil
	}
	return "", nil, fmt.Errorf("no directory for the scratch root of a mesh named %q:\n\t%s\nremove the directory or set TMPDIR, or use a shorter Options.Mesh", mesh, strings.Join(why, "\n\t"))
}

// prepareParent makes the parent directory of roots if need be. It is the
// package's when it is private to this user and carries the marker. A directory
// that exists, holds something and has no marker is somebody else's and is
// refused, with the reason.
func prepareParent(p string) error {
	_, err := os.Lstat(p)
	existed := err == nil
	if err := os.MkdirAll(p, 0o700); err != nil {
		return fmt.Errorf("cannot be made: %v", err)
	}
	if !ownedByUs(p) {
		return errors.New("is not a directory of this user's that others cannot write to (a link, or another owner, or group or world writable); remove it or set TMPDIR")
	}
	marker := filepath.Join(p, markerFile)
	if _, err := os.Lstat(marker); err == nil {
		return nil
	}
	if entries, _ := os.ReadDir(p); existed && len(entries) > 0 {
		return fmt.Errorf("holds files and has no %s marker, so it is not known to be meshtest's: remove it or set TMPDIR", markerFile)
	}
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		return fmt.Errorf("cannot be marked: %v", err)
	}
	return nil
}

// createRoot makes a scratch root under parent and returns it with its owner
// file, which this process holds locked until it closes it (or dies). The file
// is made and locked under another name and renamed into place, so a sweep
// sees the owner file only once it is locked and whole.
func createRoot(parent string) (string, *os.File, error) {
	if err := prepareParent(parent); err != nil {
		return "", nil, err
	}
	for try := 0; try < 100; try++ {
		var b [rootName / 2]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", nil, err
		}
		root := filepath.Join(parent, hex.EncodeToString(b[:]))
		if err := os.Mkdir(root, 0o700); err != nil {
			continue
		}
		tmp := filepath.Join(root, ownerFile+".tmp")
		f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600) // fsutil:ok a private file in a directory this call just made
		if err == nil {
			if err = fsutil.TryLock(f); err == nil {
				if _, err = f.WriteString(ownerText()); err == nil {
					err = os.Rename(tmp, filepath.Join(root, ownerFile))
				}
			}
			if err != nil {
				f.Close()
			}
		}
		if err != nil {
			os.RemoveAll(root)
			return "", nil, err
		}
		return root, f, nil
	}
	return "", nil, fmt.Errorf("no free root name under %s", parent)
}

// sweep removes the scratch roots under parent whose owner is gone: it kills
// the processes that run from under the root, then removes the root. The owner
// is gone when its lock on the owner file can be taken, which is true whatever
// PID namespace or boot the owner was in, since a lock is the kernel's and ends
// with the process (it needs a file system whose locks work, so not a
// temporary directory shared between machines). A root with no owner file, or an
// empty one, is one being made and goes only when it is an hour old.
func sweep(parent string) {
	if !ownedByUs(parent) {
		return
	}
	if _, err := os.Lstat(filepath.Join(parent, markerFile)); err != nil {
		return
	}
	entries, err := os.ReadDir(parent)
	if err != nil {
		return
	}
	for _, e := range entries {
		root := filepath.Join(parent, e.Name())
		if !e.IsDir() || !ownedByUs(root) {
			continue
		}
		old := false
		if fi, err := e.Info(); err == nil {
			old = time.Since(fi.ModTime()) > stale
		}
		f, err := os.Open(filepath.Join(root, ownerFile))
		if err != nil {
			if old {
				removeRoot(root)
			}
			continue
		}
		// Taking the lock is the test: it fails while the owner lives. The lock
		// is held through the removal, so nobody else sweeps the root at once.
		if err := fsutil.TryLock(f); err != nil {
			f.Close()
			continue
		}
		if raw, _ := io.ReadAll(f); len(strings.TrimSpace(string(raw))) == 0 && !old {
			f.Close()
			continue
		}
		removeRoot(root)
		f.Close()
	}
}

func removeRoot(root string) {
	for pass := 0; pass < 10; pass++ {
		if killUnder(root) == 0 {
			break
		}
	}
	os.RemoveAll(root)
}
