package meshtest

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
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
	// ownerFile records who made a scratch root.
	ownerFile = "owner"
	// markerFile marks a parent directory as the package's, so that the sweep
	// never takes an unrelated directory of the same name for its own.
	markerFile = ".meshtest"
	// stale is how old a root without a readable owner file must be before it is
	// swept: a root being made has none for a moment.
	stale = time.Hour
	// foreign is how old a root of another PID namespace or boot must be before
	// it is removed, without a look at its processes.
	foreign = 24 * time.Hour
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

// owner identifies the test process that made a root. The pid and its start
// time name one process for good; the PID namespace and the boot id say whose
// process ids they are, so that a test in a container that shares the
// temporary directory, or one from before a reboot, is never taken for dead.
type owner struct {
	pid           int
	start         string
	pidNS, bootID string
}

func (o owner) String() string {
	return fmt.Sprintf("%d %s %s %s\n", o.pid, o.start, o.pidNS, o.bootID)
}

func currentOwner() (owner, error) {
	start, ok := startTime(os.Getpid())
	if !ok {
		return owner{}, errors.New("meshtest: cannot read the start time of this process")
	}
	ns, boot := pidNamespace(), bootID()
	if ns == "" || boot == "" {
		return owner{}, errors.New("meshtest: cannot read the PID namespace or the boot id")
	}
	return owner{pid: os.Getpid(), start: start, pidNS: ns, bootID: boot}, nil
}

// parseOwner reads an owner file; ok is false for one that is empty, short or
// garbled.
func parseOwner(content string) (owner, bool) {
	f := strings.Fields(content)
	if len(f) != 4 {
		return owner{}, false
	}
	pid, err := strconv.Atoi(f[0])
	if err != nil || pid <= 0 {
		return owner{}, false
	}
	return owner{pid: pid, start: f[1], pidNS: f[2], bootID: f[3]}, true
}

// alive reports whether the process the owner names runs, with the start time
// recorded (a reused process id does not count).
func (o owner) alive() bool {
	start, ok := startTime(o.pid)
	return ok && start == o.start
}

// newRoot sweeps the roots of dead tests and makes a scratch root for a mesh of
// this name, with its owner file. It fails the test, saying why each candidate
// directory was not used, when none can be.
func newRoot(t testing.TB, mesh string) string {
	t.Helper()
	cands := parents()
	for _, p := range cands {
		sweep(p)
	}
	root, err := newRootIn(cands, mesh)
	if err != nil {
		t.Fatalf("meshtest: %v", err)
	}
	return root
}

// newRootIn makes a root under the first of the parents that is usable for a
// mesh of this name. The error lists why each was not.
func newRootIn(parents []string, mesh string) (string, error) {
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
		root, err := createRoot(p)
		if err != nil {
			why = append(why, fmt.Sprintf("%s: %v", p, err))
			continue
		}
		return root, nil
	}
	return "", fmt.Errorf("no directory for the scratch root of a mesh named %q:\n\t%s\nremove the directory or set TMPDIR, or use a shorter Options.Mesh", mesh, strings.Join(why, "\n\t"))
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

// createRoot makes a scratch root under parent. The owner file is written
// under another name and renamed into place, so a sweep sees the whole of it or
// none of it.
func createRoot(parent string) (string, error) {
	me, err := currentOwner()
	if err != nil {
		return "", err
	}
	if err := prepareParent(parent); err != nil {
		return "", err
	}
	for try := 0; try < 100; try++ {
		var b [rootName / 2]byte
		if _, err := rand.Read(b[:]); err != nil {
			return "", err
		}
		root := filepath.Join(parent, hex.EncodeToString(b[:]))
		if err := os.Mkdir(root, 0o700); err != nil {
			continue
		}
		tmp := filepath.Join(root, ownerFile+".tmp")
		err := os.WriteFile(tmp, []byte(me.String()), 0o600)
		if err == nil {
			err = os.Rename(tmp, filepath.Join(root, ownerFile))
		}
		if err != nil {
			os.RemoveAll(root)
			return "", err
		}
		return root, nil
	}
	return "", fmt.Errorf("no free root name under %s", parent)
}

// sweep removes the scratch roots under parent whose owner is gone: it kills
// the processes that run from under the root, then removes the root. It judges
// only roots made in this PID namespace and since this boot; the rest are left
// alone until they are a day old, and then removed without a kill. A root with no readable owner file is one being made, and goes
// only when it is an hour old.
func sweep(parent string) {
	me, err := currentOwner()
	if err != nil || !ownedByUs(parent) {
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
		raw, _ := os.ReadFile(filepath.Join(root, ownerFile))
		o, ok := parseOwner(string(raw))
		if !ok {
			if fi, err := e.Info(); err == nil && time.Since(fi.ModTime()) > stale {
				removeRoot(root)
			}
			continue
		}
		if o.pidNS != me.pidNS || o.bootID != me.bootID {
			// Not ours to judge, but not forever: a root from an earlier boot, or
			// from a PID namespace that has gone, is removed when it is old. Its
			// processes are not looked for, since this host cannot see them.
			if fi, err := e.Info(); err == nil && time.Since(fi.ModTime()) > foreign {
				os.RemoveAll(root)
			}
			continue
		}
		if o.alive() {
			continue
		}
		removeRoot(root)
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
