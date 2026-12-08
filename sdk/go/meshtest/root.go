package meshtest

import (
	"crypto/rand"
	"encoding/hex"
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

// newRoot sweeps the roots of dead tests and makes a scratch root for a mesh of
// this name, with its owner file. It fails the test when the mesh name leaves
// no room for sockets anywhere.
func newRoot(t testing.TB, mesh string) string {
	t.Helper()
	cands := parents()
	for _, p := range cands {
		sweep(p)
	}
	for _, p := range cands {
		if !fits(p, mesh) {
			continue
		}
		if err := os.MkdirAll(p, 0o700); err != nil {
			continue
		}
		if !ownedByUs(p) {
			continue
		}
		for try := 0; try < 100; try++ {
			var b [rootName / 2]byte
			if _, err := rand.Read(b[:]); err != nil {
				t.Fatal(err)
			}
			root := filepath.Join(p, hex.EncodeToString(b[:]))
			if err := os.Mkdir(root, 0o700); err != nil {
				continue
			}
			start, _ := startTime(os.Getpid())
			if err := os.WriteFile(filepath.Join(root, ownerFile), []byte(fmt.Sprintf("%d %s\n", os.Getpid(), start)), 0o600); err != nil {
				os.RemoveAll(root)
				t.Fatalf("meshtest: %v", err)
			}
			return root
		}
	}
	t.Fatalf("meshtest: the mesh name %q is too long for the socket paths of this host: sockets under %s would pass the %d byte limit; use a shorter Options.Mesh (at most %d bytes fits)",
		mesh, cands[len(cands)-1], maxSockPath, maxMesh(cands[len(cands)-1]))
	return ""
}

func maxMesh(parent string) int {
	return maxSockPath - (len(parent) + 1 + rootName + len("/a/") + 1 + sockSuffix)
}

// ownerFile records who made a scratch root: "<pid> <start time>".
const ownerFile = "owner"

// sweep removes the scratch roots under parent whose owner is gone: it kills
// the processes that run from under the root, then removes the root. A root
// without an owner file is one that was being made, and goes when it is an
// hour old.
func sweep(parent string) {
	entries, err := os.ReadDir(parent)
	if err != nil {
		return
	}
	for _, e := range entries {
		root := filepath.Join(parent, e.Name())
		if !e.IsDir() || !ownedByUs(root) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(root, ownerFile))
		if err != nil {
			if fi, err := e.Info(); err == nil && time.Since(fi.ModTime()) > time.Hour {
				removeRoot(root)
			}
			continue
		}
		if ownerAlive(string(raw)) {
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

// ownerAlive reports whether the process an owner file names runs, with the
// start time the file recorded (a reused process id does not count).
func ownerAlive(content string) bool {
	f := strings.Fields(content)
	if len(f) != 2 {
		return false
	}
	pid, err := strconv.Atoi(f[0])
	if err != nil {
		return false
	}
	start, ok := startTime(pid)
	return ok && start == f[1]
}
