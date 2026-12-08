// Package testproc keeps the processes that end to end tests start from
// outliving the test binary. A test that is killed (a timeout, SIGINT, a
// crash) runs no cleanup, so its supervisors, nodes and plugins would keep
// running. Three things stop that:
//
//   - Attach makes the kernel kill a direct child when the test binary dies
//     (linux).
//   - Dir makes a directory marked with the test binary's identity. Cleanup
//     kills every process that runs from that directory or names it in its
//     environment, which covers grandchildren in their own process groups.
//   - A small watchdog process per directory waits for the test binary to
//     die and then kills what still runs under the directory (linux).
//   - Each Dir call, and Sweep, first kill the processes of directories whose
//     test binary is gone, in case a watchdog was killed too.
//
// Only processes of this user can be signalled, and only processes tied to a
// directory with a dead owner, or to this test's own directory, are touched,
// so tests running in parallel do not disturb each other.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package testproc

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const ownerFile = ".testproc-owner"

// Dir makes a fresh directory parent/prefix<random>, owned by this test
// binary, after sweeping stale ones of the same prefix. Its cleanup kills
// what runs under it and removes it. An empty parent means os.TempDir().
func Dir(tb testing.TB, parent, prefix string) string {
	tb.Helper()
	dir, release, err := MkdirOwned(parent, prefix)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(release)
	return dir
}

// MkdirOwned is Dir without a test, for TestMain. release kills what runs
// under the directory, removes it and stops its watchdog.
func MkdirOwned(parent, prefix string) (dir string, release func(), err error) {
	if err := checkPrefix(prefix); err != nil {
		return "", nil, err
	}
	if parent == "" {
		parent = os.TempDir()
	}
	Sweep(parent, prefix)
	dir, err = os.MkdirTemp(parent, prefix)
	if err != nil {
		return "", nil, err
	}
	// The owner file appears whole or not at all: a concurrent Sweep that
	// read it half written (empty) would take a live run for a dead one.
	tmp := filepath.Join(dir, ownerFile+".tmp")
	if err := os.WriteFile(tmp, []byte(selfIdentity()), 0o600); err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, err
	}
	if err := os.Rename(tmp, filepath.Join(dir, ownerFile)); err != nil {
		_ = os.RemoveAll(dir)
		return "", nil, err
	}
	stop := watch(dir)
	return dir, func() {
		KillUnder(dir)
		_ = os.RemoveAll(dir)
		stop()
	}, nil
}

// checkPrefix refuses a prefix that is not distinctive: Sweep acts on the
// directories that carry the owner file, but a prefix such as "i" would still
// make every directory of that name in a shared temporary directory look like
// a candidate. A prefix has at least 3 bytes and starts with "w" (for
// Warren: "wi-", "wdnode-").
func checkPrefix(prefix string) error {
	if len(prefix) < 3 || prefix[0] != 'w' {
		return fmt.Errorf("testproc: prefix %q is not distinctive: use 3 or more bytes starting with w, such as %q", prefix, "wname-")
	}
	return nil
}

// Sweep kills the processes under every parent/prefix* directory that carries
// an owner file whose owner is gone, and removes those directories. A
// directory without an owner file is never ours and is left alone whatever its
// name and age, and so is a prefix that is not distinctive.
func Sweep(parent, prefix string) {
	if checkPrefix(prefix) != nil {
		return
	}
	if parent == "" {
		parent = os.TempDir()
	}
	entries, err := os.ReadDir(parent)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), prefix) {
			continue
		}
		dir := filepath.Join(parent, e.Name())
		raw, err := os.ReadFile(filepath.Join(dir, ownerFile))
		if err != nil || alive(string(raw)) {
			continue
		}
		KillUnder(dir)
		_ = os.RemoveAll(dir)
	}
}

// Attach prepares cmd, before Start, so that the kernel kills it when the
// test binary dies (linux only; elsewhere it does nothing).
func Attach(cmd *exec.Cmd) { attach(cmd) }
