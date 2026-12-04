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
package testproc

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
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
	if parent == "" {
		parent = os.TempDir()
	}
	Sweep(parent, prefix)
	dir, err = os.MkdirTemp(parent, prefix)
	if err != nil {
		return "", nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, ownerFile), []byte(selfIdentity()), 0o600); err != nil {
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

// Sweep kills the processes under every parent/prefix* directory whose owner
// is gone, and removes those directories. A directory without an owner file
// is left alone for a minute, since its owner may be about to write it.
func Sweep(parent, prefix string) {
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
		if err != nil {
			if info, err := e.Info(); err != nil || time.Since(info.ModTime()) < time.Minute {
				continue
			}
		} else if alive(string(raw)) {
			continue
		}
		KillUnder(dir)
		_ = os.RemoveAll(dir)
	}
}

// Attach prepares cmd, before Start, so that the kernel kills it when the
// test binary dies (linux only; elsewhere it does nothing).
func Attach(cmd *exec.Cmd) { attach(cmd) }
