// Package testfd lets tests compare the sets of descriptors a process has
// open, which finds a leak that a count misses (one closed while another is
// leaked) and names it. It lists /proc/self/fd, or /dev/fd where there is no
// /proc (macOS), and identifies each descriptor by what fstat says it is
// (device and inode, and the addresses of a socket that has no inode), so a number that was closed and reused for another
// file is not mistaken for the same one. A test skips where neither
// directory exists.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package testfd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
)

// ID is what a descriptor refers to.
type ID struct {
	Dev, Ino uint64
	// Addr tells sockets apart where fstat cannot (a TCP socket on macOS has
	// no inode); empty for everything else.
	Addr string
	// Name is a description for the failure message: the link target where
	// the system has one.
	Name string
}

// same reports whether a and b are the same file. Name is for people.
func (a ID) same(b ID) bool { return a.Dev == b.Dev && a.Ino == b.Ino && a.Addr == b.Addr }

func (a ID) String() string { return fmt.Sprintf("%s (dev %d, inode %d)", a.Name, a.Dev, a.Ino) }

// Set maps each open descriptor to what it refers to.
type Set map[int]ID

// fdDir is the directory that lists this process's descriptors, or "".
func fdDir() string {
	for _, d := range []string{"/proc/self/fd", "/dev/fd"} {
		if _, err := os.Stat(d); err == nil {
			return d
		}
	}
	return ""
}

// Snapshot is the descriptors open now. The descriptor used to list them is
// left out.
func Snapshot(t testing.TB) Set {
	t.Helper()
	s, err := Take()
	if err != nil {
		t.Skip(err)
	}
	return s
}

// Take is Snapshot for code that has no test to skip: TestMain. It returns
// an error where the system cannot list or identify descriptors.
func Take() (Set, error) {
	dir := fdDir()
	if dir == "" || !canIdentify {
		return nil, errors.New("no /proc/self/fd or /dev/fd to list descriptors with")
	}
	d, err := os.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("cannot list descriptors: %w", err)
	}
	defer d.Close()
	names, err := d.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	self := int(d.Fd())
	s := Set{}
	for _, n := range names {
		fd, err := strconv.Atoi(n)
		if err != nil || fd == self {
			continue
		}
		id, err := identify(fd)
		if err != nil {
			continue // closed since the listing
		}
		if target, err := os.Readlink(filepath.Join(dir, n)); err == nil {
			id.Name = target
		} else {
			id.Name = "fd " + n
		}
		s[fd] = id
	}
	return s, nil
}

// Added is the descriptors in s that before did not have: a number that is
// new, or one that now refers to another file.
func (s Set) Added(before Set) Set {
	added := Set{}
	for fd, id := range s {
		if old, ok := before[fd]; !ok || !old.same(id) {
			added[fd] = id
		}
	}
	return added
}

// Referring is the descriptors that refer to the same file as id.
func (s Set) Referring(id ID) []int {
	var fds []int
	for fd, t := range s {
		if t.same(id) {
			fds = append(fds, fd)
		}
	}
	return fds
}

// IDOf is what c's descriptor refers to, for a test that wants to count the
// descriptors that refer to a socket it owns.
func IDOf(t testing.TB, c syscall.Conn) ID {
	t.Helper()
	rc, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var id ID
	var ierr error
	if err := rc.Control(func(fd uintptr) { id, ierr = identify(int(fd)) }); err != nil {
		t.Fatal(err)
	}
	if ierr != nil {
		t.Skip("cannot identify descriptors here: ", ierr)
	}
	return id
}

// NoneAdded fails the test if descriptors are open that were not in before.
func NoneAdded(t testing.TB, before Set) {
	t.Helper()
	if added := Snapshot(t).Added(before); len(added) > 0 {
		t.Fatalf("descriptors leaked: %v", map[int]ID(added))
	}
}

// Sentinel is a file nothing else refers to: a descriptor for it that is
// received and not closed shows in Snapshot. Attach File to a message,
// Release the test's own copy, and the only reference left is the one in
// flight; WantGone then fails if the receiver kept it.
type Sentinel struct {
	File *os.File
	id   ID
}

// NewSentinel makes a sentinel in the test's temporary directory.
func NewSentinel(t testing.TB) *Sentinel {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "sentinel")
	if err != nil {
		t.Fatal(err)
	}
	id := IDOf(t, f)
	id.Name = f.Name()
	return &Sentinel{File: f, id: id}
}

// Release closes the test's copy.
func (s *Sentinel) Release() { s.File.Close() }

// WantGone fails if a descriptor for the sentinel is open in this process.
func (s *Sentinel) WantGone(t testing.TB) {
	t.Helper()
	if fds := Snapshot(t).Referring(s.id); len(fds) > 0 {
		t.Fatalf("a descriptor attached to a message was kept: %v", fds)
	}
}
