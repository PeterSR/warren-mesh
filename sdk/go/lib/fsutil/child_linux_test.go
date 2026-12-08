package fsutil

import (
	"context"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestChildDialChecksSocketInode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "svc.sock")
	outside := filepath.Join(dir, "outside.sock")
	open := func(path string) *net.UnixListener {
		t.Helper()
		ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		return ln
	}
	original, decoy := open(path), open(outside)
	handle, err := OpenChildDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := handle.dial(ctx, "svc.sock", func() {
		if err := os.Rename(outside, path); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = original.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net deadline, scaled
	accepted, err := original.AcceptUnix()
	if err != nil {
		t.Fatalf("the checked socket received no connection: %v", err)
	}
	accepted.Close()
	_ = decoy.SetDeadline(time.Now().Add(20 * time.Millisecond)) // testwait:ok negative check, the replacement socket must receive nothing
	if c, err := decoy.AcceptUnix(); err == nil {
		c.Close()
		t.Fatal("the replacement socket received the connection")
	}
}

func TestWatchCoalescesBursts(t *testing.T) {
	dir := t.TempDir()
	handle, err := OpenChildDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	var calls atomic.Int32
	w := handle.Watch(func() { calls.Add(1) })
	if w == nil {
		t.Skip("no inotify")
	}
	defer w.Close()
	start := time.Now()
	for i := 0; time.Since(start) < 500*time.Millisecond; i++ {
		_ = os.WriteFile(filepath.Join(dir, fmt.Sprint("f", i%50)), nil, 0o600)
	}
	time.Sleep(300 * time.Millisecond) // testwait:ok lets the watcher flush its trailing coalesced report; needs product hook (a signal that the watch is idle)
	if n := calls.Load(); n == 0 || n > 10 {
		t.Fatalf("%d reports for a 500ms burst, want a few", n)
	}
}

func TestRemoveTreeDeepChainWithFewFds(t *testing.T) {
	root := filepath.Join(t.TempDir(), "retired")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3000; i++ {
		if err := unix.Mkdirat(fd, "d", 0o700); err != nil {
			t.Fatal(err)
		}
		next, err := unix.Openat(fd, "d", unix.O_RDONLY|unix.O_DIRECTORY, 0)
		if err != nil {
			t.Fatal(err)
		}
		unix.Close(fd)
		fd = next
	}
	unix.Close(fd)
	var old unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &old); err != nil {
		t.Fatal(err)
	}
	low := unix.Rlimit{Cur: 100, Max: old.Max}
	if err := unix.Setrlimit(unix.RLIMIT_NOFILE, &low); err != nil {
		t.Skip("cannot lower RLIMIT_NOFILE")
	}
	for passes := 0; ; passes++ {
		var res RemoveResult
		res, err = RemoveTreeStep(root, RemoveBudget{})
		if err != nil || res.Done {
			break
		}
		if passes > 500 {
			err = errors.New("no end to the removal")
			break
		}
	}
	_ = unix.Setrlimit(unix.RLIMIT_NOFILE, &old)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("the tree is still there: %v", err)
	}
}

func TestRemoveTreeStepIsBounded(t *testing.T) {
	root := t.TempDir()
	for i := 0; i < 100; i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprint("f", i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	res, err := RemoveTreeStep(root, RemoveBudget{Entries: 30})
	if err != nil || res.Done || !res.Exhausted || res.Removed != 30 {
		t.Fatalf("%+v %v", res, err)
	}
	res, err = RemoveTreeStep(root, RemoveBudget{})
	if err != nil || !res.Done {
		t.Fatalf("%+v %v", res, err)
	}
}
