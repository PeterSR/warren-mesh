//go:build linux

package svc

import (
	"errors"
	"golang.org/x/sys/unix"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

const testUID = "abcdefghijklmnopqrstuvwxyz234567"

func childFixture(t *testing.T) (*tnode, string) {
	t.Helper()
	n := single(t, "host")
	if err := n.reg.Add(Spec{ID: "echo", Allow: rules("*@host")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.AddChild(ChildSpec{Name: "kid", UID: testUID, Revision: "r1", Reach: rules("echo@host")}); err != nil {
		t.Fatal(err)
	}
	return n, filepath.Join(n.rt, "children", "kid")
}

func isSocket(p string) bool {
	fi, err := os.Lstat(p)
	return err == nil && fi.Mode()&os.ModeSocket != 0
}

func TestChildToDirReplacedIsRecreated(t *testing.T) {
	n, kid := childFixture(t)
	sock := filepath.Join(kid, "to", "echo@host.sock")
	testwait.For(t, "to socket", func() bool { return isSocket(sock) })
	outside := t.TempDir()
	// Swap a symlink in for to/ in one step. With a rename and then a
	// symlink, the Registry's own reconciler can recreate the missing to/ in
	// between (it is meant to), and the symlink then finds it there.
	if err := os.Symlink(outside, filepath.Join(kid, "to.new")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Renameat2(unix.AT_FDCWD, filepath.Join(kid, "to.new"), unix.AT_FDCWD, filepath.Join(kid, "to"), unix.RENAME_EXCHANGE); err != nil {
		t.Fatal(err)
	}
	n.reg.mu.Lock()
	n.reg.bump(true)
	n.reg.mu.Unlock()
	testwait.For(t, "to/ recreated", func() bool {
		fi, err := os.Lstat(filepath.Join(kid, "to"))
		return err == nil && fi.IsDir() && isSocket(sock)
	})
	if ents, _ := os.ReadDir(outside); len(ents) != 0 {
		t.Fatal("the replaced entry was followed")
	}
	n.reg.mu.Lock()
	c := n.reg.children["kid"]
	n.reg.mu.Unlock()
	if !c.valid() {
		t.Fatal("the Child was retired by a replaced to/")
	}
	c1, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	c1.Close()
}

func TestChildStaleToSocketsAreCleaned(t *testing.T) {
	n, kid := childFixture(t)
	testwait.For(t, "to socket", func() bool { return isSocket(filepath.Join(kid, "to", "echo@host.sock")) })
	stale := filepath.Join(kid, "to", "gone@host.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: stale, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	ln.Close()
	if !isSocket(stale) {
		t.Fatal("no stale socket")
	}
	n.reg.mu.Lock()
	n.reg.bump(true)
	n.reg.mu.Unlock()
	testwait.For(t, "stale socket removed", func() bool { return !isSocket(stale) })
	if !isSocket(filepath.Join(kid, "to", "echo@host.sock")) {
		t.Fatal("wanted socket removed")
	}
}

func TestRetiredChildDirsAreRemoved(t *testing.T) {
	n, kid := childFixture(t)
	if err := n.reg.RemoveChild("kid"); err != nil {
		t.Fatal(err)
	}
	retired := func() []string {
		ents, _ := os.ReadDir(filepath.Join(n.rt, "children"))
		var out []string
		for _, e := range ents {
			if strings.HasPrefix(e.Name(), ".retired-") {
				out = append(out, e.Name())
			}
		}
		return out
	}
	testwait.For(t, "retired directory removed", func() bool { return len(retired()) == 0 })
	if _, err := os.Lstat(kid); !os.IsNotExist(err) {
		t.Fatal("child directory still there")
	}
	// Leftovers of an earlier run, with a symlink that must not be followed.
	outside := t.TempDir()
	keep := filepath.Join(outside, "keep")
	if err := os.WriteFile(keep, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(n.rt, "children", ".retired-old", "x", "serve")
	if err := os.MkdirAll(old, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(old, "link")); err != nil {
		t.Fatal(err)
	}
	n.reg.PruneRetired()
	testwait.For(t, "retired leftovers removed", func() bool { return len(retired()) == 0 })
	if _, err := os.Stat(keep); err != nil {
		t.Fatal("a symlink was followed:", err)
	}
}

func TestRetiringBigDirKeepsRegistryFree(t *testing.T) {
	n, kid := childFixture(t)
	testwait.For(t, "to socket", func() bool { return isSocket(filepath.Join(kid, "to", "echo@host.sock")) })
	big := filepath.Join(kid, "bigsrc")
	if err := os.Mkdir(big, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100000; i++ {
		f, err := os.Create(filepath.Join(big, "f"+strconv.Itoa(i)))
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	// The test asks whether the lock is busy, not how long a caller waits
	// for it. A wait is stretched by whatever else wants the CPU: under load
	// a goroutine that holds the lock for microseconds can be descheduled
	// holding it for tens of milliseconds, and the wait then measures the
	// scheduler. The share of probes that find the lock taken is the same on
	// a busy machine and an idle one, and a removal that holds the lock
	// would make it nearly all of them.
	var probes, busy atomic.Int64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond): // testwait:ok pacing of a load generator
			}
			probes.Add(1)
			if n.reg.mu.TryLock() {
				n.reg.mu.Unlock()
			} else {
				busy.Add(1)
			}
		}
	}()
	// The big tree takes the place of to/, which is not the directory
	// Warren pinned any more. One atomic exchange: with two renames the
	// Registry's own reconciler can recreate the missing to/ in between
	// (it is meant to), and the second rename then finds it there.
	if err := unix.Renameat2(unix.AT_FDCWD, big, unix.AT_FDCWD, filepath.Join(kid, "to"), unix.RENAME_EXCHANGE); err != nil {
		t.Fatal(err)
	}
	n.reg.syncTo()
	// Removal is paced on purpose: bounded passes with a doubling rest
	// between them, so 100000 entries on a loaded runner under -race can
	// need several of those rests.
	testwait.ForUpTo(t, 2*time.Minute, "retired tree removed", func() bool {
		ents, _ := os.ReadDir(filepath.Join(n.rt, "children"))
		for _, e := range ents {
			if strings.HasPrefix(e.Name(), ".retired-") {
				return false
			}
		}
		return isSocket(filepath.Join(kid, "to", "echo@host.sock"))
	})
	close(stop)
	<-done
	p, b := probes.Load(), busy.Load()
	t.Logf("the Registry lock was taken in %d of %d probes", b, p)
	if p < 20 {
		// Retiring finished before there was much to probe, which is no
		// regression. Only a lock found taken every time is one.
		t.Logf("only %d probes while the tree was retired", p)
		if p >= 5 && b == p {
			t.Fatalf("the Registry lock was taken in every one of %d probes", p)
		}
		return
	}
	if b*4 > p {
		t.Fatalf("the Registry lock was taken in %d of %d probes while retiring a big directory", b, p)
	}
}

func TestGrowingRetiredTreeNoBlock(t *testing.T) {
	n := single(t, "host")
	root := filepath.Join(n.rt, "children")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	// A sandbox that holds a handle at the bottom of a deep chain and keeps
	// making it deeper.
	grown := filepath.Join(root, ".retired-grow")
	if err := os.Mkdir(grown, 0o700); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open(grown, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { unix.Close(fd) }()
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond): // testwait:ok pacing of a load generator
			}
			// Grow in bursts. Under CPU load this goroutine can sit
			// unscheduled for many remover passes; a tree that grows by one
			// level per run then shrinks for real, and the removal is right
			// to call that progress. A burst is far more than a pass takes
			// off, so the tree stays endless however seldom this runs.
			for i := 0; i < 256; i++ {
				if unix.Mkdirat(fd, "d", 0o700) != nil {
					break
				}
				next, err := unix.Openat(fd, "d", unix.O_RDONLY|unix.O_DIRECTORY, 0)
				if err != nil {
					break
				}
				unix.Close(fd)
				fd = next
			}
		}
	}()
	defer func() { close(stop); <-done }()
	testwait.For(t, "deep chain", func() bool {
		d := 0
		for p := grown; ; d++ {
			p = filepath.Join(p, "d")
			if _, err := os.Lstat(p); err != nil {
				return d > 40
			}
		}
	})
	small := filepath.Join(root, ".retired-small")
	if err := os.Mkdir(small, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if err := os.WriteFile(filepath.Join(small, "f"+strconv.Itoa(i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	n.reg.removeRetired(grown)
	n.reg.removeRetired(grown) // queued once
	n.reg.removeRetired(small)
	testwait.For(t, "the other retired tree", func() bool { _, err := os.Lstat(small); return os.IsNotExist(err) })
	// What is promised is not a number of passes, which depends on how the
	// scheduler treats this process, but that removal takes at most half of
	// the wall time and that the Registry stays usable while it runs.
	nanos0, passes0 := n.reg.retirePassNanos.Load(), n.reg.retirePasses.Load()
	begin := time.Now()
	var worst time.Duration
	for time.Since(begin) < 4*time.Second {
		at := time.Now()
		n.reg.mu.Lock()
		waited := time.Since(at)
		n.reg.mu.Unlock()
		worst = max(worst, waited)
		time.Sleep(time.Millisecond) // testwait:ok pacing of a lock-latency probe over a measured window
	}
	wall := time.Since(begin)
	busy := time.Duration(n.reg.retirePassNanos.Load() - nanos0)
	t.Logf("removal took %v of %v (%d passes), registry lock worst %v", busy, wall, n.reg.retirePasses.Load()-passes0, worst)
	// Half, plus one pass that may straddle each end of the window.
	if limit := wall/2 + 2*(retireTurnTime+50*time.Millisecond); busy > limit {
		t.Fatalf("removal passes took %v of %v, want at most %v", busy, wall, limit)
	}
	if worst > time.Second {
		t.Fatalf("the Registry lock was held %v while a tree never ended", worst)
	}
	if _, err := os.Lstat(grown); err != nil {
		t.Fatalf("the endless tree is gone (%v), so the test no longer covers it", err)
	}
	n.reg.retireMu.Lock()
	queued := len(n.reg.retireQ)
	n.reg.retireMu.Unlock()
	if queued > 1 { // 0 while a pass is running
		t.Fatalf("queue %d, want the growing tree only", queued)
	}
}

func TestRetireQueueIsBounded(t *testing.T) {
	n := single(t, "host")
	n.reg.cancel()                    // no remover: the queue only fills
	time.Sleep(50 * time.Millisecond) // testwait:ok needs product hook: the remover goroutine exiting after cancel
	for i := 0; i < retireQueueMax+50; i++ {
		n.reg.removeRetired(filepath.Join(n.rt, "children", ".retired-"+strconv.Itoa(i)))
	}
	n.reg.retireMu.Lock()
	got := len(n.reg.retireQ)
	n.reg.retireMu.Unlock()
	if got > retireQueueMax {
		t.Fatalf("queue grew to %d", got)
	}
}

func TestRetireRemovalHalfCore(t *testing.T) {
	n := single(t, "host")
	root := filepath.Join(n.rt, "children")
	var trees []string
	setup := time.Now()
	for k := 0; k < 4; k++ {
		dir := filepath.Join(root, ".retired-big"+strconv.Itoa(k))
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 30000; i++ {
			f, err := os.Create(filepath.Join(dir, "f"+strconv.Itoa(i)))
			if err != nil {
				t.Fatal(err)
			}
			f.Close()
		}
		trees = append(trees, dir)
	}
	start := time.Now()
	for _, d := range trees {
		n.reg.removeRetired(d)
	}
	// Removal repeats the setup's work (a stat and an unlink per file where
	// the setup made a create and a close) and is paced to half a core, so
	// it needs about twice the setup's time on an idle machine here. On a
	// loaded runner the filesystem can unlink several times slower than it
	// creates (one run needed over 4x the setup of 5s), so the limit is a
	// generous ceiling and not a speed check: pacing is checked below, and a
	// stall is caught directly, since the remover backs off (attempts) only
	// when it judges a tree not to be going away, which these never are.
	limit := max(60*time.Second, 12*start.Sub(setup))
	testwait.ForUpTo(t, limit, "all trees removed", func() bool {
		n.reg.retireMu.Lock()
		for _, it := range n.reg.retireQ {
			if it.attempts > 0 {
				n.reg.retireMu.Unlock()
				t.Fatalf("removal of %s backed off as if stuck", it.path)
			}
		}
		n.reg.retireMu.Unlock()
		for _, d := range trees {
			if _, err := os.Lstat(d); !os.IsNotExist(err) {
				return false
			}
		}
		return true
	})
	wall := time.Since(start)
	busy := time.Duration(n.reg.retirePassNanos.Load())
	if float64(busy) > 0.55*float64(wall) {
		t.Fatalf("passes took %v of %v", busy, wall)
	}
}

// Retiring a child interrupts the streams it has open: the pipe ends, the
// child's end of it closes, and the slot it held is given back, though the
// service never answers and the child never closes.
func TestRetiringAChildEndsItsOpenStreams(t *testing.T) {
	n := single(t, "host")
	if err := n.reg.Add(Spec{ID: "echo", Allow: rules("-@kid.host")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.AddChild(ChildSpec{Name: "kid", UID: testUID, Revision: "r1", Reach: rules("echo@host")}); err != nil {
		t.Fatal(err)
	}
	kid := filepath.Join(n.rt, "children", "kid")
	held := make(chan struct{}, 1)
	serveIn(t, n, "echo", func(in inbound, c net.Conn) {
		defer c.Close()
		held <- struct{}{}
		_, _ = io.Copy(io.Discard, c) // silent: holds the stream until it ends
	})
	present(t, n, "echo")
	sock := filepath.Join(kid, "to", "echo@host.sock")
	testwait.For(t, "to socket", func() bool { return isSocket(sock) })
	waitDir(t, n, "echo@host", true)
	n.reg.mu.Lock()
	c := n.reg.children["kid"]
	n.reg.mu.Unlock()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	testwait.Recv(t, held, "the service to take the stream")
	slots := func() int {
		c.out.mu.Lock()
		defer c.out.mu.Unlock()
		return c.out.n
	}
	testwait.For(t, "the child's slot to be taken", func() bool { return slots() == 1 })
	testwait.For(t, "the stream to be tracked by the child", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.streams) == 1
	})

	// Retire it as the registry does, but without the directory change that
	// would also make the grant watch interrupt the stream: only close ends it.
	c.close()
	_ = conn.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the stream
	if _, err := io.ReadAll(conn); err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("the child's stream did not end: %v", err)
	}
	testwait.For(t, "the child's slot to come back", func() bool { return slots() == 0 })
}

// A child's set of open streams holds each one only while it is open.
func TestChildStreamSetForgetsEndedStreams(t *testing.T) {
	n := single(t, "host")
	if err := n.reg.Add(Spec{ID: "echo", Allow: rules("-@kid.host")}); err != nil {
		t.Fatal(err)
	}
	if err := n.reg.AddChild(ChildSpec{Name: "kid", UID: testUID, Revision: "r1", Reach: rules("echo@host")}); err != nil {
		t.Fatal(err)
	}
	serveIn(t, n, "echo", func(in inbound, c net.Conn) { defer c.Close(); _, _ = io.Copy(io.Discard, c) })
	present(t, n, "echo")
	sock := filepath.Join(n.rt, "children", "kid", "to", "echo@host.sock")
	testwait.For(t, "to socket", func() bool { return isSocket(sock) })
	waitDir(t, n, "echo@host", true)
	n.reg.mu.Lock()
	c := n.reg.children["kid"]
	n.reg.mu.Unlock()
	streams := func() int {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.streams)
	}
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the stream to be tracked", func() bool { return streams() == 1 })
	_ = conn.(*net.UnixConn).CloseWrite() // the service sees the end and closes
	_, _ = io.ReadAll(conn)
	conn.Close()
	testwait.For(t, "the ended stream to leave the child's set", func() bool { return streams() == 0 })
}
