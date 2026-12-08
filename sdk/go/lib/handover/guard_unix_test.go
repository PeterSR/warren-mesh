//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testfd"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// guardedPair is a unix pair whose b end is read through the wrapper that
// closes descriptors, built here on every system (Guard is the identity on
// Linux, whose kernel does it).
func guardedPair(t *testing.T) (a *net.UnixConn, g net.Conn) {
	t.Helper()
	a, b := unixPair(t)
	return a, newGuarded(b)
}

// attach writes msg on c with a descriptor for the sentinel's file.
func attach(t *testing.T, c *net.UnixConn, msg string, s *testfd.Sentinel) {
	t.Helper()
	testfd.Attach(t, c, msg, s.File)
}

// The core of the reader, fed by a real recvmsg that keeps descriptors
// (recvPlain, as on macOS), closes what arrives, whatever the system would
// have done itself.
func TestReadDiscardingClosesWhatArrives(t *testing.T) {
	a, b := unixPair(t)
	rc, err := b.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	sent := testfd.NewSentinel(t)
	defer sent.Release()
	attach(t, a, "hello", sent)
	sent.Release()
	buf := make([]byte, 16)
	n, err := readDiscarding(rc, buf, recvPlain)
	if err != nil || string(buf[:n]) != "hello" {
		t.Fatalf("read %q, %v", buf[:n], err)
	}
	sent.WantGone(t)
	a.Close()
	if n, err := readDiscarding(rc, buf, recvPlain); n != 0 || err != io.EOF {
		t.Fatalf("at the end: %d, %v (want 0, io.EOF itself)", n, err)
	}
}

// A message of descriptors and no bytes is not an end of stream, and an
// error is never a negative count.
func TestReadDiscardingEdgeCases(t *testing.T) {
	_, b := unixPair(t)
	rc, err := b.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(t.TempDir(), "x")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	dup := func() []byte {
		fd, err := syscall.Dup(int(f.Fd()))
		if err != nil {
			t.Fatal(err)
		}
		return syscall.UnixRights(fd)
	}
	before := testfd.Snapshot(t)
	calls := 0
	recv := func(fd int, p, oob []byte) (int, int, int, error) {
		calls++
		switch calls {
		case 1: // descriptors, no bytes
			return 0, copy(oob, dup()), 0, nil
		case 2:
			p[0] = 'x'
			return 1, 0, 0, nil
		}
		return -1, 0, 0, syscall.ECONNRESET // a failed recvmsg reports -1
	}
	buf := make([]byte, 4)
	if n, err := readDiscarding(rc, buf, recv); n != 1 || err != nil {
		t.Fatalf("read after descriptors without bytes: %d, %v", n, err)
	}
	if n, err := readDiscarding(rc, buf, recv); n != 0 || !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("failed read: %d, %v, want 0 and the error", n, err)
	}
	if n, err := readDiscarding(rc, nil, recv); n != 0 || err != nil {
		t.Fatalf("empty read: %d, %v", n, err)
	}
	testfd.NoneAdded(t, before)
}

// The wrapper behaves as the connection does where it matters: bytes in
// order, io.EOF unwrapped, half close, deadlines, Close waking a read.
func TestGuardedConnConformance(t *testing.T) {
	t.Run("bytes and descriptors", func(t *testing.T) {
		a, g := guardedPair(t)
		sent := testfd.NewSentinel(t)
		defer sent.Release()
		attach(t, a, "one", sent)
		sent.Release()
		io.WriteString(a, "two")
		buf := make([]byte, 6)
		if _, err := io.ReadFull(g, buf); err != nil || string(buf) != "onetwo" {
			t.Fatalf("read %q, %v", buf, err)
		}
		sent.WantGone(t)
	})
	t.Run("end of stream is io.EOF", func(t *testing.T) {
		a, g := guardedPair(t)
		a.Close()
		if n, err := g.Read(make([]byte, 4)); n != 0 || err != io.EOF {
			t.Fatalf("%d, %v", n, err)
		}
	})
	t.Run("half close", func(t *testing.T) {
		a, g := guardedPair(t)
		cw, ok := g.(interface{ CloseWrite() error })
		if !ok {
			t.Fatal("no CloseWrite")
		}
		if err := cw.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		if b, err := io.ReadAll(a); err != nil || len(b) != 0 {
			t.Fatalf("peer read %q, %v, want its end", b, err)
		}
		io.WriteString(a, "still")
		buf := make([]byte, 5)
		if _, err := io.ReadFull(g, buf); err != nil || string(buf) != "still" {
			t.Fatalf("read after CloseWrite: %q, %v", buf, err)
		}
	})
	t.Run("read deadline", func(t *testing.T) {
		_, g := guardedPair(t)
		g.SetReadDeadline(time.Now().Add(50 * time.Millisecond)) // testwait:ok the deadline under test
		n, err := g.Read(make([]byte, 4))
		var ne net.Error
		if n != 0 || !errors.As(err, &ne) || !ne.Timeout() || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("%d, %v, want a timeout", n, err)
		}
		g.SetReadDeadline(time.Time{})
		a, g2 := guardedPair(t)
		io.WriteString(a, "ok")
		if n, err := g2.Read(make([]byte, 4)); n != 2 || err != nil {
			t.Fatalf("read after a cleared deadline: %d, %v", n, err)
		}
	})
	t.Run("Close wakes a blocked read", func(t *testing.T) {
		_, g := guardedPair(t)
		res := make(chan error, 1)
		go func() {
			n, err := g.Read(make([]byte, 4))
			if n != 0 {
				err = errors.New("count after a close is not 0")
			}
			res <- err
		}()
		time.Sleep(20 * time.Millisecond) // testwait:ok lets the read block; a close before it blocks also ends it
		g.Close()
		err, _ := testwait.Recv(t, res, "the read to end")
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("read after close: %v, want net.ErrClosed", err)
		}
	})
	t.Run("the handover goes around the guard", func(t *testing.T) {
		plugin, warren := guardedPair(t)
		pc, wc := tcpPair(t)
		defer pc.Close()
		defer wc.Close()
		if !Possible(plugin, pc) || !Possible(warren, pc) {
			t.Fatal("a guarded connection must still be possible to hand over on")
		}
		if u, ok := Unix(warren); !ok || u == nil {
			t.Fatal("Unix does not see through the guard")
		}
		errc := make(chan error, 1)
		go func() {
			if err := WriteAsk(warren); err != nil {
				errc <- err
				return
			}
			nc, err := Receive(warren, time.Now().Add(testwait.Timeout())) // testwait:ok the receive's own deadline, as a safety net
			if err == nil {
				nc.Close()
			}
			errc <- err
		}()
		if err := ReadAsk(plugin); err != nil {
			t.Fatal(err)
		}
		if err := Send(plugin, pc); err != nil {
			t.Fatal(err)
		}
		if err, _ := testwait.Recv(t, errc, "the receive"); err != nil {
			t.Fatalf("Receive through the guard: %v", err)
		}
	})
}
