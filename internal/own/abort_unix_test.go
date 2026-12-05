//go:build unix

package own

import (
	"errors"
	"fmt"
	"net"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

// lingerOn reports whether SO_LINGER is on for c's socket: what an abort
// leaves behind.
func lingerOn(t *testing.T, c *Conn) bool {
	t.Helper()
	var on int
	if err := c.s.rc.Control(func(fd uintptr) {
		on, _ = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_LINGER)
	}); err != nil {
		t.Fatal(err)
	}
	return on != 0
}

type neverBlocking struct{ *net.TCPConn }

func (neverBlocking) NeverBlocks() bool { return true }

// A socket whose description another process made blocking is shut down both
// ways (a thread in a write is woken by nothing else), unless the connection
// promises that it never blocks in a system call, as handover's received
// sockets do: that one is aborted, which sets SO_LINGER. (The far side sees
// the reset only when the last descriptor of the description closes, and the
// test's own copy outlives the test.)
func TestAbortOfASocketMadeBlockingDependsOnItsPromiseNeverToBlock(t *testing.T) {
	for _, promise := range []bool{false, true} {
		t.Run(fmt.Sprintf("promise=%v", promise), func(t *testing.T) {
			a, _ := tcpPair(t)
			conntest.MakeBlocking(t, a.(syscall.Conn))
			var c *Conn
			if promise {
				c = Wrap(neverBlocking{a.(*net.TCPConn)})
			} else {
				c = Wrap(a)
			}
			defer c.Close()
			c.Interrupt()
			if lingerOn(t, c) != promise {
				t.Fatalf("SO_LINGER on = %v with promise=%v", !promise, promise)
			}
		})
	}
}

func queueEmpty(c *Conn) bool {
	empty := true
	_ = c.s.rc.Control(func(fd uintptr) { empty = sendQueueEmpty(int(fd)) })
	return empty
}

// An abort resets the connection at once even while another descriptor of the
// same open file description is open, as a plugin's copy of a handed over
// socket is. (Linux: connect to AF_UNSPEC. SO_LINGER alone would wait for the
// last close.)
func TestInterruptResetsTheFarSideWhileADuplicateDescriptorIsOpen(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the immediate reset is implemented and verified on Linux")
	}
	a, far := tcpPair(t)
	rc, err := a.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var dup int
	if err := rc.Control(func(fd uintptr) { dup, err = syscall.Dup(int(fd)) }); err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(dup)
	c := Wrap(a)
	defer c.Close()
	c.Interrupt()
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the reset
	if _, err := far.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("far Read = %v, want ECONNRESET while the duplicate is open", err)
	}
}

// A socket whose write side was closed cleanly is reset by an interrupt when
// nothing is left in its send queue (the reset drops nothing), and shut down
// gracefully when something is.
func TestInterruptOfAHalfClosedSocketResetsOnlyWhenItsSendQueueIsEmpty(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("no send queue to look at")
	}
	t.Run("empty", func(t *testing.T) {
		a, far := tcpPair(t)
		t.Cleanup(func() { far.Close() }) // an unreferenced far end would be closed by the garbage collector
		c := Wrap(a)
		defer c.Close()
		if err := c.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		testwait.For(t, "the FIN to be acknowledged", func() bool { return queueEmpty(c) })
		c.Interrupt()
		if !lingerOn(t, c) {
			t.Fatal("the socket was not reset")
		}
	})
	t.Run("data left", func(t *testing.T) {
		a, far := tcpPair(t)
		t.Cleanup(func() { far.Close() })
		_ = a.(*net.TCPConn).SetWriteBuffer(4096)
		_ = far.(*net.TCPConn).SetReadBuffer(4096)
		c := Wrap(a)
		defer c.Close()
		go func() { _, _ = c.Write(make([]byte, 16<<20)) }() // the far side never reads
		testwait.For(t, "bytes to wait in the send queue", func() bool {
			return !queueEmpty(c)
		})
		if err := c.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		c.Interrupt()
		if lingerOn(t, c) {
			t.Fatal("the socket was reset with unsent data")
		}
	})
}
