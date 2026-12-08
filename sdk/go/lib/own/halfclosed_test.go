//go:build linux || darwin

package own

import (
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// zeros64k is what the suites write when the content does not matter: one
// buffer for all of them, as a Write only reads it. (A suite of thousands of
// trials that made its own would run the garbage collector, which the leak
// check of the package must not see run.)
var zeros64k = make([]byte, 1<<16)

// fillOnce writes to c until the kernel takes no more, and returns what it took.
func fillOnce(c *Conn) (written int) {
	_ = c.s.rc.Write(func(fd uintptr) bool {
		for {
			n, err := syscall.Write(int(fd), zeros64k)
			written += max(n, 0)
			if err != nil {
				return true
			}
		}
	})
	return written
}

// A socket whose write side was closed cleanly is reset by an interrupt when
// nothing is left in its send queue (the reset drops nothing), and shut down
// gracefully when something is.
func TestInterruptOfAHalfClosedSocketResetsOnlyWhenItsSendQueueIsEmpty(t *testing.T) {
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
		_ = c.Close()
		// What the far side sees: its FIN came first, and the reset after it
		// takes the connection to CLOSE (a graceful close would leave it in
		// CLOSE_WAIT, which a read cannot tell from the reset).
		testwait.For(t, "the far side to see the reset", func() bool { return tcpState(t, far) == tcpClose })
	})
	t.Run("data left", func(t *testing.T) {
		if !kernelQueue {
			t.Skip("a loopback pair on this system keeps no unread data in the sender's queue; the order suite runs this branch through the seam")
		}
		a, far := tcpPair(t)
		t.Cleanup(func() { far.Close() })
		c := Wrap(a)
		defer c.Close()
		written := 0
		written += fillQueue(t, c) // until the kernel takes no more and the far side's window is shut
		if err := c.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		c.Interrupt()
		if lingerOn(t, c) {
			t.Fatal("the socket was reset with unsent data")
		}
		_ = c.Close()
		// Everything written arrives, and ends cleanly.
		_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
		got, err := io.ReadAll(far)
		if err != nil || len(got) != written {
			t.Fatalf("far read %d of %d bytes, %v", len(got), written, err)
		}
	})
}

// gateTCP is a TCP connection whose half close waits for the test between
// "CloseWrite got to the socket" and returning nil without touching the socket
// (the reset of an Interrupt would make a real shutdown fail, and the error path
// would then hide the check this is for: the one after the call, under the lock).
type gateTCP struct {
	*net.TCPConn
	entered chan struct{}
	release chan struct{}
}

func (g gateTCP) CloseWrite() error {
	close(g.entered)
	<-g.release
	return nil
}

// The two outcomes of CloseWrite racing Interrupt, each made to happen by
// construction: the Interrupt lands inside the CloseWrite, or after it. (The
// order suite checks every interleaving; these two run on the real code
// without hooks, and fail on a flag written without the lock under -race.)
func TestInterruptLandingInsideACloseWriteMakesItReturnErrInterrupted(t *testing.T) {
	a, far := tcpPair(t)
	t.Cleanup(func() { _ = far.(*net.TCPConn).SetLinger(0); far.Close() })
	g := gateTCP{TCPConn: a.(*net.TCPConn), entered: make(chan struct{}), release: make(chan struct{})}
	c := Wrap(g)
	defer c.Close()
	written := fillQueue(t, c)
	res := make(chan error, 1)
	go func() { res <- c.CloseWrite() }()
	testwait.Closed(t, g.entered, "CloseWrite to get to the socket")
	c.Interrupt()
	close(g.release) // the half close reports success, after the Interrupt
	if err, _ := testwait.Recv(t, res, "CloseWrite to end"); !errors.Is(err, ErrInterrupted) {
		t.Fatalf("CloseWrite = %v, want ErrInterrupted: nil would promise what the reset dropped", err)
	}
	_ = c.Close()
	if kernelQueue {
		// The queue was reset away: the far side sees the reset.
		_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
		got, err := io.ReadAll(far)
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("the far side read %d of %d bytes and then %v, want a reset", len(got), written, err)
		}
	}
}

func TestInterruptAfterACloseWriteKeepsItsQueue(t *testing.T) {
	if !kernelQueue {
		t.Skip("a loopback pair on this system keeps no unread data in the sender's queue; the order suite runs this branch through the seam")
	}
	a, far := tcpPair(t)
	t.Cleanup(func() { _ = far.(*net.TCPConn).SetLinger(0); far.Close() })
	c := Wrap(a)
	defer c.Close()
	written := fillQueue(t, c)
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	c.Interrupt()
	_ = c.Close()
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
	got, err := io.ReadAll(far)
	if err != nil || len(got) != written {
		t.Fatalf("the far side read %d of %d bytes, %v", len(got), written, err)
	}
}

// CloseWrite and Interrupt released together on the real scheduler, with data
// queued: whichever wins, a nil means everything arrives, and anything else is
// ErrInterrupted. Which one wins is not asserted: the two tests above and the
// order suite make each happen; this runs the code concurrently for the race
// detector.
func TestCloseWriteRacingInterruptKeepsWhatItPromised(t *testing.T) {
	const runs = 100
	for i := 0; i < runs; i++ {
		a, far := tcpPair(t)
		if kernelQueue {
			_ = a.(*net.TCPConn).SetWriteBuffer(32 << 10) // small buffers: little data to queue and to read back
			_ = far.(*net.TCPConn).SetReadBuffer(32 << 10)
		}
		c := Wrap(a)
		written := fillQueue(t, c)
		start := make(chan struct{})
		var werr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); <-start; werr = c.CloseWrite() }()
		go func() { defer wg.Done(); <-start; c.Interrupt() }()
		close(start)
		wg.Wait()
		_ = c.Close()
		switch {
		case werr == nil:
			_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
			got, err := io.ReadAll(far)
			if !kernelQueue && errors.Is(err, syscall.ECONNRESET) {
				err = nil // nothing stayed queued, so the Interrupt after the nil reset: the data was already there to read
			}
			if len(got) != written || err != nil {
				t.Fatalf("run %d: CloseWrite returned nil, and the far side read %d of %d bytes, %v", i, len(got), written, err)
			}
		case !errors.Is(werr, ErrInterrupted):
			t.Fatalf("run %d: CloseWrite = %v", i, werr)
		}
		_ = far.(*net.TCPConn).SetLinger(0)
		far.Close()
	}
}

// noFIN is a connection whose half close is a layer's own (a TLS close_notify)
// and sends no FIN.
type noFIN struct{ *net.TCPConn }

func (noFIN) CloseWrite() error { return nil }

// A half close that sent no FIN leaves the socket ESTABLISHED, and an Interrupt
// after it must still reset once everything written was acknowledged (macOS
// used to wait for a FIN_WAIT_2 that such a socket never reaches).
func TestInterruptAfterAHalfCloseThatSentNoFINResetsOnAnEmptyQueue(t *testing.T) {
	a, far := tcpPair(t)
	t.Cleanup(func() { far.Close() })
	c := Wrap(noFIN{a.(*net.TCPConn)})
	defer c.Close()
	if _, err := c.Write(make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the data to be acknowledged", func() bool { return acked(c) })
	c.Interrupt()
	if !lingerOn(t, c) {
		t.Fatal("the socket was not reset")
	}
}
