//go:build linux || darwin

package own

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A real TLS layer over a TCP socket: crypto/tls takes the write deadline over
// in CloseWrite (a 5 s one for close_notify, then one in the past) and waits for
// a writer that holds the layer, so a CloseWrite that an Interrupt meets inside
// the layer, with a writer blocked on a peer that does not read, must still end
// at once: the Interrupt resets the socket and does not lean on the deadline.
// The three cases are ordered by construction, not by timing: the gate tells the
// test that CloseWrite is inside the layer, and the writer is known to hold the
// layer once its first write reached the socket, and to be blocked when the
// bytes it got through then stop growing.

// gate is the view above the TLS layer: it says when CloseWrite got to the layer.
type gate struct {
	net.Conn
	entered chan struct{}
}

func (g *gate) CloseWrite() error {
	close(g.entered)
	return g.Conn.(interface{ CloseWrite() error }).CloseWrite()
}

// counted counts what the layer wrote to the socket under it.
type counted struct {
	net.Conn
	n     atomic.Int64
	first atomic.Pointer[chan struct{}] // closed by the first Write after armed
}

// armed returns a channel that is closed when the next Write starts: the
// writer is then in the layer, holding its lock.
func (c *counted) armed() <-chan struct{} {
	ch := make(chan struct{})
	c.first.Store(&ch)
	return ch
}

func (c *counted) Write(p []byte) (int, error) {
	if ch := c.first.Swap(nil); ch != nil {
		close(*ch)
	}
	n, err := c.Conn.Write(p)
	c.n.Add(int64(n))
	return n, err
}

func tlsPair(t *testing.T) (c *Conn, far *tls.Conn, raw net.Conn, g *gate, under *counted) {
	serverCfg, clientCfg := tlsConfigs(t)
	a, b := tcpPair(t)
	t.Cleanup(func() { _ = b.(*net.TCPConn).SetLinger(0); b.Close() })
	if kernelQueue {
		_ = a.(*net.TCPConn).SetWriteBuffer(32 << 10)
		_ = b.(*net.TCPConn).SetReadBuffer(32 << 10)
	}
	far = tls.Server(b, serverCfg)
	served := make(chan error, 1)
	go func() { served <- far.Handshake() }()
	c = Wrap(a)
	var tc *tls.Conn
	if err := c.Layer(func(u net.Conn) net.Conn {
		under = &counted{Conn: u}
		tc = tls.Client(under, clientCfg)
		g = &gate{Conn: tc, entered: make(chan struct{})}
		return g
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Step(t.Context(), testwait.Timeout(), tc.Handshake); err != nil {
		t.Fatal(err)
	}
	if err, _ := testwait.Recv(t, served, "the server's handshake"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, far, b, g, under
}

func TestInterruptBeforeATLSCloseWriteRefusesIt(t *testing.T) {
	c, _, _, g, _ := tlsPair(t)
	c.Interrupt()
	if err := c.CloseWrite(); !errors.Is(err, ErrInterrupted) {
		t.Fatalf("CloseWrite = %v, want ErrInterrupted", err)
	}
	select {
	case <-g.entered:
		t.Fatal("the TLS layer's CloseWrite was called after an Interrupt")
	default:
	}
}

func TestInterruptInsideATLSCloseWriteEndsItAtOnce(t *testing.T) {
	interruptInsideATLSCloseWrite(t, 0, 0)
}

// The writer goroutine starts late, as on a loaded one-CPU host where the
// scheduler runs the test body first. The handshake's bytes are already on the
// socket and no longer grow, which once passed for a blocked writer; the test
// must still wait for the writer itself to get to the layer.
func TestInterruptInsideATLSCloseWriteEndsItAtOnceWhenTheWriterStartsLate(t *testing.T) {
	interruptInsideATLSCloseWrite(t, 200*time.Millisecond, 200*time.Millisecond)
}

// interruptInsideATLSCloseWrite runs the scenario. startLate and interruptLate
// are stall hooks that widen two windows to the same size on every run: the
// writer goroutine waits startLate before its first write (the test body runs
// ahead of it), and the Interrupt waits interruptLate after CloseWrite got to
// the layer (CloseWrite would run to its end first if nothing held it there).
func interruptInsideATLSCloseWrite(t *testing.T, startLate, interruptLate time.Duration) {
	c, _, raw, g, under := tlsPair(t)
	type wres struct {
		n   int
		err error
	}
	writer := make(chan wres, 1)
	// The layer's lock is the writer's from its first write to the socket until
	// the whole write ends, so a CloseWrite started after that point waits
	// inside the layer until the Interrupt. Before it, nothing orders the two:
	// the handshake's own bytes are on the socket already, so a count that stops
	// growing says nothing about a writer that has not begun.
	writing := under.armed()
	go func() {
		time.Sleep(startLate) // testwait:ok the stall hook that starts the writer late
		n, err := c.Write(make([]byte, 8<<20))
		writer <- wres{n, err}
	}()
	testwait.Closed(t, writing, "the writer to get to the socket")
	// With the layer's lock held, it is blocked when what it got through stops growing.
	last := int64(-1)
	testwait.For(t, "the writer to block on the peer that does not read", func() bool {
		n := under.n.Load()
		stuck := n == last
		last = n
		return stuck
	})
	cw := make(chan error, 1)
	go func() { cw <- c.CloseWrite() }()
	testwait.Closed(t, g.entered, "CloseWrite to get to the TLS layer")
	time.Sleep(interruptLate) // testwait:ok the stall hook that delays the Interrupt
	// Neither CloseWrite nor the writer may have ended: the writer holds the
	// layer, so CloseWrite waits in it. If one has, the premise is gone (the
	// writer was not blocked, say because the socket took all 8 MiB) and a nil
	// from CloseWrite would be right, so say that instead of a wrong verdict.
	select {
	case err := <-cw:
		t.Fatalf("CloseWrite returned %v before the Interrupt: the writer did not hold the layer", err)
	case w := <-writer:
		t.Fatalf("the writer ended (n=%d, err=%v) before the Interrupt: the peer's socket took all of the write", w.n, w.err)
	default:
	}
	start := time.Now()
	c.Interrupt()
	err, _ := testwait.Recv(t, cw, "CloseWrite to end")
	// The stall that this guards against was 5 s: the bound is the point.
	if d := time.Since(start); d > testwait.Scale(2*time.Second) {
		t.Fatalf("CloseWrite ended %v after the Interrupt", d)
	}
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("CloseWrite = %v, want ErrInterrupted", err)
	}
	if w, _ := testwait.Recv(t, writer, "the writer to end"); w.err == nil {
		t.Fatal("the writer was not interrupted")
	}
	_ = c.Close()
	if resetsAfterFIN {
		testwait.For(t, "the far side to see the reset", func() bool { return tcpState(t, raw) == tcpClose })
	}
}

func TestATLSCloseWriteThatReturnedNilDeliversEverythingBeforeAnInterrupt(t *testing.T) {
	c, far, _, _, _ := tlsPair(t)
	want := make([]byte, 1000)
	if _, err := c.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// Read to the close_notify before the Interrupt, so this checks what
	// CloseWrite promised on its own.
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
	got, err := io.ReadAll(far)
	if err != nil || len(got) != len(want) {
		t.Fatalf("the far side read %d of %d bytes, %v", len(got), len(want), err)
	}
	c.Interrupt()
	if err := c.CloseWrite(); !errors.Is(err, ErrInterrupted) {
		t.Fatalf("CloseWrite after the Interrupt = %v, want ErrInterrupted", err)
	}
}

// The real stack: a nil TLS CloseWrite, everything acknowledged, then an
// immediate Interrupt. The send queue is empty, so the Interrupt resets, and
// what was acknowledged survives it: the far side reads all that was written and
// the close_notify, which ends its stream cleanly before the reset can matter.
func TestInterruptRightAfterANilTLSCloseWriteStillDeliversEverything(t *testing.T) {
	c, far, _, _, _ := tlsPair(t)
	want := make([]byte, 1000)
	if _, err := c.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "everything to be acknowledged", func() bool { return acked(c) })
	c.Interrupt()
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
	got, err := io.ReadAll(far)
	if err != nil || len(got) != len(want) {
		t.Fatalf("the far side read %d of %d bytes, %v", len(got), len(want), err)
	}
}
