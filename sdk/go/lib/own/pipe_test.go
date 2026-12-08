package own

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

type piped struct {
	a, b       *Conn    // what Pipe owns
	farA, farB net.Conn // the two peers
	done       <-chan [2]int64
}

// startPipe pipes two owned socket connections and returns their peers. The
// Pipe's result arrives on done.
func startPipe(t *testing.T) piped {
	t.Helper()
	a, farA := conntest.SocketPair(t)
	b, farB := conntest.SocketPair(t)
	p := piped{a: Wrap(a), b: Wrap(b), farA: farA, farB: farB}
	done := make(chan [2]int64, 1)
	go func() { ab, ba := Pipe(context.Background(), p.a, p.b); done <- [2]int64{ab, ba} }()
	p.done = done
	return p
}

func readAllWithin(t *testing.T, c net.Conn) string {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends when the pipe does
	b, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(b)
}

func TestPipePassesAHalfCloseBothWays(t *testing.T) {
	p := startPipe(t)
	if _, err := p.farA.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if err := p.farA.(*net.UnixConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got := readAllWithin(t, p.farB); got != "ping" {
		t.Fatalf("far B read %q, want ping then the half close", got)
	}
	// A is still open for the answer.
	if _, err := p.farB.Write([]byte("pong!")); err != nil {
		t.Fatal(err)
	}
	if err := p.farB.(*net.UnixConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got := readAllWithin(t, p.farA); got != "pong!" {
		t.Fatalf("far A read %q", got)
	}
	counts, _ := testwait.Recv(t, p.done, "Pipe to return")
	if counts != [2]int64{4, 5} {
		t.Fatalf("Pipe counted %v, want [4 5]", counts)
	}
	// Both ends are closed when it returns.
	for _, c := range []*Conn{p.a, p.b} {
		select {
		case <-c.Done():
		default:
			t.Fatal("an end was left open")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// The case an interrupted socket makes dangerous: shutdown makes its reads
// say io.EOF, which looks like a clean half close, and the service on the
// other side never writes or closes. The pipe has to see the interrupt for
// what it is and take the other side down, or it hangs there forever.
func TestPipeEndsWhenAnEndIsInterruptedAndTheOtherNeverWrites(t *testing.T) {
	p := startPipe(t)
	conntest.Behave(t, p.farB, conntest.Silent)
	if _, err := p.farA.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	p.a.Interrupt() // a guard revokes the stream
	counts, _ := testwait.Recv(t, p.done, "Pipe to return after an interrupt of one end")
	if counts[1] != 0 {
		t.Fatalf("bytes came back from a service that never wrote: %v", counts)
	}
	testwait.Closed(t, p.b.Done(), "the other end to be taken down")
	if got := readAllWithin(t, p.farA); got != "" {
		t.Fatalf("far A read %q after the interrupt", got)
	}
}

// The member half closes its stream and is then revoked while the service is
// silent. Its direction has ended cleanly; the other copy is blocked reading
// the service, which a's interrupt does not wake. The pipe has to take both
// ends down when one is interrupted, not wait for a copy to return.
func TestPipeEndsWhenAnEndIsInterruptedAfterItsHalfCloseWhileTheServiceIsSilent(t *testing.T) {
	p := startPipe(t)
	if _, err := p.farA.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := p.farA.(*net.UnixConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// The service reads the request and the half close, and never answers.
	if got := readAllWithin(t, p.farB); got != "request" {
		t.Fatalf("far B read %q", got)
	}
	p.a.Interrupt() // a guard revokes the stream
	testwait.Recv(t, p.done, "Pipe to return with the service silent")
	testwait.Closed(t, p.b.Done(), "the service end to be taken down")
}

func TestPipeEndsWhenTheOtherEndIsInterrupted(t *testing.T) {
	p := startPipe(t)
	conntest.Behave(t, p.farA, conntest.Silent)
	p.b.Interrupt()
	testwait.Recv(t, p.done, "Pipe to return")
}

func TestPipeAbortsBothOnAnErrorOrAHalfCloseItCannotPass(t *testing.T) {
	t.Run("a half close the other side cannot take", func(t *testing.T) {
		// a is a net.Pipe, which has no half close. b's peer says goodbye:
		// the goodbye cannot be passed on, so the whole pipe ends.
		x, farA := net.Pipe()
		b, farB := conntest.SocketPair(t)
		t.Cleanup(func() { _ = farA.Close() })
		done := make(chan struct{})
		go func() { Pipe(context.Background(), Wrap(x), Wrap(b)); close(done) }()
		if err := farB.(*net.UnixConn).CloseWrite(); err != nil {
			t.Fatal(err)
		}
		testwait.Closed(t, done, "Pipe to return, with the far end of the net.Pipe still open")
		_ = farA.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends when the pipe closes
		if _, err := farA.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("the net.Pipe end was left open: %v", err)
		}
	})
	t.Run("a reset", func(t *testing.T) {
		a, farA := tcpPair(t)
		b, farB := tcpPair(t)
		t.Cleanup(func() { _ = farB.Close() })
		done := make(chan struct{})
		go func() { Pipe(context.Background(), Wrap(a), Wrap(b)); close(done) }()
		conntest.Behave(t, farA, conntest.ResetAfterHead)
		testwait.Closed(t, done, "Pipe to return after a reset on one side")
	})
}

func TestPipeClosesBothAndRunsTheirHooks(t *testing.T) {
	p := startPipe(t)
	var ran [2]bool
	p.a.OnClose(func() { ran[0] = true })
	p.b.OnClose(func() { ran[1] = true })
	_ = p.farA.Close()
	_ = p.farB.Close()
	testwait.Recv(t, p.done, "Pipe to return")
	if !ran[0] || !ran[1] {
		t.Fatalf("hooks ran %v", ran)
	}
}

func TestPipePutsBackBytesFirst(t *testing.T) {
	a, farA := conntest.SocketPair(t)
	b, farB := conntest.SocketPair(t)
	ca := Wrap(a)
	if _, err := farA.Write([]byte("head|")); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(ca)
	if _, err := br.Peek(5); err != nil {
		t.Fatal(err)
	}
	ca.Unread(br)
	done := make(chan struct{})
	go func() { Pipe(context.Background(), ca, Wrap(b)); close(done) }()
	if _, err := farA.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	_ = farA.(*net.UnixConn).CloseWrite()
	if got := readAllWithin(t, farB); got != "head|tail" {
		t.Fatalf("far B read %q, want the put back bytes first", got)
	}
	_ = farB.Close()
	testwait.Closed(t, done, "Pipe to return")
}

// Splicing needs the views to be the sockets themselves; a lot of data is the
// way to find that a copy lost or reordered something.
func TestPipeCopiesALotOfData(t *testing.T) {
	a, farA := tcpPair(t)
	b, farB := tcpPair(t)
	ca, cb := Wrap(a), Wrap(b)
	// io.Copy splices only between the sockets themselves; a wrapper in
	// either view would leave it a read and write loop.
	for _, c := range []*Conn{ca, cb} {
		if _, ok := c.s.view.(*net.TCPConn); !ok {
			t.Fatalf("view is %T, not *net.TCPConn: Pipe cannot splice", c.s.view)
		}
	}
	done := make(chan [2]int64, 1)
	go func() { ab, ba := Pipe(context.Background(), ca, cb); done <- [2]int64{ab, ba} }()
	want := make([]byte, 8<<20)
	_, _ = rand.Read(want)
	go func() {
		_, _ = farA.Write(want)
		_ = farA.(*net.TCPConn).CloseWrite()
	}()
	_ = farB.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a transfer
	got, err := io.ReadAll(farB)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read %d bytes, %v; want the %d written", len(got), err, len(want))
	}
	_ = farB.Close()
	counts, _ := testwait.Recv(t, done, "Pipe to return")
	if counts[0] != int64(len(want)) {
		t.Fatalf("counted %d bytes, want %d", counts[0], len(want))
	}
}

// Linux resets a connection on close whenever unread input remains, so this
// holds only because the client stops writing after its one byte; a client that
// kept writing would have its unread input reset the stream under the
// service's data. (Unrelated to the abort: that is skipped for a half closed
// socket with data left in its send queue.)
// A direction that finished cleanly keeps what it delivered when the pipe
// aborts afterwards: the service writes and closes, Pipe forwards it and half
// closes the client's TCP end, then the client writes, the write to the closed
// service fails and the pipe aborts. A reset would drop what the client has
// not read yet.
func TestPipeAbortAfterAFinishedDirectionStillDeliversIt(t *testing.T) {
	svc, farSvc := conntest.SocketPair(t)
	cli, farCli := tcpPair(t)
	a, b := Wrap(svc), Wrap(cli)
	done := make(chan struct{})
	go func() { Pipe(context.Background(), a, b); close(done) }()
	// What a loopback pair holds unread differs: Linux takes a megabyte before
	// the pipe has to wait for the client, macOS far less, and the write below
	// would wait for the pipe. The size is what the pair takes.
	size := 1 << 20
	if runtime.GOOS == "darwin" {
		size = 96 << 10
	}
	want := make([]byte, size)
	_, _ = rand.Read(want)
	if _, err := farSvc.Write(want); err != nil {
		t.Fatal(err)
	}
	_ = farSvc.Close()
	testwait.For(t, "the pipe to half close the client's end", func() bool {
		b.s.mu.Lock()
		defer b.s.mu.Unlock()
		wclosed := false
		b.s.withHC(func(h *halfClose) { wclosed = h.wclosed })
		return wclosed
	})
	// The client has read nothing yet; its write now fails at the service.
	if _, err := farCli.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, done, "the pipe to abort")
	_ = farCli.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
	got, err := io.ReadAll(farCli)
	// On macOS the data has reached the client's receive buffer by now, so
	// nothing is queued and the abort resets: the data is still there to read,
	// and the reset comes after it. (That nothing is reset while data is
	// queued is what the order suite checks there.)
	if runtime.GOOS == "darwin" && errors.Is(err, syscall.ECONNRESET) {
		err = nil
	}
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("the client read %d of %d bytes, %v", len(got), len(want), err)
	}
}

// A ctx that has ended at entry interrupts both ends before any byte is
// copied, whatever was waiting to be read: nothing is delivered, and the far
// sides see the connections end.
func TestPipeWithAnEndedContextMovesNothing(t *testing.T) {
	a, farA := conntest.SocketPair(t)
	b, farB := conntest.SocketPair(t)
	if _, err := farA.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if _, err := farB.Write([]byte("pong")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ca, cb := Wrap(a), Wrap(b)
	closed := hooksRan(ca, cb)
	ab, ba := Pipe(ctx, ca, cb)
	if n := closed(); n != [2]int32{1, 1} {
		t.Fatalf("close hooks ran %v times, want once each: Pipe must close both ends, not only interrupt them", n)
	}
	if ab != 0 || ba != 0 {
		t.Fatalf("Pipe copied %d and %d bytes with an ended context", ab, ba)
	}
	for _, far := range []net.Conn{farA, farB} {
		got, _ := conntest.DrainNow(far)
		if len(got) != 0 {
			t.Fatalf("a far side was sent %q", got)
		}
	}
}

// hooksRan counts how often each end's close hooks have run; they run on
// Close only, where Done is closed by an Interrupt as well.
func hooksRan(a, b *Conn) func() [2]int32 {
	var n [2]atomic.Int32
	a.OnClose(func() { n[0].Add(1) })
	b.OnClose(func() { n[1].Add(1) })
	return func() [2]int32 { return [2]int32{n[0].Load(), n[1].Load()} }
}

// noDeadlines is a connection that is not a socket and takes no deadline, as
// a user-space channel (a forwarded ssh channel) is: an Interrupt cannot wake
// it, and only a Close frees it.
type noDeadlines struct{ net.Conn }

func (noDeadlines) SetDeadline(time.Time) error      { return errors.ErrUnsupported }
func (noDeadlines) SetReadDeadline(time.Time) error  { return errors.ErrUnsupported }
func (noDeadlines) SetWriteDeadline(time.Time) error { return errors.ErrUnsupported }

// With a ctx that ended before Pipe was called, an end that an interrupt
// cannot wake forwards nothing either, and Pipe returns at once: it closes
// both ends instead of copying. Read ahead bytes of the socket end (put back
// with Unread) and bytes the opaque end's peer is trying to send are both
// held back.
func TestPipeWithAnEndedContextAndAnEndThatCannotBeInterrupted(t *testing.T) {
	a, farA := conntest.SocketPair(t)
	br := bufio.NewReader(a)
	if _, err := farA.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if _, err := br.Peek(4); err != nil {
		t.Fatal(err)
	}
	ca := Wrap(a)
	ca.Unread(br)
	opaque, farB := net.Pipe()
	t.Cleanup(func() { farB.Close() })
	cb := Wrap(noDeadlines{opaque})
	closed := hooksRan(ca, cb)

	farBGot := make(chan []byte, 1)
	go func() { b, _ := io.ReadAll(farB); farBGot <- b }()
	farBSent := make(chan error, 1)
	go func() { _, err := farB.Write([]byte("pong")); farBSent <- err }()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan [2]int64, 1)
	go func() { ab, ba := Pipe(ctx, ca, cb); done <- [2]int64{ab, ba} }()
	n, ok := testwait.Recv(t, done, "Pipe to return with an ended context")
	if !ok || n != [2]int64{} {
		t.Fatalf("Pipe copied %v with an ended context", n)
	}
	// Checked before waiting on the peer, which sees the end only after a close.
	// Done also closes on an interrupt, which cannot free the opaque end:
	// only the close hooks show that Pipe closed both ends.
	if n := closed(); n != [2]int32{1, 1} {
		t.Fatalf("close hooks ran %v times, want once each: Pipe left an end open", n)
	}
	if got, _ := testwait.Recv(t, farBGot, "the opaque end's peer to see the end"); len(got) != 0 {
		t.Fatalf("the opaque end's peer was sent %q", got)
	}
	if err, _ := testwait.Recv(t, farBSent, "the opaque end's peer to be refused"); err == nil {
		t.Fatal("the opaque end's peer wrote into a connection that Pipe had closed")
	}
	if got, _ := conntest.DrainNow(farA); len(got) != 0 {
		t.Fatalf("the socket end's peer was sent %q", got)
	}
}

// halfClosingNoDeadlines is noDeadlines with a half close that works and a
// Write that fails once failWrite is set: the shape of an ssh channel conn
// whose far side was reset.
type halfClosingNoDeadlines struct {
	noDeadlines
	failWrite chan struct{}
}

func (h halfClosingNoDeadlines) CloseWrite() error { return nil }
func (h halfClosingNoDeadlines) Write(p []byte) (int, error) {
	select {
	case <-h.failWrite:
		return 0, errors.New("write refused")
	default:
		return h.noDeadlines.Write(p)
	}
}

// Whatever aborts a Pipe, an end that an interrupt cannot wake (it is neither
// a socket nor takes deadlines) is closed by Pipe at once: nothing waits for
// that end's own peer to act. This is what v0.1.1 and earlier did, which closed both ends
// when a copy ended. Each end is closed exactly once, and the other end's
// peer sees the abort.
func TestPipeFreesAnEndItCannotWake(t *testing.T) {
	// start pipes a socket end against an opaque one and returns what the
	// triggers need. The opaque end's peer is farB, the socket end's farA.
	type rig struct {
		ctx              context.Context
		cancel           context.CancelFunc
		ca, cb           *Conn
		farA, farB       net.Conn
		failWrite        chan struct{}
		closedA, closedB *atomic.Int32
		done             chan [2]int64
	}
	start := func(t *testing.T) *rig {
		t.Helper()
		a, farA := conntest.SocketPair(t)
		opaque, farB := net.Pipe()
		t.Cleanup(func() { farB.Close() })
		r := &rig{farA: farA, farB: farB, failWrite: make(chan struct{}),
			closedA: new(atomic.Int32), closedB: new(atomic.Int32), done: make(chan [2]int64, 1)}
		r.ctx, r.cancel = context.WithCancel(context.Background())
		t.Cleanup(r.cancel)
		r.ca = Wrap(a)
		r.cb = Wrap(halfClosingNoDeadlines{noDeadlines{opaque}, r.failWrite})
		r.ca.OnClose(func() { r.closedA.Add(1) })
		r.cb.OnClose(func() { r.closedB.Add(1) })
		go func() { ab, ba := Pipe(r.ctx, r.ca, r.cb); r.done <- [2]int64{ab, ba} }()
		return r
	}
	// finish asserts the opaque end was freed without its peer doing
	// anything, that Pipe returned, and that each end was closed once.
	finish := func(t *testing.T, r *rig) {
		t.Helper()
		// The 3 s bound is a fail-fast, not an assertion on speed: the real
		// work takes microseconds, so it only ever expires when the end was
		// not freed, and a mutant that skips the close then dies in 3 s
		// rather than at the 60 s default. A slow machine cannot fail it
		// falsely by a factor of a million.
		testwait.ForUpTo(t, 3*time.Second, "Pipe to close the end it could not wake", func() bool { return r.closedB.Load() > 0 }) // testwait:ok fail-fast bound, see above
		if _, ok := testwait.Recv(t, r.done, "Pipe to return"); !ok {
			t.Fatal("no result")
		}
		if a, b := r.closedA.Load(), r.closedB.Load(); a != 1 || b != 1 {
			t.Fatalf("close hooks ran %d and %d times, want 1 and 1", a, b)
		}
		_ = r.farB.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
		if _, err := r.farB.Read(make([]byte, 1)); err == nil {
			t.Fatal("the opaque end's peer read data after the abort")
		}
	}
	// synced moves one byte through, so both copies are running.
	synced := func(t *testing.T, r *rig) {
		t.Helper()
		if _, err := r.farA.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 1)
		_ = r.farB.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the data
		if _, err := io.ReadFull(r.farB, buf); err != nil {
			t.Fatal(err)
		}
		_ = r.farB.SetReadDeadline(time.Time{})
	}

	t.Run("a clean end where the other end has no half close", func(t *testing.T) {
		a, farA := conntest.SocketPair(t)
		opaque, farB := net.Pipe()
		t.Cleanup(func() { farB.Close() })
		var closedB atomic.Int32
		cb := Wrap(noDeadlines{opaque}) // no CloseWrite at all
		cb.OnClose(func() { closedB.Add(1) })
		done := make(chan [2]int64, 1)
		go func() { ab, ba := Pipe(context.Background(), Wrap(a), cb); done <- [2]int64{ab, ba} }()
		farA.Close()
		// Same fail-fast 3 s bound as in finish.
		testwait.ForUpTo(t, 3*time.Second, "Pipe to close the end it could not wake", func() bool { return closedB.Load() > 0 })
		testwait.Recv(t, done, "Pipe to return")
		if n := closedB.Load(); n != 1 {
			t.Fatalf("the opaque end's close hook ran %d times", n)
		}
		_ = farB.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
		if _, err := farB.Read(make([]byte, 1)); err == nil {
			t.Fatal("the opaque end's peer was not told")
		}
	})
	t.Run("a copy error", func(t *testing.T) {
		r := start(t)
		close(r.failWrite)
		if _, err := r.farA.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		finish(t, r)
	})
	t.Run("a cancel mid-copy", func(t *testing.T) {
		r := start(t)
		synced(t, r)
		r.cancel()
		finish(t, r)
	})
	t.Run("two ends that cannot be woken, one interrupted from outside", func(t *testing.T) {
		p1, far1 := net.Pipe()
		p2, far2 := net.Pipe()
		t.Cleanup(func() { far1.Close(); far2.Close() })
		ca, cb := Wrap(noDeadlines{p1}), Wrap(noDeadlines{p2})
		var closedA, closedB atomic.Int32
		ca.OnClose(func() { closedA.Add(1) })
		cb.OnClose(func() { closedB.Add(1) })
		done := make(chan [2]int64, 1)
		go func() { ab, ba := Pipe(context.Background(), ca, cb); done <- [2]int64{ab, ba} }()
		cb.Interrupt()
		// Neither copy can be woken and there is no ctx, so only the
		// watcher's close frees them. Fail-fast 3 s bound as in finish.
		testwait.ForUpTo(t, 3*time.Second, "Pipe to close both ends it could not wake", func() bool { return closedA.Load() > 0 && closedB.Load() > 0 }) // testwait:ok fail-fast bound
		testwait.Recv(t, done, "Pipe to return")
		if a, b := closedA.Load(), closedB.Load(); a != 1 || b != 1 {
			t.Fatalf("close hooks ran %d and %d times, want 1 and 1", a, b)
		}
	})
}

// A cancel must not leave an end's close hooks running after Pipe returned:
// the hooks of an end that cannot be woken run on a goroutine Pipe waits for.
func TestPipeWaitsForTheHooksOfAnEndItCannotWake(t *testing.T) {
	b, farB := conntest.SocketPair(t)
	opaque, farA := net.Pipe()
	t.Cleanup(func() { farA.Close() })
	ca, cb := Wrap(noDeadlines{opaque}), Wrap(b)
	entered, release := make(chan struct{}), make(chan struct{})
	var ran atomic.Bool
	ca.OnClose(func() { close(entered); <-release; ran.Store(true) })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan [2]int64, 1)
	go func() { ab, ba := Pipe(ctx, ca, cb); done <- [2]int64{ab, ba} }()
	if _, err := farB.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	_ = farA.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the data
	if _, err := io.ReadFull(farA, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	cancel()
	testwait.Recv(t, entered, "the opaque end's close hook to start")
	// While the hook is blocked Pipe must not return. A buggy Pipe returns
	// at once, so this wait can only pass falsely on a very slow machine,
	// never fail falsely.
	select {
	case <-done:
		t.Fatal("Pipe returned while the opaque end's close hook had not finished")
	case <-time.After(200 * time.Millisecond): // testwait:ok negative wait: a correct Pipe stays blocked here
	}
	close(release)
	testwait.Recv(t, done, "Pipe to return")
	if !ran.Load() {
		t.Fatal("the hook had not finished when Pipe returned")
	}
}
