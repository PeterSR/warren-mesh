// Package conntest checks connections against what io.Reader and net.Conn
// promise, plays misbehaving far ends, and finds leaked descriptors and
// goroutines. It is for tests only: nothing but _test.go files import it.
//
// Conformance is the contract of a connection kind, run on any kind that
// claims to be a net.Conn: Read never reports more bytes than it was given
// room for, the end of the stream is io.EOF itself, a half close reaches the
// far end while the other direction still flows, a past deadline and Close
// both wake a blocked Read, and the lot holds under the race detector.
// Behave plays a far end that does something a well behaved one does not.
// Leaks and Check fail a run that ends with a descriptor open or a
// goroutine running that it did not start with.
//
// Like sdk/go/testkit/testwait it imports only the standard library and other
// test helpers, so any test in the module may use it. Its helpers never use
// the testing.TB they were given from a goroutine of their own: results come
// back on a channel and the test goroutine reports them.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package conntest

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Pair describes a connection kind for Conformance.
type Pair struct {
	Name string
	// New makes a connected pair. mine is the connection under test; far is
	// a plain peer of it. Conformance closes both.
	New func(t testing.TB) (mine, far net.Conn)
	// HalfClose: mine has a CloseWrite that reaches far as io.EOF while far
	// can still write to mine.
	HalfClose bool
	// Prefix is what mine already holds when New returns (bytes put back
	// after a protocol message). It must hand them out before anything far
	// sends, and Conformance reads them first.
	Prefix string
	// WakesBlocking: mine is a socket whose Close wakes a blocked Read even
	// when a process that shares its description made the description
	// blocking, which a plain net.Conn does not promise.
	WakesBlocking bool
	// Interrupt, if set, is how mine is made to stop for good without being
	// closed. Afterwards Read and Write must fail at once, with no data
	// and with no io.EOF: an interrupted connection is not a peer's goodbye.
	// A Read blocked when it comes must end too, on a plain description and
	// on one made blocking behind Go's back (WakesBlocking).
	Interrupt func(mine net.Conn)
}

// check is one clause of the contract.
type check struct {
	name string
	// applies reports whether the pair claims the clause.
	applies func(Pair) bool
	run     func(t testing.TB, p Pair)
}

var checks = []check{
	{"ReadStaysInBounds", always, readStaysInBounds},
	{"EndOfStreamIsEOF", always, endOfStreamIsEOF},
	{"HalfClose", func(p Pair) bool { return p.HalfClose }, halfClose},
	{"PastDeadlineWakesRead", always, pastDeadlineWakesRead},
	{"CloseWakesRead", always, closeWakesRead},
	{"CloseWakesReadOfBlockingDescription", func(p Pair) bool { return p.WakesBlocking }, closeWakesBlockingRead},
	{"CloseWakesWrite", always, closeWakesWrite},
	{"PastDeadlineWakesWrite", always, pastDeadlineWakesWrite},
	{"FarSeesEOFAfterClose", always, farSeesEndAfterClose},
	{"InterruptWakesRead", func(p Pair) bool { return p.Interrupt != nil }, interruptWakesRead},
	{"InterruptWakesReadOfBlockingDescription", func(p Pair) bool { return p.Interrupt != nil && p.WakesBlocking }, interruptWakesBlockingRead},
	{"InterruptWakesWrite", func(p Pair) bool { return p.Interrupt != nil }, interruptWakesWrite},
	{"InterruptWakesWriteOfBlockingDescription", func(p Pair) bool { return p.Interrupt != nil && p.WakesBlocking }, interruptWakesBlockingWrite},
	{"InterruptIsNeitherDataNorEOF", func(p Pair) bool { return p.Interrupt != nil }, interruptIsNeitherDataNorEOF},
	{"CloseIsIdempotent", always, closeIsIdempotent},
	{"ReadWriteCloseRace", always, readWriteCloseRace},
}

func always(Pair) bool { return true }

// Conformance runs every clause of the connection contract on p, one
// subtest each.
func Conformance(t *testing.T, p Pair) {
	t.Helper()
	for _, c := range checks {
		if !c.applies(p) {
			continue
		}
		t.Run(p.Name+"/"+c.name, func(t *testing.T) { c.run(t, p) })
	}
}

// open makes a pair and arranges for both ends to be closed.
func open(t testing.TB, p Pair) (mine, far net.Conn) {
	t.Helper()
	mine, far = p.New(t)
	t.Cleanup(func() { _ = mine.Close(); _ = far.Close() })
	if p.Prefix != "" {
		got := make([]byte, len(p.Prefix))
		within(t, mine)
		if _, err := io.ReadFull(mine, got); err != nil || string(got) != p.Prefix {
			t.Fatalf("mine gave %q, %v first, want the %q it already held", got, err, p.Prefix)
		}
		_ = mine.SetReadDeadline(time.Time{})
	}
	return mine, far
}

// read is c.Read that fails the test if it reports a count outside
// 0 <= n <= len(b), the one promise a reader that wraps another one must
// not break.
func read(t testing.TB, c net.Conn, b []byte) (int, error) {
	t.Helper()
	n, err := c.Read(b)
	if n < 0 || n > len(b) {
		t.Errorf("Read of %d bytes returned n=%d (err %v)", len(b), n, err)
		n = max(0, min(n, len(b)))
	}
	return n, err
}

// readAll reads c until it errors, and returns what it got and why it stopped.
func readAll(t testing.TB, c net.Conn, bufSize int) ([]byte, error) {
	t.Helper()
	var got bytes.Buffer
	b := make([]byte, bufSize)
	for {
		n, err := read(t, c, b)
		got.Write(b[:n])
		if err != nil {
			return got.Bytes(), err
		}
	}
}

// within bounds the test's own reads, so a connection that never wakes
// fails the test instead of hanging it.
func within(t testing.TB, c net.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout()))
}

type result struct {
	n   int
	err error
}

// send writes b to c in a goroutine, because on a connection with no buffer
// (net.Pipe) a write waits for the reader. It closes c after the write if
// closeAfter is set. The write's error arrives on the channel.
func send(c net.Conn, b []byte, closeAfter bool) <-chan error {
	ch := make(chan error, 1)
	go func() {
		_, err := c.Write(b)
		if closeAfter {
			_ = c.Close()
		}
		ch <- err
	}()
	return ch
}

// sent fails the test if the write started by send failed.
func sent(t testing.TB, ch <-chan error) {
	t.Helper()
	if err, _ := testwait.Recv(t, ch, "a write to finish"); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// readAsync starts one Read of c and returns where its result arrives.
func readAsync(c net.Conn, size int) <-chan result {
	ch := make(chan result, 1)
	go func() {
		n, err := c.Read(make([]byte, size))
		ch <- result{n, err}
	}()
	return ch
}

func readStaysInBounds(t testing.TB, p Pair) {
	mine, far := open(t, p)
	wrote := send(far, []byte("hello, bounds"), false)
	for _, size := range []int{1, 3, 64} {
		b := make([]byte, size)
		n, err := read(t, mine, b)
		if err != nil || n == 0 {
			t.Fatalf("Read(%d) = %d, %v with data waiting", size, n, err)
		}
		if n > size {
			t.Fatalf("Read(%d) returned %d", size, n)
		}
	}
	sent(t, wrote)
	// On a deadline, and after Close, the count is still in bounds.
	_ = mine.SetReadDeadline(time.Now().Add(-time.Second))
	_, _ = read(t, mine, make([]byte, 8))
	_ = mine.SetReadDeadline(time.Time{})
	_ = mine.Close()
	_, _ = read(t, mine, make([]byte, 8))
	if n, _ := mine.Read(nil); n != 0 {
		t.Errorf("Read(nil) returned %d", n)
	}
}

func endOfStreamIsEOF(t testing.TB, p Pair) {
	mine, far := open(t, p)
	wrote := send(far, []byte("last words"), true)
	within(t, mine)
	got, err := readAll(t, mine, 3)
	sent(t, wrote)
	if string(got) != "last words" {
		t.Errorf("read %q before the end, want what was written before Close", got)
	}
	if err != io.EOF {
		t.Errorf("the end of the stream is %v (%T), want io.EOF itself", err, err)
	}
}

func halfClose(t testing.TB, p Pair) {
	mine, far := open(t, p)
	cw, ok := mine.(interface{ CloseWrite() error })
	if !ok {
		t.Fatalf("%T has no CloseWrite", mine)
	}
	wrote := send(mine, []byte("request"), false)
	sent(t, wrote)
	if err := cw.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	within(t, far)
	got, err := readAll(t, far, 16)
	if string(got) != "request" || err != io.EOF {
		t.Fatalf("far end read %q, %v after CloseWrite, want the request then io.EOF", got, err)
	}
	// The other direction still flows.
	wrote = send(far, []byte("answer"), false)
	b := make([]byte, 6)
	within(t, mine)
	if _, err := io.ReadFull(mine, b); err != nil || string(b) != "answer" {
		t.Fatalf("mine read %q, %v after its own CloseWrite, want the answer", b, err)
	}
	sent(t, wrote)
}

func pastDeadlineWakesRead(t testing.TB, p Pair) {
	mine, far := open(t, p)
	// A read that is already waiting, or one that starts after: either way
	// a deadline in the past ends it.
	res := readAsync(mine, 8)
	if err := mine.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	r, ok := testwait.Recv(t, res, "a Read to end on a past read deadline")
	if !ok || !errors.Is(r.err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read on a past deadline = %d, %v, want os.ErrDeadlineExceeded", r.n, r.err)
	}
	// Clearing the deadline makes the connection usable again.
	if err := mine.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	wrote := send(far, []byte("x"), false)
	within(t, mine)
	if n, err := read(t, mine, make([]byte, 1)); n != 1 || err != nil {
		t.Fatalf("Read after the deadline was cleared = %d, %v", n, err)
	}
	sent(t, wrote)
}

func closeWakesRead(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	res := readAsync(mine, 8)
	_ = mine.Close()
	r, _ := testwait.Recv(t, res, "a Read to end on Close")
	if r.err == nil {
		t.Fatalf("Read on a closed connection returned %d bytes and no error", r.n)
	}
}

// socketOf is the socket that c is or wraps. A connection that wraps a
// socket says so with NetConn, as tls.Conn does.
func socketOf(t testing.TB, c net.Conn) syscall.Conn {
	t.Helper()
	for orig := c; ; {
		if s, ok := c.(syscall.Conn); ok {
			return s
		} else if u, ok := c.(interface{ NetConn() net.Conn }); ok {
			c = u.NetConn()
		} else {
			t.Fatalf("%T is not a socket (no SyscallConn, no NetConn)", orig)
		}
	}
}

// Parked reports whether a goroutine running a function with marker in its
// name is waiting for something: not running and not runnable. A Read that
// has been started but has not reached the system yet is one of those two.
// A test uses it to wait until the code under test is blocked at a known
// call (marker "handover.ReadAck(" for the one function), so that what it
// then asserts about the state it is blocked in is the state it will stay in.
//
// It matches any goroutine of the test binary, not only the test's own, so a
// goroutine that an earlier test left parked at the same call satisfies it at
// once. For a "does not happen" check that only makes the check vacuous; for a
// wait that gates the next step of the test (a cancel, a write) it can fail
// the test, by letting that step run before the code under test is ready for
// it. Use it with the closing event as the other way out, and gate a step that
// must wait for this test's own goroutine on something that is its alone. Keep
// it to packages whose tests wait for every goroutine they start.
func Parked(marker string) bool {
	for _, g := range goroutines() {
		head, _, _ := strings.Cut(g.text, "\n")
		if strings.Contains(g.text, marker) && !strings.Contains(head, "[running") && !strings.Contains(head, "[runnable") {
			return true
		}
	}
	return false
}

// readBlocked starts one Read of c and returns where its result arrives,
// once the Read is really blocked, in the system call or waiting for the
// poller: before that it would fail on its own, and a test of what wakes it
// would pass on anything.
func readBlocked(t testing.TB, c net.Conn, size int) <-chan result {
	t.Helper()
	ch := make(chan result, 1)
	go func() {
		n, err := c.Read(make([]byte, size))
		ch <- result{n, err}
	}()
	testwait.For(t, "the Read to block", func() bool { return Parked("conntest.readBlocked.func1") })
	return ch
}

// BlockedRead starts a Read of one byte on c and returns where its error
// arrives, once the Read is really blocked.
func BlockedRead(t testing.TB, c net.Conn) <-chan error {
	t.Helper()
	res := readBlocked(t, c, 1)
	out := make(chan error, 1)
	go func() { out <- (<-res).err }()
	return out
}

func closeWakesBlockingRead(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	MakeBlocking(t, socketOf(t, mine))
	res := readAsync(mine, 8)
	// Close must come after the Read is stuck in the system call: before
	// that the Read fails on its own, and the check would pass on any socket.
	testwait.For(t, "the Read to block in a system call", func() bool {
		for _, g := range goroutines() {
			head, _, _ := strings.Cut(g.text, "\n")
			if strings.Contains(head, "[syscall") && strings.Contains(g.text, "conntest.readAsync") {
				return true
			}
		}
		return false
	})
	// A Close that waits for the stuck Read is as wrong as one that leaves
	// it there, so Close runs on a goroutine of its own.
	closed := make(chan struct{})
	go func() { defer close(closed); _ = mine.Close() }()
	r, _ := testwait.Recv(t, res, "a Read on a socket made blocking to end on Close")
	testwait.Closed(t, closed, "Close to return")
	if r.err == nil {
		t.Fatalf("Read on a closed connection returned %d bytes and no error", r.n)
	}
}

// interruptEndsRead interrupts mine while a Read of it is blocked, and
// expects that Read to end at once with no data and no io.EOF.
func interruptEndsRead(t testing.TB, p Pair, mine net.Conn) {
	t.Helper()
	res := readBlocked(t, mine, 8)
	// An Interrupt that waits for the stuck Read is as wrong as one that
	// leaves it there, so it runs on a goroutine of its own.
	done := make(chan struct{})
	go func() { defer close(done); p.Interrupt(mine) }()
	r, _ := testwait.Recv(t, res, "a blocked Read to end on Interrupt")
	testwait.Closed(t, done, "Interrupt to return")
	if r.n != 0 || r.err == nil || r.err == io.EOF {
		t.Fatalf("blocked Read after Interrupt = %d, %v, want no data and an error that is not io.EOF", r.n, r.err)
	}
}

func interruptWakesRead(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	interruptEndsRead(t, p, mine)
}

func interruptWakesBlockingRead(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	MakeBlocking(t, socketOf(t, mine))
	interruptEndsRead(t, p, mine)
}

// bigWrite is the 256 MiB that writeAsync writes: one buffer for the whole
// run, made when first needed. A Write only reads it, so concurrent ones share
// it, and no test allocates its own, which would be gigabytes of garbage in a
// run that has the collector off (see Leaks).
var bigWrite = sync.OnceValue(func() []byte { return make([]byte, 256<<20) })

// writeAsync starts a Write of more than any socket buffers, to a far end
// that does not read, and returns where its result arrives once it is
// stuck. The caller is told when the Write is blocked, not merely started.
func writeAsync(t testing.TB, c net.Conn) <-chan result { return writeAsyncMayEnd(t, c, false) }

// writeAsyncMayEnd is writeAsync for a connection that may end the Write by
// itself (the wrapper of a handed over socket kills a Write on a description
// made blocking): then the test is skipped, because there is no blocked Write
// to wake.
func writeAsyncMayEnd(t testing.TB, c net.Conn, mayEnd bool) <-chan result {
	t.Helper()
	ch := make(chan result, 1)
	go func() {
		n, err := c.Write(bigWrite())
		ch <- result{n, err}
	}()
	testwait.For(t, "the Write to block", func() bool {
		if len(ch) > 0 {
			return true // it ended before it was seen blocked
		}
		for _, g := range goroutines() {
			head, _, _ := strings.Cut(g.text, "\n")
			if strings.Contains(g.text, "conntest.writeAsync") && !strings.Contains(head, "[running") && !strings.Contains(head, "[runnable") {
				return true
			}
		}
		return false
	})
	select {
	case r := <-ch:
		if mayEnd {
			t.Skipf("the Write ended by itself (%d bytes, %v), so there is no blocked Write to wake", r.n, r.err)
		}
		t.Fatalf("a Write of 256 MiB to a far end that does not read finished: %d, %v", r.n, r.err)
	default:
	}
	return ch
}

// interruptEndsWrite interrupts mine while a Write to a far end that does
// not read is blocked, and expects that Write to end at once with an error.
func interruptEndsWrite(t testing.TB, p Pair, mine net.Conn, mayEnd bool) {
	t.Helper()
	res := writeAsyncMayEnd(t, mine, mayEnd)
	done := make(chan struct{})
	go func() { defer close(done); p.Interrupt(mine) }()
	r, _ := testwait.Recv(t, res, "a blocked Write to end on Interrupt")
	testwait.Closed(t, done, "Interrupt to return")
	if r.err == nil {
		t.Fatalf("Write after Interrupt returned %d bytes and no error", r.n)
	}
}

func interruptWakesWrite(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	interruptEndsWrite(t, p, mine, false)
}

func interruptWakesBlockingWrite(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	MakeBlocking(t, socketOf(t, mine))
	interruptEndsWrite(t, p, mine, true)
}

func closeWakesWrite(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	res := writeAsync(t, mine)
	_ = mine.Close()
	r, _ := testwait.Recv(t, res, "a blocked Write to end on Close")
	if r.err == nil {
		t.Fatalf("Write on a closed connection returned %d bytes and no error", r.n)
	}
}

func pastDeadlineWakesWrite(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	res := writeAsync(t, mine)
	if err := mine.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	r, _ := testwait.Recv(t, res, "a blocked Write to end on a past write deadline")
	if !errors.Is(r.err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write on a past deadline = %d, %v, want os.ErrDeadlineExceeded", r.n, r.err)
	}
}

// farSeesEndAfterClose: Close is not only mine's own business. The far end
// is told, and as the end of the stream, not as a failure.
func farSeesEndAfterClose(t testing.TB, p Pair) {
	mine, far := open(t, p)
	_ = mine.Close()
	within(t, far)
	got, err := readAll(t, far, 8)
	if len(got) != 0 || err != io.EOF {
		t.Fatalf("far end read %q, %v after mine.Close, want nothing then io.EOF", got, err)
	}
}

func interruptIsNeitherDataNorEOF(t testing.TB, p Pair) {
	mine, far := open(t, p)
	_ = send(far, []byte("data waiting"), false) // may stay blocked on a connection with no buffer, until the cleanup
	p.Interrupt(mine)
	for range 2 {
		n, err := read(t, mine, make([]byte, 32))
		if n != 0 || err == nil || err == io.EOF {
			t.Fatalf("Read after Interrupt = %d, %v, want no data and an error that is not io.EOF", n, err)
		}
	}
	if n, err := mine.Write([]byte("x")); n != 0 || err == nil {
		t.Fatalf("Write after Interrupt = %d, %v, want an error", n, err)
	}
}

func closeIsIdempotent(t testing.TB, p Pair) {
	mine, _ := open(t, p)
	_ = mine.Close()
	done := make(chan struct{})
	go func() { defer close(done); _ = mine.Close(); _ = mine.Close() }()
	testwait.Closed(t, done, "a second Close to return")
}

func readWriteCloseRace(t testing.TB, p Pair) {
	mine, far := open(t, p)
	const workers = 4
	started := make(chan struct{}, 1)
	ends := make(chan struct{}, workers+1)
	go func() { // far drains, and ends when mine does
		_, _ = io.Copy(io.Discard, far)
		ends <- struct{}{}
	}()
	go func() { // writer
		b := make([]byte, 1024)
		for {
			if _, err := mine.Write(b); err != nil {
				break
			}
			select {
			case started <- struct{}{}:
			default:
			}
		}
		ends <- struct{}{}
	}()
	go func() { // reader
		b := make([]byte, 64)
		for {
			if _, err := mine.Read(b); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
				break
			}
		}
		ends <- struct{}{}
	}()
	testwait.Recv(t, started, "the writer to write")
	var wg sync.WaitGroup
	for range 2 { // deadline setters and closers
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = mine.SetDeadline(time.Time{})
			_ = mine.Close()
		}()
	}
	wg.Wait()
	_ = far.Close()
	for range 3 {
		testwait.Recv(t, ends, "a reader or writer to end after Close")
	}
}
