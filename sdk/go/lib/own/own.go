// Package own gives a network connection exactly one owner at a time.
//
// The owner closes the connection, once: with a deferred CloseUnlessKept in
// the function that holds it, in the Close method of the type that stores
// it, or through Pipe. Ownership moves explicitly, with Keep, at the one
// point where a callee or a stored field takes the connection over. Every
// other party that needs a connection to stop (a context, a membership or
// grant watch, a link going down) calls Interrupt, which wakes blocked I/O
// for good but frees nothing. Deadlines in business code are set only by
// Step.
//
// A Conn is a net.Conn, so it passes through net.Conn parameters and fields
// for I/O. A function that adopts a connection (it will close it, or store
// it) takes a *Conn, and its caller passes c.Keep(). Wrap panics on a *Conn,
// so a function with a net.Conn parameter cannot adopt the caller's
// connection behind its back.
//
// A descriptor handed to another process (handover.Send) is no longer this
// process's alone. The code that sends it keeps that socket as a plain
// net.Conn and never wraps it: Close and Interrupt shut the socket down,
// which kills it for every process that shares it, and the receiver's copy
// would die with the sender's.
//
// An interrupted or closed connection fails every Read and Write with
// ErrInterrupted. It never reads as a clean end of stream: the system
// reports a socket that was shut down as io.EOF, and a copy loop that took
// that for the peer's goodbye would pass a half close on and wait for an
// answer that no one will send.
//
// A Conn has no WriteTo or ReadFrom, so an io.Copy through one passes the
// bytes through a user-space buffer. That is deliberate: a kernel splice
// from the socket would not see an Interrupt (it ends as a clean EOF) or the
// bytes that Unread put back. Pipe copies between the underlying views
// after it has dealt with both, so on Linux a copy between two sockets, both
// TCP or unix stream and at least one of them TCP, is still spliced by the
// kernel (Go splices only there; through a TLS layer, a net.Pipe or a handed over
// socket the bytes pass through user space). Code that wants a splice from
// a single Conn has to go through Pipe.
//
// The package imports only the standard library.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package own

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var (
	// ErrMoved is Close's answer on a handle whose connection was moved with Keep.
	ErrMoved = errors.New("own: connection moved to another owner")

	// ErrInterrupted is what Read, Write and the rest answer once the
	// connection was interrupted or closed. It satisfies
	// errors.Is(err, net.ErrClosed): to a caller it is a closed connection.
	ErrInterrupted = interrupted{}

	// ErrStepBusy is Step's answer when another Step is still running on the
	// connection.
	ErrStepBusy = errors.New("own: a Step is already running on this connection")
)

type interrupted struct{}

func (interrupted) Error() string        { return "own: connection interrupted or closed" }
func (interrupted) Is(target error) bool { return target == net.ErrClosed }

// state is what the handles of one connection share.
type state struct {
	raw  net.Conn        // as Wrap was given it; only Close frees it
	view net.Conn        // the layer that Read and Write go through
	rc   syscall.RawConn // raw's socket, nil if it is not one (or not here)

	// pending holds bytes put back by Unread. Only the reading goroutine
	// touches it.
	pending []byte

	// intr is set, first of all, when Interrupt or Close starts. A Read that
	// the shutdown woke sees it, which is why it is set before the shutdown.
	intr     atomic.Bool
	woke     atomic.Bool // the interrupt reached the I/O: a shutdown, or a deadline that was accepted
	stepping atomic.Bool
	done     chan struct{}

	mu      sync.Mutex // guards the fields below, and view being replaced or having its deadline set
	closed  bool
	running bool // the hooks are running; hooks added meanwhile wait for their turn
	hooks   []func()
	hc      halfClose
}

// halfClose is what Interrupt reads to decide whether a reset may drop data,
// and what CloseWrite writes. It is guarded by state.mu and reachable only
// through (*state).withHC, which runs a function on it with the lock held
// (TestHalfCloseStateIsReachedOnlyThroughWithHC parses this package and fails on
// the usual other ways in: a selector of hc or wclosed elsewhere, a literal,
// variable or new of the type, an embedding, a withHC argument that is not a
// function literal, a use of its parameter other than .wclosed. It is a lint of
// the common slips, not a proof against a determined bypass). Interrupt decides and acts
// under the lock, so a field that a writer could change without it would make
// the decision stale. The scheduler of the owntest suites treats the locked
// body as atomic, which holds only so.
type halfClose struct {
	wclosed bool // a CloseWrite returned nil: what was written before it must still arrive
}

// withHC runs f on the half close state. The caller holds s.mu; in the owntest
// build this panics when it does not.
func (s *state) withHC(f func(h *halfClose)) {
	assertLocked(&s.mu)
	f(&s.hc)
}

// Conn is one owner's handle on a connection. Handles made by Keep share
// the connection, its hooks and its interrupt state; only the ownership
// flag is per handle.
type Conn struct {
	s     *state
	moved atomic.Bool
}

var _ net.Conn = (*Conn)(nil)

// Wrap takes ownership of c. It panics if c is already a *Conn: a second
// owner of one connection is the bug this package exists to prevent. Pass
// c.Keep() to a function that takes a *Conn instead.
func Wrap(c net.Conn) *Conn {
	if _, ok := c.(*Conn); ok {
		panic("own: Wrap of a *Conn; pass c.Keep() to a function that takes a *Conn")
	}
	return &Conn{s: &state{raw: c, view: c, rc: rawOf(c), done: make(chan struct{})}}
}

// fail turns what the system answered into ErrInterrupted if the connection
// was interrupted: a woken Read says io.EOF, a woken deadline says timeout,
// and neither is the truth.
func (c *Conn) fail(n int, err error) (int, error) {
	if err != nil && c.s.intr.Load() {
		return n, ErrInterrupted
	}
	return n, err
}

// Read returns bytes put back by Unread first, then reads from the top
// layer. Neither it nor Write takes a lock. Once the connection was
// interrupted or closed both fail with ErrInterrupted, buffered bytes too,
// and a Read that an Interrupt raced returns nothing even if the system had
// already given it bytes: the flag is checked after the read as well.
func (c *Conn) Read(p []byte) (int, error) {
	s := c.s
	if s.intr.Load() {
		return 0, ErrInterrupted // even bytes put back by Unread are gone
	}
	if len(s.pending) > 0 && len(p) > 0 {
		n := copy(p, s.pending)
		if n == len(s.pending) {
			s.pending = nil
		} else {
			s.pending = s.pending[n:]
		}
		return n, nil
	}
	n, err := s.view.Read(p)
	if s.intr.Load() {
		// An Interrupt that raced the Read: whatever it got is not handed
		// out, so no caller sees data from a connection it was told stopped.
		return 0, ErrInterrupted
	}
	return n, err
}

// Write writes to the top layer.
func (c *Conn) Write(p []byte) (int, error) {
	if c.s.intr.Load() {
		return 0, ErrInterrupted
	}
	return c.fail(c.s.view.Write(p))
}

func (c *Conn) LocalAddr() net.Addr  { return c.s.view.LocalAddr() }
func (c *Conn) RemoteAddr() net.Addr { return c.s.view.RemoteAddr() }

// SetDeadline, SetReadDeadline and SetWriteDeadline exist for net/http and
// crypto/tls, which manage their own deadlines. Business code uses Step.
// After Interrupt they do nothing: a deadline cannot undo it.
func (c *Conn) SetDeadline(t time.Time) error {
	return c.setDeadline(func(v net.Conn) error { return v.SetDeadline(t) })
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.setDeadline(func(v net.Conn) error { return v.SetReadDeadline(t) })
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.setDeadline(func(v net.Conn) error { return v.SetWriteDeadline(t) })
}

func (c *Conn) setDeadline(set func(net.Conn) error) error {
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.intr.Load() {
		return nil // Interrupt may have set a deadline in the past; leave it
	}
	return set(s.view)
}

// Unread puts back what br read from c past a protocol message, so the next
// Reads return it first. Call it before anything else reads c, and do not
// use br afterwards.
func (c *Conn) Unread(br *bufio.Reader) {
	n := br.Buffered()
	if n == 0 {
		return
	}
	b, _ := br.Peek(n)
	// What br took came before whatever was still waiting here.
	c.s.pending = append(append(make([]byte, 0, n+len(c.s.pending)), b...), c.s.pending...)
}

// Buffered is the number of bytes put back by Unread and not yet read.
func (c *Conn) Buffered() int { return len(c.s.pending) }

// Layer replaces the I/O view in place, for TLS: build gets the current
// view and returns the new one. There is still one object and one owner, so
// no "wrong layer closed" is possible. Bytes buffered by Unread are not
// lost: build's view returns them first, so a layer sees what a peer sent
// ahead of its own handshake. Layer must not run while another goroutine
// reads or writes c. Close never goes
// through a layer: it closes the socket, because a TLS close_notify could
// block on a peer that stopped reading.
func (c *Conn) Layer(build func(under net.Conn) net.Conn) error {
	s := c.s
	s.mu.Lock()
	under := s.view
	s.mu.Unlock()
	if len(s.pending) > 0 {
		under = &prefixed{Conn: under, prefix: s.pending}
		s.pending = nil
	}
	v := build(under)
	s.mu.Lock()
	s.view = v
	s.mu.Unlock()
	return nil
}

// prefixed is a view that returns bytes first, then reads from the view under
// it. Writes, deadlines and the rest pass through.
type prefixed struct {
	net.Conn
	prefix []byte
}

// CloseWrite passes through when the view under it has a half close, so a
// layer over buffered bytes keeps it.
func (p *prefixed) CloseWrite() error {
	if cw, ok := p.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return fmt.Errorf("own: %T has no half close: %w", p.Conn, errors.ErrUnsupported)
}

func (p *prefixed) Read(b []byte) (int, error) {
	if len(p.prefix) > 0 && len(b) > 0 {
		n := copy(b, p.prefix)
		p.prefix = p.prefix[n:]
		return n, nil
	}
	return p.Conn.Read(b)
}

// NetConn is the connection Wrap was given, for sdk/go/lib/handover, which
// must see the socket itself. Do not read, close or keep it.
func (c *Conn) NetConn() net.Conn { return c.s.raw }

// OnClose adds f to run once when the connection closes, after the socket
// is closed, last added first. Hooks are data: no wrapper type is needed to
// run something at close. A hook added while the hooks run (from one of them,
// say) runs after those already queued, on the closing goroutine, and a hook
// added later, to a connection that is fully closed, runs now.
func (c *Conn) OnClose(f func()) {
	s := c.s
	s.mu.Lock()
	if !s.closed || s.running {
		s.hooks = append(s.hooks, f)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	f()
}

// Keep moves ownership to a new handle and returns it. Close and
// CloseUnlessKept on this handle then do nothing. I/O through this handle
// still reaches the same connection, but using it after Keep is a bug. A
// callee that may still refuse keeps c only after its last check that can
// fail, and stores or passes on the handle Keep returned.
//
// Keep panics on a handle that was already moved: a second Keep would make
// two owners.
func (c *Conn) Keep() *Conn {
	if !c.moved.CompareAndSwap(false, true) {
		panic("own: Keep of a connection that was already moved")
	}
	return &Conn{s: c.s}
}

// CloseUnlessKept closes the connection unless this handle was moved. For defer.
func (c *Conn) CloseUnlessKept() {
	if !c.moved.Load() {
		_ = c.Close()
	}
}

// Close interrupts the connection, closes the socket and runs the hooks.
// Later calls return nil. On a moved handle it returns ErrMoved and does
// nothing.
func (c *Conn) Close() error {
	if c.moved.Load() {
		return ErrMoved
	}
	s := c.s
	c.interruptAt("close:before", "close:after", false) // so a Read that cannot be woken any other way lets go of the descriptor; a close is graceful
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.running = true
	s.mu.Unlock()
	err := s.raw.Close()
	s.runHooks()
	return err
}

// runHooks runs the queued hooks, last added first, then any added while
// they ran, and ends the running state under the lock so none is missed.
func (s *state) runHooks() {
	for {
		s.mu.Lock()
		hooks := s.hooks
		s.hooks = nil
		if len(hooks) == 0 {
			s.running = false
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		for i := len(hooks) - 1; i >= 0; i-- {
			hooks[i]()
		}
	}
}

// Interrupt wakes every blocked Read and Write now and for good, and aborts
// the connection: the far side is meant to see a failure, not a goodbye. On
// a TCP socket it sets SO_LINGER to zero, so that the close that follows
// sends an RST (and drops unsent data), and resets the connection at once
// (shutting down the read side where it cannot); blocked writers are woken by
// that, or by a write deadline in the past. A graceful FIN would be read by a
// TLS peer as the end of the stream, since crypto/tls takes a close without
// close_notify at a record boundary for io.EOF.
//
// The one exception is a connection whose CloseWrite returned nil and whose
// send queue is not empty: a reset would drop what that CloseWrite promised, so
// the socket is shut down both ways instead and the queue is delivered. If the
// far side then keeps sending, the kernel answers received data on a socket
// that cannot read it with a reset (RFC 1122), which drops the queue after all:
// the far side sees a reset then, never a clean end that is cut short. The same
// holds for a Close while received data is unread.
//
// On macOS an abort right behind a half close (a FIN that is out and
// unacknowledged) may not reach the far side as a reset: it can be left with
// the FIN. A reset into a far side whose receive window is shut is not
// accepted by it either, so it learns of the abort when it next sends.
//
// On other sockets (Unix sockets) it calls shutdown(SHUT_RDWR). Otherwise it
// sets a past deadline that later Set*Deadline calls cannot clear; if the
// connection cannot take a deadline either, nothing wakes it until Close,
// which is the one thing that frees it. Safe from any goroutine, idempotent,
// never blocks, never frees anything. Close itself is graceful: it does not
// abort.
func (c *Conn) Interrupt() { c.interruptAt("interrupt:before", "interrupt:after", true) }

// interruptAt is interrupt with a yield point before and after (inert except
// in the owntest build). The points sit outside the locked body, where no lock
// or descriptor semaphore is held.
func (c *Conn) interruptAt(before, after string, abort bool) {
	yield(c.s, before)
	c.interrupt(abort)
	yield(c.s, after)
}

func (c *Conn) interrupt(abort bool) {
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.intr.Load() {
		return
	}
	s.intr.Store(true) // before the shutdown, which is what wakes the readers that look at it
	// A socket whose CloseWrite returned nil is reset only when it has nothing
	// left to deliver (see shutdown); any other is aborted at once.
	queueEmpty := sendQueueEmpty
	if v, ok := queueOverride(s); ok {
		queueEmpty = func(int) bool { return v }
	}
	wclosed := false
	s.withHC(func(h *halfClose) { wclosed = h.wclosed })
	done, wakeWriters := shutdown(s.rc, abort, neverBlocks(s.raw), wclosed, queueEmpty)
	if !done {
		// nothing more to try if it fails: Close frees (Pipe does that for an end it owns)
		s.woke.Store(s.view.SetDeadline(time.Unix(1, 0)) == nil)
	} else {
		s.woke.Store(true)
	}
	if done && wakeWriters {
		_ = s.view.SetWriteDeadline(time.Unix(1, 0))
	}
	close(s.done)
}

// abort interrupts c and, if the interrupt could not wake its I/O (neither
// a socket nor a connection that takes deadlines), closes it, which wakes
// any net.Conn. For an owner that is ending the connection for good, such as
// Pipe; Close is once only, so a later Close does not close twice.
func (c *Conn) abort() {
	c.Interrupt()
	if !c.s.woke.Load() {
		_ = c.Close()
	}
}

// neverBlocks reports whether c promises that none of its system calls
// blocks whatever flags its descriptor has (handover's received sockets do
// all their I/O with MSG_DONTWAIT), so that no thread can be stuck in a write
// that only a shutdown of the write side would wake.
func neverBlocks(c net.Conn) bool {
	nb, ok := c.(interface{ NeverBlocks() bool })
	return ok && nb.NeverBlocks()
}

// Done is closed by Interrupt or Close.
func (c *Conn) Done() <-chan struct{} { return c.s.done }

// CloseWrite half-closes through the top layer if it can (TLS close_notify,
// or a socket's shutdown(SHUT_WR)). Otherwise it returns an error wrapping
// errors.ErrUnsupported. It never closes the connection.
//
// The contract: a CloseWrite that returns nil has delivered, or will deliver,
// everything written before it, as long as the far side does not send on after
// the connection was interrupted or closed (see Interrupt: data arriving on a
// socket that was shut down makes the kernel reset it, which drops the queue,
// and the far side sees that reset, not a clean end). A later Interrupt does
// not take the promise back: it resets the connection only if nothing is left
// in the send queue. An Interrupt or a Close that came before CloseWrite began,
// or that lands before it returns (a Close in that window too), makes it
// return ErrInterrupted even if the half close itself went through: the
// Interrupt aborted at once and may have dropped queued data, so nil is never
// returned after a reset.
//
// On macOS a reset right behind a half close may not reach the far side (see
// Interrupt).
//
// A TLS layer's CloseWrite (crypto/tls) takes the write deadline over: it sets
// its own, 5 s ahead, to send close_notify, and then one in the past. An
// Interrupt does not rely on the deadline, it resets the socket, so the write
// of the alert fails at once and CloseWrite returns.
func (c *Conn) CloseWrite() error {
	if cw, ok := c.s.view.(interface{ CloseWrite() error }); ok {
		s := c.s
		if s.intr.Load() {
			return ErrInterrupted
		}
		yield(s, "closewrite:before")
		_, err := c.fail(0, cw.CloseWrite())
		yield(s, "closewrite:after-call")
		s.mu.Lock()
		defer s.mu.Unlock()
		if err != nil {
			return err
		}
		if s.intr.Load() {
			return ErrInterrupted
		}
		s.withHC(func(h *halfClose) { h.wclosed = true })
		return nil
	}
	return fmt.Errorf("own: %T has no half close: %w", c.s.view, errors.ErrUnsupported)
}
