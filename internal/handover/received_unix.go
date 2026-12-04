//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

// recheckEvery is how often a passed deadline with an operation still in
// flight looks at the descriptor again.
const recheckEvery = 50 * time.Millisecond

// received is the connection Receive returns. Its socket shares one open
// file description with the sender's copy, so the sender can clear
// O_NONBLOCK on it. Go's reads and writes on the socket then block inside
// the system call, where no deadline reaches them: a deadline alone would
// hold a goroutine and a thread, and whatever the caller reserved for them
// (a pre-auth slot), for as long as the sender likes. So a deadline that
// passes while an operation is in flight looks at the descriptor, and if it
// has been made blocking, shuts the socket down, which wakes the call. The
// channel is lost, and only the channel of the plugin that did it.
//
// Looking first, instead of always shutting down, keeps the contract of a
// deadline on a well-behaved socket: an operation that times out leaves the
// connection usable, as code that sets a short deadline, finds nothing, and
// carries on expects. A deadline that passes with nothing in flight does
// nothing either; the next operation sees it and fails at once, as Go's own
// would. Every consumer gets this by taking the connection from Receive,
// none has to remember it.
type received struct {
	net.Conn
	mu     sync.Mutex
	r, w   dir
	killed atomic.Bool
}

// dir is one direction's deadline, and the operations in flight under it.
type dir struct {
	deadline time.Time
	timer    *time.Timer
	gen      uint64 // changes with every SetDeadline, so a stale timer does nothing
	busy     int
}

func (c *received) timeout(op string) error {
	return &net.OpError{Op: op, Net: c.RemoteAddr().Network(), Source: c.LocalAddr(), Addr: c.RemoteAddr(), Err: os.ErrDeadlineExceeded}
}

// begin registers an operation in d, or refuses it if the deadline passed.
func (c *received) begin(d *dir) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !d.deadline.IsZero() && !time.Now().Before(d.deadline) {
		return false
	}
	d.busy++
	return true
}

func (c *received) end(d *dir) {
	c.mu.Lock()
	d.busy--
	c.mu.Unlock()
}

func (c *received) Read(p []byte) (int, error) {
	if !c.begin(&c.r) {
		return 0, c.timeout("read")
	}
	n, err := c.Conn.Read(p)
	c.end(&c.r)
	if err != nil && c.killed.Load() {
		err = c.timeout("read")
	}
	return n, err
}

func (c *received) Write(p []byte) (int, error) {
	if !c.begin(&c.w) {
		return 0, c.timeout("write")
	}
	n, err := c.Conn.Write(p)
	c.end(&c.w)
	if err != nil && c.killed.Load() {
		err = c.timeout("write")
	}
	return n, err
}

func (c *received) SetReadDeadline(t time.Time) error {
	if err := c.Conn.SetReadDeadline(t); err != nil {
		return err
	}
	c.arm(&c.r, t)
	return nil
}

func (c *received) SetWriteDeadline(t time.Time) error {
	if err := c.Conn.SetWriteDeadline(t); err != nil {
		return err
	}
	c.arm(&c.w, t)
	return nil
}

func (c *received) SetDeadline(t time.Time) error {
	if err := c.Conn.SetDeadline(t); err != nil {
		return err
	}
	c.arm(&c.r, t)
	c.arm(&c.w, t)
	return nil
}

func (c *received) arm(d *dir, t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	d.deadline = t
	d.gen++
	if !t.IsZero() {
		d.timer = c.after(d, time.Until(t))
	}
}

// after schedules a look at d, as it stands now. c.mu is held.
func (c *received) after(d *dir, wait time.Duration) *time.Timer {
	gen := d.gen
	return time.AfterFunc(wait, func() { c.passed(d, gen) })
}

// passed runs when d's deadline has passed, or again recheckEvery later.
func (c *received) passed(d *dir, gen uint64) {
	c.mu.Lock()
	if d.gen != gen || d.busy == 0 {
		c.mu.Unlock()
		return
	}
	if !c.blocking() {
		// Go's poller is ending the operation by itself; look again in
		// case the descriptor is made blocking while it still runs.
		d.timer = c.after(d, recheckEvery)
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	c.killed.Store(true)
	Shutdown(c)
}

// blocking reports whether the socket has lost O_NONBLOCK. A descriptor it
// cannot look at counts as blocking: the only cost of being wrong that way
// is a channel that was past its deadline anyway.
func (c *received) blocking() bool {
	rc, ok := socketOf(c.Conn)
	if !ok {
		return false
	}
	block := true
	if err := rc.Control(func(fd uintptr) {
		fl, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
		block = err != nil || fl&unix.O_NONBLOCK == 0
	}); err != nil {
		return false // the connection is closed; nothing to wake
	}
	return block
}

// Close shuts the socket down first, so it cannot wait for a read that a
// blocking socket never ends.
func (c *received) Close() error {
	Shutdown(c)
	return c.Conn.Close()
}

func (c *received) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Close()
}

// Unwrap is the plain socket behind the connection, for tests that look at
// what was received.
func (c *received) Unwrap() net.Conn { return c.Conn }
