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

// watchEvery is how often the watchdog looks, in nanoseconds (tests shorten it).
var watchEvery atomic.Int64

func init() { watchEvery.Store(int64(time.Second)) }

// received is the connection Receive returns. Its socket shares one open
// file description with the sender's copy, so the sender can set flags on it
// at any time, O_NONBLOCK among them. Once that is cleared, Go's reads and
// writes block inside the system call, where neither a deadline nor anything
// else reaches them: each idle read would hold a goroutine and an OS thread
// (Go aborts at 10000), and whatever the caller reserved for them, for as
// long as the sender likes.
//
// So every received connection with an operation in flight is looked at by
// one watchdog, about once a second, and one whose descriptor is blocking is
// shut down, which wakes the call. The channel is lost, and only the channel
// of the plugin that did it. Deadlines need nothing of their own: on a
// non-blocking socket Go's poller ends the operation, leaving the connection
// usable as a caller that sets a short deadline expects, and on a blocking
// one the watchdog ends it within the second, deadline or not. Every
// consumer gets this by taking the connection from Receive.
type received struct {
	net.Conn
	inflight atomic.Int32
	kills    atomic.Uint32 // counts the shutdowns, so an operation can tell one ended it
}

// The watchdog goroutine runs while conns is not empty.
var watch struct {
	mu      sync.Mutex
	conns   map[*received]struct{}
	running bool
	rounds  atomic.Uint64 // completed looks, for tests
}

func newReceived(nc net.Conn) *received {
	c := &received{Conn: nc}
	watch.mu.Lock()
	defer watch.mu.Unlock()
	if watch.conns == nil {
		watch.conns = map[*received]struct{}{}
	}
	watch.conns[c] = struct{}{}
	if !watch.running {
		watch.running = true
		go watchdog()
	}
	return c
}

func watchdog() {
	for {
		time.Sleep(time.Duration(watchEvery.Load()))
		watch.mu.Lock()
		if len(watch.conns) == 0 {
			watch.running = false
			watch.mu.Unlock()
			return
		}
		var busy []*received
		for c := range watch.conns {
			if c.inflight.Load() > 0 {
				busy = append(busy, c)
			}
		}
		watch.mu.Unlock()
		for _, c := range busy {
			if c.blocking() {
				c.kills.Add(1)
				Shutdown(c)
			}
		}
		watch.rounds.Add(1)
	}
}

// timeout is err's replacement for an operation the watchdog ended.
func (c *received) timeout(op string) error {
	return &net.OpError{Op: op, Net: "tcp", Source: c.LocalAddr(), Addr: c.RemoteAddr(), Err: os.ErrDeadlineExceeded}
}

func (c *received) Read(p []byte) (int, error) {
	k := c.kills.Load()
	c.inflight.Add(1)
	n, err := c.Conn.Read(p)
	c.inflight.Add(-1)
	if err != nil && c.kills.Load() != k {
		err = c.timeout("read")
	}
	return n, err
}

func (c *received) Write(p []byte) (int, error) {
	k := c.kills.Load()
	c.inflight.Add(1)
	n, err := c.Conn.Write(p)
	c.inflight.Add(-1)
	if err != nil && c.kills.Load() != k {
		err = c.timeout("write")
	}
	return n, err
}

// blocking reports whether the socket has lost O_NONBLOCK. A descriptor it
// cannot look at counts as blocking: the only cost of being wrong that way
// is a channel that was in trouble anyway.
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
	watch.mu.Lock()
	delete(watch.conns, c)
	watch.mu.Unlock()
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
