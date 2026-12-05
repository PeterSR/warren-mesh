//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"io"
	"net"
	"os"
	"sync"
	"syscall"
)

// received is the connection Receive returns. Its socket shares one open
// file description with the sender's copy, so the sender can set flags on it
// at any time, O_NONBLOCK among them. A plain read or write on a socket that
// has lost O_NONBLOCK blocks inside the system call, where neither a
// deadline nor anything else reaches it: each idle read would hold a
// goroutine and an OS thread (Go aborts at 10000), and whatever the caller
// reserved for them, for as long as the sender likes.
//
// So nothing here depends on the flag. Every system call made for Read and
// Write carries MSG_DONTWAIT (on macOS also MSG_NBIO, see msgSendNoWait), which makes that one call non-blocking
// whatever the description's flags are, and a would-block is handed back to
// Go's poller, which waits for readiness with the connection's deadlines and
// Close acting on it, as on any net.Conn. No call can block in the kernel,
// so there is nothing to watch for, and a plugin can clear the flag, set it
// again, or toggle it at any moment without effect. Every consumer gets this
// by taking the connection from Receive.
type received struct {
	net.Conn
	tcp *net.TCPConn
	rc  syscall.RawConn

	// Each direction has one prebuilt callback for rc.Read or rc.Write and
	// the state it works on, so a Read or Write allocates nothing. net.Conn
	// allows concurrent calls, so each direction's state is guarded by its
	// own mutex, held across the rc call. The fd lock inside rc serialises
	// calls in one direction anyway.
	rmu  sync.Mutex
	rbuf []byte
	rn   int
	rerr error
	rfn  func(fd uintptr) bool

	wmu  sync.Mutex
	wbuf []byte
	wdn  int
	werr error
	wfn  func(fd uintptr) bool
}

func newReceived(nc net.Conn) (*received, bool) {
	t, ok := nc.(*net.TCPConn)
	if !ok {
		return nil, false
	}
	rc, err := t.SyscallConn()
	if err != nil {
		return nil, false
	}
	c := &received{Conn: nc, tcp: t, rc: rc}
	c.rfn = c.readOnce
	c.wfn = c.writeOnce
	return c, true
}

// readOnce is the callback for rc.Read. It works on rbuf, rn and rerr, which
// the caller holds rmu for.
func (c *received) readOnce(fd uintptr) bool {
	c.rn, c.rerr = recvDontWait(int(fd), c.rbuf)
	return c.rerr != syscall.EAGAIN // false: the poller waits for the socket
}

// writeOnce is the callback for rc.Write. It works on wbuf, wdn and werr,
// which the caller holds wmu for.
func (c *received) writeOnce(fd uintptr) bool {
	for c.wdn < len(c.wbuf) {
		n, e := sendDontWait(int(fd), c.wbuf[c.wdn:])
		if n > 0 {
			c.wdn += n
		}
		if e != nil {
			c.werr = e
			return e != syscall.EAGAIN // false: the poller waits for room
		}
		if n <= 0 {
			c.werr = io.ErrUnexpectedEOF
			return true
		}
	}
	c.werr = nil
	return true
}

// opError dresses err as net.Conn does: a deadline or a close from the
// poller, or an error number from the call. io.EOF is returned bare.
func (c *received) opError(op, call string, err error) error {
	switch err {
	case nil, io.EOF:
		return err
	}
	if errno, ok := err.(syscall.Errno); ok {
		err = os.NewSyscallError(call, errno)
	}
	return &net.OpError{Op: op, Net: "tcp", Source: c.LocalAddr(), Addr: c.RemoteAddr(), Err: err}
}

func (c *received) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.rmu.Lock()
	c.rbuf, c.rn, c.rerr = p, 0, nil
	err := c.rc.Read(c.rfn)
	n, rerr := c.rn, c.rerr
	c.rbuf, c.rerr = nil, nil
	c.rmu.Unlock()
	if err == nil {
		err = rerr
	}
	n = max(n, 0)
	if err == nil && n == 0 {
		err = io.EOF // the peer closed its end
	}
	return n, c.opError("read", "recvfrom", err)
}

func (c *received) Write(p []byte) (int, error) {
	c.wmu.Lock()
	c.wbuf, c.wdn, c.werr = p, 0, nil
	err := c.rc.Write(c.wfn)
	done, werr := c.wdn, c.werr
	c.wbuf, c.werr = nil, nil
	c.wmu.Unlock()
	if err == nil {
		err = werr
	}
	if err == io.ErrUnexpectedEOF {
		err = io.ErrShortWrite
	}
	return done, c.opError("write", "sendmsg", err)
}

// recvDontWait is one recvfrom on fd that does not block whatever fd's flags
// are. A would-block comes back as EAGAIN.
func recvDontWait(fd int, p []byte) (int, error) {
	for {
		n, _, err := syscall.Recvfrom(fd, p, syscall.MSG_DONTWAIT)
		if err != syscall.EINTR {
			return n, err
		}
	}
}

// sendDontWait is one send on fd that does not block whatever fd's flags
// are, and (where the system has the flag) does not raise SIGPIPE. A
// would-block comes back as EAGAIN.
func sendDontWait(fd int, p []byte) (int, error) {
	for {
		n, err := syscall.SendmsgN(fd, p, nil, nil, msgSendNoWait|msgNoSignal)
		if err != syscall.EINTR {
			return n, err
		}
	}
}

// Close shuts the socket down both ways before closing it (unless it was
// aborted, see Shutdown). That no longer
// wakes anything, since no call can block, but the descriptor is shared with
// the plugin's copy of the open file description: closing Warren's descriptor
// alone only drops one reference, and the connection would stay open for as
// long as the plugin held its copy. The shutdown ends the channel itself, so
// the far end sees it end when Warren says so.
func (c *received) Close() error {
	Shutdown(c)
	return c.Conn.Close()
}

// NeverBlocks says that no call on this connection blocks in a system call,
// whatever flags its descriptor has.
func (c *received) NeverBlocks() bool { return true }

func (c *received) CloseWrite() error { return c.tcp.CloseWrite() }
func (c *received) CloseRead() error  { return c.tcp.CloseRead() }

// SyscallConn gives code that needs the descriptor its Control, Read and
// Write, and nothing else. The socket's own RawConn also has PollFD, which
// os.File's ReadFrom and WriteTo look for to splice or sendfile on the
// socket directly, past MSG_DONTWAIT: those follow the description's
// O_NONBLOCK, which the plugin controls.
func (c *received) SyscallConn() (syscall.RawConn, error) { return rawOnly{c.rc}, nil }

// rawOnly is a syscall.RawConn without the methods of the concrete type.
type rawOnly struct{ rc syscall.RawConn }

func (r rawOnly) Control(f func(fd uintptr)) error    { return r.rc.Control(f) }
func (r rawOnly) Read(f func(fd uintptr) bool) error  { return r.rc.Read(f) }
func (r rawOnly) Write(f func(fd uintptr) bool) error { return r.rc.Write(f) }

// Unwrap is the plain socket behind the connection, for tests that look at
// what was received.
func (c *received) Unwrap() net.Conn { return c.Conn }
