//go:build unix

package own

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

// rawOf is the raw socket of c, if it is one or wraps one: a connection
// that wraps another says so with NetConn, as tls.Conn does, and shutting
// the socket down is what wakes it whatever sits on top.
func rawOf(c net.Conn) syscall.RawConn {
	for range 8 {
		if sc, ok := c.(syscall.Conn); ok {
			rc, err := sc.SyscallConn()
			if err != nil {
				return nil
			}
			return rc
		}
		u, ok := c.(interface{ NetConn() net.Conn })
		if !ok {
			return nil
		}
		c = u.NetConn()
	}
	return nil
}

// shutdown wakes the readers of the socket. With abort, a TCP socket gets
// SO_LINGER 0 (its close then sends an RST) and only its read side is shut
// down, which leaves the writers to be woken by a deadline (wakeWriters);
// anything else is shut down both ways, which wakes a read blocked on it
// even if the socket was made blocking behind Go's back (a plugin that kept
// its copy of a handed over socket can do that), where a deadline or a Close
// would leave the thread in the read. A TCP socket that is not O_NONBLOCK,
// and that does not promise never to block (neverBlocks), is also shut down
// both ways: a thread blocked in a write is woken by nothing else. It
// reports whether it did. Control on
// a socket that was closed meanwhile fails safely: Go keeps the descriptor
// from being reused while Control runs.
func shutdown(rc syscall.RawConn, abort, neverBlocks, wclosed bool, queueEmpty func(fd int) bool) (done, wakeWriters bool) {
	if rc == nil {
		return false, false
	}
	// One result struct, captured once, in place of a variable for each: the
	// closure Control takes is allocated on every call.
	var r struct{ done, wakeWriters bool }
	err := rc.Control(func(fd uintptr) {
		f := int(fd)
		// A direction that was half closed cleanly is reset only when nothing
		// is left in the send queue: a reset drops what was not delivered.
		if abort && isTCP(f) && (neverBlocks || nonBlocking(f)) && (!wclosed || queueEmpty(f)) {
			if reset(f) {
				r.done, r.wakeWriters = true, true
				return
			}
		}
		r.done = syscall.Shutdown(f, syscall.SHUT_RDWR) == nil
	})
	if err != nil {
		return false, false
	}
	return r.done, r.wakeWriters
}

// reset aborts a TCP socket: SO_LINGER 0, so that its close sends an RST, and
// the reset at once where that is possible, else a shutdown of the read side.
func reset(f int) bool {
	return syscall.SetsockoptLinger(f, syscall.SOL_SOCKET, syscall.SO_LINGER, &syscall.Linger{Onoff: 1}) == nil &&
		(resetNow(f) || syscall.Shutdown(f, syscall.SHUT_RD) == nil)
}

// nonBlocking reports whether fd has O_NONBLOCK. A description that another
// process made blocking can hold a thread in a write that no deadline wakes,
// and only a shutdown of the write side does; that costs the RST, so it is
// the fallback and not the rule.
func nonBlocking(fd int) bool {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	return err == nil && flags&unix.O_NONBLOCK != 0
}

// isTCP reports whether fd is a stream socket on an IP address.
func isTCP(fd int) bool {
	if t, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_TYPE); err != nil || t != syscall.SOCK_STREAM {
		return false
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		return false
	}
	switch sa.(type) {
	case *syscall.SockaddrInet4, *syscall.SockaddrInet6:
		return true
	}
	return false
}
