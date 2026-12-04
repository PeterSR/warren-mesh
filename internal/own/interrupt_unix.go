//go:build unix

package own

import (
	"net"
	"syscall"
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

// shutdown shuts the socket down both ways, which wakes a read blocked on
// it even if the socket was made blocking behind Go's back (a plugin that
// kept its copy of a handed over socket can do that), where a deadline or a
// Close would leave the thread in the read. It reports whether it did.
// Control on a socket that was closed meanwhile fails safely: Go keeps the
// descriptor from being reused while Control runs.
func shutdown(rc syscall.RawConn) bool {
	if rc == nil {
		return false
	}
	ok := false
	if err := rc.Control(func(fd uintptr) { ok = syscall.Shutdown(int(fd), syscall.SHUT_RDWR) == nil }); err != nil {
		return false
	}
	return ok
}
