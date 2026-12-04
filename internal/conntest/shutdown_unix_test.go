//go:build unix

package conntest

import (
	"net"
	"syscall"
	"testing"
)

// A socket whose Close shuts it down first wakes a reader even on a blocking
// description, and the check for that passes on it.
type shutdownConn struct{ net.Conn }

func (c shutdownConn) SyscallConn() (syscall.RawConn, error) {
	return c.Conn.(syscall.Conn).SyscallConn()
}

func (c shutdownConn) CloseWrite() error {
	return c.Conn.(interface{ CloseWrite() error }).CloseWrite()
}

func (c shutdownConn) Close() error {
	if rc, err := c.SyscallConn(); err == nil {
		_ = rc.Control(func(fd uintptr) { _ = syscall.Shutdown(int(fd), syscall.SHUT_RDWR) })
	}
	return c.Conn.Close()
}

func TestBlockingDescriptionCheckPassesOnAShutdownClose(t *testing.T) {
	Conformance(t, Pair{Name: "shutdown", WakesBlocking: true, HalfClose: true, New: func(t testing.TB) (net.Conn, net.Conn) {
		a, b := SocketPair(t)
		return shutdownConn{a}, b
	}})
}
