//go:build unix

package conntest

import (
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
)

// SocketPair is a connected pair of unix stream sockets, made without a
// path on the file system.
func SocketPair(t testing.TB) (mine, far net.Conn) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	syscall.CloseOnExec(fds[0])
	syscall.CloseOnExec(fds[1])
	mine = fileConn(t, fds[0], "mine")
	far = fileConn(t, fds[1], "far")
	t.Cleanup(func() { _ = mine.Close(); _ = far.Close() })
	return mine, far
}

func fileConn(t testing.TB, fd int, name string) net.Conn {
	f := os.NewFile(uintptr(fd), name)
	defer f.Close() // FileConn dups it, so this one goes

	c, err := net.FileConn(f) // fsutil:ok one end of a socket pair this test made; no peer attaches descriptors to it
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// MakeBlocking does what a process that holds another descriptor for c's
// socket does when it clears O_NONBLOCK on it: the flag belongs to the open
// file description that both share, so c's own reads now block a thread and
// Go's poller can no longer wake them. A plugin that was handed a socket
// and kept its copy can do this. The extra descriptor is closed when the
// test ends.
func MakeBlocking(t testing.TB, c syscall.Conn) {
	t.Helper()
	rc, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var dup int
	var derr error
	if err := rc.Control(func(fd uintptr) { dup, derr = syscall.Dup(int(fd)) }); err != nil {
		t.Fatal(err)
	}
	if derr != nil {
		t.Fatal(derr)
	}
	syscall.CloseOnExec(dup)
	if err := syscall.SetNonblock(dup, false); err != nil {
		_ = syscall.Close(dup)
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Close(dup) })
}

// DrainNow reads what is already queued on c, without waiting: it returns
// the bytes, and the error that ends them. io.EOF means the far end closed;
// syscall.EAGAIN means it is still open and has nothing more queued. It is for
// asserting right after a call returned that a connection was closed, where
// waiting for the close would only hide a leak behind a timeout (or a
// collector that finalizes the socket).
func DrainNow(c net.Conn) ([]byte, error) {
	sc, ok := c.(syscall.Conn)
	if !ok {
		return nil, errors.ErrUnsupported
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return nil, err
	}
	var out []byte
	var rerr error
	buf := make([]byte, 4096)
	err = rc.Read(func(fd uintptr) bool {
		for {
			n, _, err := syscall.Recvfrom(int(fd), buf, syscall.MSG_DONTWAIT)
			if err == syscall.EINTR {
				continue
			}
			if err != nil {
				rerr = err
				return true
			}
			if n == 0 {
				rerr = io.EOF
				return true
			}
			out = append(out, buf[:n]...)
		}
	})
	if err != nil {
		return out, err
	}
	return out, rerr
}
