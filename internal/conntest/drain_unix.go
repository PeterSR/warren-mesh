//go:build unix && !aix

package conntest

import (
	"errors"
	"io"
	"net"
	"syscall"
)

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
