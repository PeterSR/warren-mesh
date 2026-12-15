//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package handover

import (
	"net"
	"time"
)

// Possible is false: sockets are not handed over on this platform.
func Possible(uc, c net.Conn) bool { return false }

// Send hands nothing over on this platform.
func Send(uc, c net.Conn) error { return ErrUnsupported }

// Receive takes nothing on this platform.
func Receive(uc net.Conn, deadline time.Time) (net.Conn, error) { return nil, ErrUnsupported }

// TCP reports whether c is a TCP connection.
func TCP(c net.Conn) bool {
	_, ok := c.(*net.TCPConn)
	return ok
}
