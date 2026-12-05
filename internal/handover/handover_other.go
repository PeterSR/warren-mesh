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

// Shutdown does nothing on this platform.
func Shutdown(c net.Conn) {}
