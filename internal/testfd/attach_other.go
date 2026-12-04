//go:build !unix

package testfd

import (
	"net"
	"syscall"
	"testing"
)

// Attach skips the test: there are no unix connections to attach to here.
func Attach(t testing.TB, c net.Conn, msg string, conns ...syscall.Conn) {
	t.Helper()
	t.Skip("descriptors cannot be attached to messages on this platform")
}
