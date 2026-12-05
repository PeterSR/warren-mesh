//go:build !unix

package conntest

import (
	"errors"
	"net"
	"syscall"
	"testing"
)

// SocketPair skips the test: unix stream sockets are not available here.
func SocketPair(t testing.TB) (mine, far net.Conn) {
	t.Helper()
	t.Skip("no unix socket pairs on this platform")
	return nil, nil
}

// MakeBlocking skips the test: descriptors cannot be shared here.
func MakeBlocking(t testing.TB, c syscall.Conn) {
	t.Helper()
	t.Skip("no shared file descriptions on this platform")
}

// DrainNow is not available here: it returns an error that wraps
// errors.ErrUnsupported.
func DrainNow(net.Conn) ([]byte, error) { return nil, errors.ErrUnsupported }
