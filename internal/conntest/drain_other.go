//go:build !unix || aix

package conntest

import (
	"errors"
	"net"
)

// DrainNow is not available here (no non-blocking receive flag, or no unix
// sockets): it returns an error that wraps errors.ErrUnsupported.
func DrainNow(net.Conn) ([]byte, error) { return nil, errors.ErrUnsupported }
