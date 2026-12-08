//go:build windows

package fsutil

import (
	"net"
	"os"
)

// ListenUnix listens on a Unix socket at path, replacing a socket a previous
// run left there. Close
// removes path.
func ListenUnix(path string) (net.Listener, error) { return ListenUnixMode(path, 0) }

// ListenUnixMode is ListenUnix. Windows has no permission bits for a socket
// file, so mode is not applied.
func ListenUnixMode(path string, mode os.FileMode) (net.Listener, error) {
	_ = os.Remove(path)
	return net.Listen("unix", path)
}
