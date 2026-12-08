//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package handover

import "net"

// Guard returns c: no descriptor can arrive on a connection here, because
// nothing hands one over on this platform.
func Guard(c net.Conn) net.Conn { return c }
