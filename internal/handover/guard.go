package handover

import "net"

// Unix is the unix stream connection behind c: c itself if it is one, an
// own.Conn's (with nothing buffered), or
// the one a connection returned by Guard wraps. Code that needs the raw
// connection (to send a descriptor, to ask for the peer's credentials)
// goes through it, so it works whether or not Guard wrapped the connection.
func Unix(c net.Conn) (*net.UnixConn, bool) {
	switch v := c.(type) {
	case *net.UnixConn:
		return v, true
	case interface{ UnixConn() *net.UnixConn }:
		return v.UnixConn(), true
	case interface {
		NetConn() net.Conn
		Buffered() int
	}:
		// An own.Conn: the connection under it, if nothing it holds back
		// would be read before the descriptor.
		if v.Buffered() == 0 {
			return Unix(v.NetConn())
		}
	}
	return nil, false
}
