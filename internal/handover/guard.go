package handover

import "net"

// Unix is the unix stream connection behind c: c itself if it is one, or
// the one a connection returned by Guard wraps. Code that needs the raw
// connection (to send a descriptor, to ask for the peer's credentials)
// goes through it, so it works whether or not Guard wrapped the connection.
func Unix(c net.Conn) (*net.UnixConn, bool) {
	switch v := c.(type) {
	case *net.UnixConn:
		return v, true
	case interface{ UnixConn() *net.UnixConn }:
		return v.UnixConn(), true
	}
	return nil, false
}
