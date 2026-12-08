//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"net"
	"runtime"
	"syscall"
	"time"
)

// Guard returns a connection that reads c's bytes and closes every
// descriptor that arrives with them. Every unix stream connection Warren
// accepts or dials goes through it (see fsutil.ListenUnix and fsutil.DialUnix),
// because the system does not do this itself here: a plain read on macOS
// installs the descriptors attached to what it reads in the reader's own
// table, without close-on-exec and outside syscall.ForkLock, and drops the
// message that named them. A hostile peer could attach a few hundred to
// every request and starve the process of descriptors, and a child started
// meanwhile would inherit them. Linux closes them in the kernel, so there
// Guard is the identity (the wrapper is still built there, for its tests).
//
// A connection that is not a unix stream connection comes back as it is.
// Unix gives the connection a guarded one wraps, which is what Send and
// Receive use: the one read that is meant to take a descriptor does not go
// through the guarded Read.
func Guard(c net.Conn) net.Conn {
	if runtime.GOOS == "linux" {
		return c
	}
	return newGuarded(c)
}

// newGuarded wraps c as Guard does on a system whose kernel keeps descriptors.
func newGuarded(c net.Conn) net.Conn {
	u, ok := c.(*net.UnixConn)
	if !ok || u.LocalAddr().Network() != "unix" {
		return c
	}
	rc, err := u.SyscallConn()
	if err != nil {
		return c
	}
	return &guarded{u: u, rc: rc}
}

// guarded is a unix connection whose Read closes the descriptors it
// receives. Everything else is the connection's own.
type guarded struct {
	u  *net.UnixConn
	rc syscall.RawConn
}

func (g *guarded) UnixConn() *net.UnixConn { return g.u }

func (g *guarded) Read(p []byte) (int, error) { return readDiscarding(g.rc, p, recvPlain) }

func (g *guarded) Write(p []byte) (int, error)           { return g.u.Write(p) }
func (g *guarded) Close() error                          { return g.u.Close() }
func (g *guarded) CloseWrite() error                     { return g.u.CloseWrite() }
func (g *guarded) CloseRead() error                      { return g.u.CloseRead() }
func (g *guarded) LocalAddr() net.Addr                   { return g.u.LocalAddr() }
func (g *guarded) RemoteAddr() net.Addr                  { return g.u.RemoteAddr() }
func (g *guarded) SetDeadline(t time.Time) error         { return g.u.SetDeadline(t) }
func (g *guarded) SetReadDeadline(t time.Time) error     { return g.u.SetReadDeadline(t) }
func (g *guarded) SetWriteDeadline(t time.Time) error    { return g.u.SetWriteDeadline(t) }
func (g *guarded) SyscallConn() (syscall.RawConn, error) { return g.u.SyscallConn() }
