//go:build unix

package testfd

import (
	"net"
	"syscall"
	"testing"
)

// Attach writes msg on c, a unix connection, with a descriptor for every
// conn attached to it (SCM_RIGHTS). The conns stay open and the caller's.
func Attach(t testing.TB, c net.Conn, msg string, conns ...syscall.Conn) {
	t.Helper()
	var fds []int
	for _, sc := range conns {
		rc, err := sc.SyscallConn()
		if err != nil {
			t.Error(err)
			return
		}
		if err := rc.Control(func(fd uintptr) { fds = append(fds, int(fd)) }); err != nil {
			t.Error(err)
			return
		}
	}
	// A connection read through handover.Guard wraps the unix one (testfd
	// cannot import handover: its own tests use testfd).
	u, ok := c.(*net.UnixConn)
	if w, isW := c.(interface{ UnixConn() *net.UnixConn }); isW {
		u, ok = w.UnixConn(), true
	}
	if !ok {
		t.Errorf("testfd.Attach: %T is not a unix connection", c)
		return
	}
	if _, _, err := u.WriteMsgUnix([]byte(msg), syscall.UnixRights(fds...), nil); err != nil {
		t.Error(err)
	}
}
