//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"io"
	"sync"
	"syscall"
)

// recvFunc is one non-blocking recvmsg on fd, as recvPlain is.
type recvFunc func(fd int, b, oob []byte) (n, oobn, flags int, err error)

// recvPlain is one non-blocking recvmsg with no flags that change what is
// installed: whatever descriptors come with the bytes are in the caller's
// table when it returns, and the caller must close them.
func recvPlain(fd int, b, oob []byte) (n, oobn, flags int, err error) {
	for {
		n, oobn, flags, _, err = syscall.Recvmsg(fd, b, oob, syscall.MSG_DONTWAIT)
		if err != syscall.EINTR {
			return
		}
	}
}

var oobPool = sync.Pool{New: func() any { b := make([]byte, oobSize); return &b }}

// readDiscarding is a Read of up to len(p) bytes from the socket behind rc
// that closes every descriptor which arrives with them. It reads through
// rc.Read, so the connection's deadlines and Close act on it as on any
// read. syscall.ForkLock is held for reading around the recvmsg and the
// close, never across a wait (a would-block is returned to the poller), so
// a process started by fork and exec cannot inherit a descriptor in the
// instant between its arrival and its close.
//
// The count is never negative, and the end of the stream is io.EOF itself,
// as from net.Conn.Read. A message that carries descriptors but no bytes is
// not an end of stream: the read goes on.
func readDiscarding(rc syscall.RawConn, p []byte, recv recvFunc) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	ob := oobPool.Get().(*[]byte)
	defer oobPool.Put(ob)
	oob := *ob
	for {
		var n int
		var rerr error
		var discarded bool
		err := rc.Read(func(fd uintptr) bool {
			syscall.ForkLock.RLock()
			defer syscall.ForkLock.RUnlock()
			var oobn int
			n, oobn, _, rerr = recv(int(fd), p, oob)
			fds := scanRights(oob[:max(min(oobn, len(oob)), 0)])
			closeAll(fds)
			discarded = len(fds) > 0
			return rerr != syscall.EAGAIN // false: the poller waits for the socket
		})
		n = max(n, 0)
		switch {
		case err != nil:
			return 0, err
		case rerr != nil:
			return 0, rerr
		case n > 0:
			return n, nil
		case !discarded:
			return 0, io.EOF
		}
	}
}
