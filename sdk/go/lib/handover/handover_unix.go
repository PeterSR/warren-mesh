//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package handover

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Possible reports whether Send could hand c over on uc.
func Possible(uc, c net.Conn) bool {
	if _, ok := Unix(uc); !ok {
		return false
	}
	_, ok := socketOf(c)
	return ok
}

// socketOf is c's socket, if c is a TCP connection of its own. Only TCP is
// handed over: links carry TCP, and a unix socket received here would be one
// end of a pair whose other end can send descriptors that Warren's plain
// reads install on macOS and the BSDs.
func socketOf(c net.Conn) (syscall.RawConn, bool) {
	if r, ok := c.(*received); ok {
		c = r.Conn
	}
	t, ok := c.(*net.TCPConn)
	if !ok {
		return nil, false
	}
	rc, err := t.SyscallConn()
	return rc, err == nil
}

// TCP reports whether c is a TCP connection, a received socket included.
func TCP(c net.Conn) bool {
	_, ok := socketOf(c)
	return ok
}

// Send answers the ask: it writes one byte on uc with c's socket attached.
// The receiver gets its own copy of the socket; the caller keeps c until it
// has read the acknowledgement (see ReadAck), then closes the unix
// connection and after it c, because a socket in flight whose only reference
// is the sender's can lose its pending data on some systems (macOS): once c
// is gone, no acknowledgement may arrive for it.
func Send(uc, c net.Conn) error {
	u, isUnix := Unix(uc)
	rc, isSocket := socketOf(c)
	if !isUnix || !isSocket {
		return ErrUnsupported
	}
	var n int
	var werr error
	if err := rc.Control(func(fd uintptr) {
		n, _, werr = u.WriteMsgUnix([]byte{sockByte}, syscall.UnixRights(int(fd)), nil)
	}); err != nil {
		return err
	}
	if werr != nil {
		return werr
	}
	if n != 1 {
		return errors.New("handover: the byte was not sent")
	}
	return nil
}

// oobSize is the room Receive gives the control data of its one recvmsg: the
// most a sender can deliver in one message (Linux allows 253 descriptors,
// 1028 bytes with the header; macOS fewer), with room to spare. A buffer
// that holds all of it means no system's behaviour on a truncated message
// matters: macOS installs every descriptor it received even when the buffer
// did not fit them.
const oobSize = 4096

// Receive makes the one recvmsg for Send's byte on uc, at most until
// deadline, and returns the socket it carried. It is the only place in the
// repository where a descriptor is taken (a testlint rule keeps it so), and
// every descriptor it takes is accounted for: it refuses, closing all of
// them, a truncated message, anything but exactly one descriptor, and a
// socket that is not a connected TCP socket. uc is left open for the
// caller to acknowledge on and close.
func Receive(uc net.Conn, deadline time.Time) (net.Conn, error) {
	u, ok := Unix(uc)
	if !ok {
		return nil, ErrUnsupported
	}
	rc, err := u.SyscallConn()
	if err != nil {
		return nil, err
	}
	if err := u.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	defer func() { _ = u.SetReadDeadline(time.Time{}) }()
	var b [1]byte
	oob := make([]byte, oobSize)
	var n, oobn, flags int
	var rerr error
	if err := rc.Read(func(fd uintptr) bool {
		n, oobn, flags, rerr = recvmsg(int(fd), b[:], oob)
		return rerr != syscall.EAGAIN // false: the poller waits for the socket
	}); err != nil {
		rerr = err
	}
	fds := scanRights(oob[:max(min(oobn, len(oob)), 0)])
	switch {
	case rerr != nil:
		closeAll(fds)
		return nil, fmt.Errorf("handover: %w", rerr)
	case n == 0 && len(fds) == 0:
		return nil, fmt.Errorf("handover: %w", io.EOF)
	case flags&syscall.MSG_CTRUNC != 0:
		closeAll(fds)
		return nil, errors.New("handover: more than one descriptor, or other control data")
	case n != 1 || b[0] != sockByte:
		closeAll(fds)
		return nil, errors.New("handover: not the byte that carries the socket")
	case len(fds) != 1:
		closeAll(fds)
		return nil, fmt.Errorf("handover: %d descriptors, want 1", len(fds))
	}
	f := os.NewFile(uintptr(fds[0]), "handover")
	nc, err := net.FileConn(f)
	_ = f.Close()
	if err != nil {
		return nil, fmt.Errorf("handover: %w", err)
	}
	if _, ok := socketOf(nc); !ok {
		_ = nc.Close()
		return nil, errors.New("handover: not a TCP socket")
	}
	if nc.RemoteAddr() == nil {
		_ = nc.Close()
		return nil, errors.New("handover: the socket is not connected")
	}
	r, ok := newReceived(nc)
	if !ok {
		_ = nc.Close()
		return nil, errors.New("handover: not a TCP socket")
	}
	return r, nil
}

// scanRights is every descriptor number in oob, the control data a recvmsg
// returned. It walks the headers itself and trusts none of them: a header
// is read only if the bytes of it are in oob, and its data is cut at the end
// of oob however long the header claims it is (macOS leaves the full length
// in a truncated message, which syscall.ParseSocketControlMessage rejects
// whole). Whatever it cannot make sense of ends the walk; every descriptor
// found before that is still returned, so the caller can close it.
func scanRights(oob []byte) []int {
	var fds []int
	hdrLen := uint64(syscall.CmsgLen(0))
	for off := 0; len(oob)-off >= syscall.SizeofCmsghdr; {
		var h syscall.Cmsghdr
		copy(unsafe.Slice((*byte)(unsafe.Pointer(&h)), syscall.SizeofCmsghdr), oob[off:])
		claimed := uint64(h.Len)
		if claimed < hdrLen {
			break
		}
		remaining := uint64(len(oob) - off)
		end := min(claimed, remaining)
		if end < hdrLen {
			break // CmsgLen(0) can exceed the header's size (alignment): no room for data
		}
		if h.Level == syscall.SOL_SOCKET && h.Type == syscall.SCM_RIGHTS {
			data := oob[off+int(hdrLen) : off+int(end)]
			for len(data) >= 4 {
				fds = append(fds, int(int32(binary.NativeEndian.Uint32(data))))
				data = data[4:]
			}
		}
		if claimed > remaining {
			break
		}
		next := uint64(off) + uint64(syscall.CmsgSpace(int(claimed-hdrLen)))
		if next > uint64(len(oob)) {
			break
		}
		off = int(next)
	}
	return fds
}

func closeAll(fds []int) {
	for _, fd := range fds {
		_ = syscall.Close(fd)
	}
}

// shutdown shuts c's socket down both ways. The socket's open file
// description may be shared with a copy the sender kept, so closing one
// descriptor alone does not end the connection; this does. It does nothing
// to a connection that is not a socket of its own. A socket that was aborted
// (own.Conn.Interrupt sets SO_LINGER on with a time of zero) is left alone: a FIN now would
// be read by the far side as a goodbye. (On Linux the abort resets at once, with
// connect to AF_UNSPEC, even while the plugin's copy is open; elsewhere it is
// the last close of the open file description that resets the connection.)
func shutdown(c net.Conn) {
	rc, ok := socketOf(c)
	if !ok {
		return
	}
	_ = rc.Control(func(fd uintptr) {
		if l, err := unix.GetsockoptLinger(int(fd), unix.SOL_SOCKET, unix.SO_LINGER); err == nil && l.Onoff != 0 && l.Linger == 0 {
			return
		}
		_ = syscall.Shutdown(int(fd), syscall.SHUT_RDWR)
	})
}
