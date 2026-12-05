//go:build linux

package own

import (
	"unsafe"

	"golang.org/x/sys/unix"
)

// resetNow resets the connection at once, even while another descriptor of
// the same open file description (a plugin's copy of a handed over socket) is
// open, which would keep an abort by SO_LINGER 0 waiting for the last close:
// connect to AF_UNSPEC disconnects the socket, and the TCP stack sends the RST.
func resetNow(fd int) bool {
	var sa [16]byte // a sockaddr with family AF_UNSPEC (0)
	_, _, errno := unix.Syscall(unix.SYS_CONNECT, uintptr(fd), uintptr(unsafe.Pointer(&sa[0])), uintptr(len(sa)))
	return errno == 0
}

// sendQueueEmpty reports whether everything written to fd has been sent and
// acknowledged, so that a reset drops nothing this side wrote.
func sendQueueEmpty(fd int) bool {
	n, err := unix.IoctlGetInt(fd, unix.SIOCOUTQ)
	return err == nil && n == 0
}
