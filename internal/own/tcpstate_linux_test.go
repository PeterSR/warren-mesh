//go:build linux

package own

import (
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

const (
	tcpClose     = 7 // TCP_CLOSE: the connection was reset or is gone
	tcpFinWait1  = 4 // our FIN is out and not yet acknowledged
	tcpFinWait2  = 5 // our FIN was acknowledged
	tcpCloseWait = 8 // TCP_CLOSE_WAIT: the peer's FIN arrived
)

// tcpState is the TCP state of c's socket, from the kernel.
func tcpState(t *testing.T, c net.Conn) int {
	t.Helper()
	rc, err := c.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	state := -1
	if err := rc.Control(func(fd uintptr) {
		info, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		if err != nil {
			t.Error(err)
			return
		}
		state = int(info.State)
	}); err != nil {
		return -1 // the socket is closed
	}
	return state
}

// acked reports whether everything written to c has been acknowledged.
func acked(c *Conn) bool { return queueEmpty(c) }

// kernelQueue says whether a loopback pair can hold unread data in the
// sender's queue: on Linux it can.
const kernelQueue = true

// fillQueue writes to c until its send queue is full, the far side never
// reading, and returns what it took.
func fillQueue(t testing.TB, c *Conn) int {
	t.Helper()
	n := fillOnce(c)
	if acked(c) {
		t.Fatal("setup: the send queue is empty")
	}
	return n
}

// resetsAfterFIN says whether a reset that follows a shutdown of the write side is
// seen by the far side as a reset (Linux: yes).
const resetsAfterFIN = true
