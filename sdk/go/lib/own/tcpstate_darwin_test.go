//go:build darwin

package own

import (
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

// TCP states of tcp_fsm.h. Not run anywhere in this repository's Linux
// checks: the macOS job runs it.
const (
	tcpClose     = 0 // TCPS_CLOSED: the connection was reset or is gone
	tcpFinWait1  = 6 // our FIN is out and not yet acknowledged
	tcpFinWait2  = 9 // our FIN was acknowledged
	tcpCloseWait = 5 // TCPS_CLOSE_WAIT: the peer's FIN arrived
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
		info, err := unix.GetsockoptTCPConnectionInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_CONNECTION_INFO)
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

// kernelQueue says whether a loopback pair can hold unread data in the
// sender's queue. On macOS it cannot: whatever the send buffer holds moves a
// moment later to the far side's receive buffer, which keeps growing, so
// "queued" is a state that the suites say through the seam of the owntest
// build, and not one that the kernel keeps.
const kernelQueue = false

// fillQueue writes to c until the kernel takes no more, the far side never
// reading, and returns what it took.
func fillQueue(t testing.TB, c *Conn) int { return fillOnce(c) }

// resetsAfterFIN says whether a reset that follows a shutdown of the write side is
// seen by the far side as a reset. On macOS (CI) the far side was left with the
// FIN and no reset when the abort came right behind the half close.
const resetsAfterFIN = false

// acked reports whether everything written to c has been acknowledged
// (SO_NWRITE counts the unsent and the unacknowledged bytes). It is not
// sendQueueEmpty, which also wants the FIN of a half close acknowledged.
func acked(c *Conn) bool {
	empty := false
	_ = c.s.rc.Control(func(fd uintptr) {
		n, err := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_NWRITE)
		empty = err == nil && n == 0
	})
	return empty
}
