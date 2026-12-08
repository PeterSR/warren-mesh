//go:build darwin

package own

import "golang.org/x/sys/unix"

// resetNow resets the connection at once (SO_LINGER is zero, so the
// disconnect sends an RST) even while another descriptor of the same open
// file description is open. It reports false when disconnectx fails, and
// the caller falls back.
func resetNow(fd int) bool {
	// sae_associd_t and sae_connid_t both "any" are 0.
	//lint:ignore SA1019 x/sys has no wrapper for disconnectx, and its syscall number is marked deprecated for Go's own use only
	_, _, errno := unix.Syscall(unix.SYS_DISCONNECTX, uintptr(fd), 0, 0)
	return errno == 0
}

// TCP states of tcp_fsm.h in which no FIN of ours is waiting to be acknowledged.
const (
	tcpsEstablished = 4 // no FIN was sent: a TLS CloseWrite sends close_notify and no FIN
	tcpsFinWait2    = 9
	tcpsTimeWait    = 10
)

// sendQueueEmpty reports whether everything written to fd, and the FIN of a
// half close if there was one, has been sent and acknowledged. SO_NWRITE counts
// the unsent and unacknowledged bytes but not the FIN, so an RST could overtake
// a FIN that the far side has not acknowledged, and the connection state says
// whether it has: FIN_WAIT_2 (or TIME_WAIT, when the far side closed too), or
// ESTABLISHED when the half close was a layer's own (TLS close_notify) and sent
// no FIN. It is only asked of a socket whose CloseWrite returned nil. The side
// that closes second goes LAST_ACK and then CLOSED, never TIME_WAIT, so for it
// this errs on the safe side (graceful) until the state is CLOSED, which the
// check does not accept either. It is exercised by halfclosed_test and the half
// close order suite, which the macOS job of CI runs.
func sendQueueEmpty(fd int) bool {
	n, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_NWRITE)
	if err != nil || n != 0 {
		return false
	}
	info, err := unix.GetsockoptTCPConnectionInfo(fd, unix.IPPROTO_TCP, unix.TCP_CONNECTION_INFO)
	return err == nil && (info.State == tcpsEstablished || info.State == tcpsFinWait2 || info.State == tcpsTimeWait)
}
