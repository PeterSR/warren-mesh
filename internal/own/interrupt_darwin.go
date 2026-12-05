//go:build darwin

package own

import "golang.org/x/sys/unix"

// resetNow resets the connection at once (SO_LINGER is zero, so the
// disconnect sends an RST) even while another descriptor of the same open
// file description is open. It reports false when disconnectx fails, and
// the caller falls back.
func resetNow(fd int) bool {
	// sae_associd_t and sae_connid_t both "any" are 0.
	_, _, errno := unix.Syscall(unix.SYS_DISCONNECTX, uintptr(fd), 0, 0)
	return errno == 0
}

// sendQueueEmpty reports whether everything written to fd has been sent and
// acknowledged (SO_NWRITE counts the unsent and unacknowledged bytes).
func sendQueueEmpty(fd int) bool {
	n, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_NWRITE)
	return err == nil && n == 0
}
