//go:build linux

package handover

import "syscall"

// recvmsg is one non-blocking recvmsg on fd. Linux makes every descriptor it
// installs close-on-exec as it installs it (MSG_CMSG_CLOEXEC), so no process
// started meanwhile can inherit one. A would-block is returned as EAGAIN.
func recvmsg(fd int, b, oob []byte) (n, oobn, flags int, err error) {
	for {
		n, oobn, flags, _, err = syscall.Recvmsg(fd, b, oob, syscall.MSG_DONTWAIT|syscall.MSG_CMSG_CLOEXEC)
		if err != syscall.EINTR {
			return
		}
	}
}
