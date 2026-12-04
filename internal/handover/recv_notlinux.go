//go:build unix && !linux

package handover

import "syscall"

// recvmsg is one non-blocking recvmsg on fd. There is no MSG_CMSG_CLOEXEC
// here (macOS), and setting close-on-exec after the call returns leaves a
// window in which a process started by fork and exec inherits the
// descriptor. syscall.ForkLock is what a starting process holds for writing
// across that, so holding it for reading across the recvmsg and the
// close-on-exec calls closes the window. It is never held across a wait:
// the call does not block, and a would-block is returned as EAGAIN for the
// caller's poller to wait on.
func recvmsg(fd int, b, oob []byte) (n, oobn, flags int, err error) {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	for {
		n, oobn, flags, _, err = syscall.Recvmsg(fd, b, oob, syscall.MSG_DONTWAIT)
		if err != syscall.EINTR {
			break
		}
	}
	for _, d := range scanRights(oob[:max(min(oobn, len(oob)), 0)]) {
		syscall.CloseOnExec(d)
	}
	return
}
