//go:build !unix

package own

import (
	"net"
	"syscall"
)

// rawOf is nil here: Interrupt wakes I/O with a deadline in the past.
func rawOf(net.Conn) syscall.RawConn { return nil }

func shutdown(syscall.RawConn, bool, bool, bool, func(int) bool) (done, wakeWriters bool) {
	return false, false
}

func sendQueueEmpty(int) bool { return false }
