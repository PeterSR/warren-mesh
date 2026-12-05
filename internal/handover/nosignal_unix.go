//go:build dragonfly || freebsd || linux || netbsd || openbsd

package handover

import "syscall"

// msgNoSignal keeps a send on a closed connection from raising SIGPIPE.
const msgNoSignal = syscall.MSG_NOSIGNAL

// msgSendNoWait makes one send non-blocking whatever the description's flags
// are: these systems honour MSG_DONTWAIT on the whole call.
const msgSendNoWait = syscall.MSG_DONTWAIT
