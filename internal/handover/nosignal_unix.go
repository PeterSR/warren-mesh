//go:build dragonfly || freebsd || linux || netbsd || openbsd

package handover

import "syscall"

// msgNoSignal keeps a send on a closed connection from raising SIGPIPE.
const msgNoSignal = syscall.MSG_NOSIGNAL
