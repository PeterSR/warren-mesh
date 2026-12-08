//go:build darwin

package handover

import "syscall"

// msgNoSignal is zero here: macOS has no such flag. Go's runtime already
// turns SIGPIPE into EPIPE for a write on any descriptor but 1 and 2.
const msgNoSignal = 0

// msgSendNoWait is what makes one send non-blocking whatever the
// description's flags are. XNU's sosend honours MSG_DONTWAIT only when it
// takes the send buffer's lock; the wait for room in the buffer
// (sosendcheck) looks at the socket's O_NONBLOCK state and at MSG_NBIO, and
// ignores MSG_DONTWAIT, so with O_NONBLOCK cleared a send into a full buffer
// would sleep in the kernel past any deadline. MSG_NBIO (0x20000, "FIONBIO
// mode", kernel private and so absent from the Go and C headers) is the
// per-call equivalent that sosendcheck does check, and sendmsg passes the
// caller's flags through to it unmasked.
const msgSendNoWait = syscall.MSG_DONTWAIT | 0x20000
