// Package handover passes a connected socket from one process to another
// over a unix socket they already talk on. A link plugin uses it to give
// Warren the TCP connection it dialed or accepted, so it does not have to
// copy every byte between that connection and Warren for as long as the
// channel lasts.
//
// Either side may not support it (an older plugin or Warren, a platform
// without unix sockets, a link whose connections are not sockets): the
// HTTP exchange that opens a channel carries Header, and the socket moves
// only once both sides have said so in it. Without that they carry on as
// before, copying.
//
// After a confirmed HTTP exchange the unix connection carries exactly this
// and nothing else, so a descriptor can arrive at one point only:
//
//  1. The receiver writes one byte, the ask (WriteAsk), once it has parsed
//     the HTTP message and holds nothing buffered past it.
//  2. The sender, which writes nothing after its HTTP message until it
//     reads the ask (ReadAsk), answers with one byte that carries one
//     descriptor (Send).
//  3. The receiver makes one recvmsg for that byte (Receive), refuses the
//     socket if it is not exactly one connected TCP socket, and writes
//     one byte, the acknowledgement (WriteAck).
//  4. The sender keeps its own copy of the socket until it reads the
//     acknowledgement (ReadAck) or the connection ends, then closes the unix
//     connection and after it its copy: once the copy is gone (on macOS that
//     can lose the data of a socket in flight), no acknowledgement can arrive
//     for it any more. The receiver closes the unix connection too.
//
// Every other read on the unix connection is a plain read, and a plain read
// must never keep a descriptor. Linux's kernel closes a descriptor attached
// to what a plain read consumes. macOS and the other BSDs install it in the
// reader's table instead, so there every unix connection Warren accepts or
// dials is read through Guard, which closes whatever arrives (fsutil.ListenUnix
// and fsutil.DialUnix apply it). Receive alone reads around Guard, on the
// connection Unix gives back.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package handover

import (
	"errors"
	"fmt"
	"io"
)

// Header asks for, offers or confirms a hand over, with the value Value.
const (
	Header = "X-Warren-Hand-Over"
	Value  = "fd"
)

// The one byte of each step on the unix connection.
const (
	askByte  = 'A'
	sockByte = 'S'
	ackByte  = 'K'
)

// ErrUnsupported is Send's and Receive's answer on a platform, or for a
// connection, that cannot hand a socket over.
var ErrUnsupported = errors.New("handover: not supported here")

// WriteAsk writes the ask: the receiver is ready for the socket.
func WriteAsk(w io.Writer) error { return writeByte(w, askByte) }

// WriteAck writes the acknowledgement: the receiver holds the socket.
func WriteAck(w io.Writer) error { return writeByte(w, ackByte) }

// ReadAsk reads the ask. Read through whatever reader holds the bytes
// after the HTTP message, a bufio.Reader included.
func ReadAsk(r io.Reader) error { return readByte(r, askByte, "ask") }

// ReadAck reads the acknowledgement.
func ReadAck(r io.Reader) error { return readByte(r, ackByte, "acknowledgement") }

func writeByte(w io.Writer, b byte) error {
	_, err := w.Write([]byte{b})
	return err
}

func readByte(r io.Reader, want byte, what string) error {
	var b [1]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return err
	}
	if b[0] != want {
		return fmt.Errorf("handover: %q is not the %s", b[0], what)
	}
	return nil
}
