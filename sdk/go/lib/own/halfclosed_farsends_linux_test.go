//go:build linux

package own

import (
	"errors"
	"io"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A CloseWrite that returned nil with data still queued promises that data, as
// long as the far side does not send on once the connection was interrupted or
// closed: data arriving on a socket that was shut down makes the kernel reset
// it, which drops the queue. What the far side must then see is that reset, never
// a clean end that cuts the data short.
func TestFarSideThatSendsOnAfterAnAbortSeesAResetNotATruncation(t *testing.T) {
	for _, how := range []string{"Interrupt", "Close with unread input"} {
		t.Run(how, func(t *testing.T) {
			a, far := tcpPair(t)
			t.Cleanup(func() { far.Close() })
			c := Wrap(a)
			defer c.Close()
			written := fillQueue(t, c)
			if err := c.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			if how == "Interrupt" {
				c.Interrupt()
			} else {
				// The far side sends first, so that the Close finds input unread.
				if _, err := far.Write([]byte("x")); err != nil {
					t.Fatal(err)
				}
				testwait.For(t, "the byte to arrive", func() bool { return unreadInput(t, c) > 0 })
				_ = c.Close()
			}
			if how == "Interrupt" {
				// It keeps sending: the socket cannot take it.
				_, _ = far.Write([]byte("more"))
			}
			_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on a read that ends with the connection
			got, err := io.ReadAll(far)
			if err == nil {
				t.Fatalf("the far side read %d of %d bytes and then a clean end: a truncation that looks complete", len(got), written)
			}
			if !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("the far side read %d of %d bytes and then %v, want a reset", len(got), written, err)
			}
		})
	}
}

func unreadInput(t testing.TB, c *Conn) int {
	n := 0
	_ = c.s.rc.Control(func(fd uintptr) {
		v, err := unix.IoctlGetInt(int(fd), unix.TIOCINQ)
		if err == nil {
			n = v
		}
	})
	return n
}
