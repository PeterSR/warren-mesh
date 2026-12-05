package own

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
)

type countingCW struct {
	net.Conn
	calls atomic.Int32
}

func (c *countingCW) CloseWrite() error { c.calls.Add(1); return nil }

// After an Interrupt or a Close, CloseWrite refuses without touching the
// layer: a TLS CloseWrite would take the write deadline over from the
// Interrupt and could wait on a peer that does not read.
func TestCloseWriteAfterAnInterruptOrCloseRefusesWithoutTouchingTheLayer(t *testing.T) {
	for _, name := range []string{"Interrupt", "Close"} {
		t.Run(name, func(t *testing.T) {
			a, b := net.Pipe()
			defer b.Close()
			v := &countingCW{Conn: a}
			c := Wrap(v)
			if name == "Interrupt" {
				c.Interrupt()
			} else {
				_ = c.Close()
			}
			if err := c.CloseWrite(); !errors.Is(err, ErrInterrupted) {
				t.Fatalf("CloseWrite = %v, want ErrInterrupted", err)
			}
			if n := v.calls.Load(); n != 0 {
				t.Fatalf("the layer's CloseWrite was called %d times", n)
			}
			_ = c.Close()
		})
	}
}
