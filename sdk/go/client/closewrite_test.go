package client_test

import (
	"errors"
	"io"
	"net"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// CloseWrite closes a stream that cannot half-close (its connection is not a
// socket), so a caller that says "done writing" never keeps it open; one that
// can half-close keeps reading.
func TestCloseWriteClosesAStreamThatCannotHalfClose(t *testing.T) {
	for name, wrap := range map[string]func(*own.Conn) net.Conn{
		"the connection":   func(c *own.Conn) net.Conn { return c },
		"a Stream over it": func(c *own.Conn) net.Conn { return &client.Stream{Conn: c} },
	} {
		t.Run(name, func(t *testing.T) {
			a, b := net.Pipe()
			t.Cleanup(func() { b.Close() })
			oc := own.Wrap(a)
			if err := client.CloseWrite(wrap(oc)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-oc.Done():
			default:
				t.Fatal("CloseWrite left the connection open")
			}
			if _, err := io.ReadAll(b); err != nil {
				t.Fatalf("the far side did not see the end: %v", err)
			}
		})
	}
}

func TestCloseWriteKeepsTheStreamReadable(t *testing.T) {
	mine, far := conntest.SocketPair(t)
	oc := own.Wrap(mine)
	if err := client.CloseWrite(&client.Stream{Conn: oc}); err != nil {
		t.Fatal(err)
	}
	if got := conntestRead(t, far); got != "" {
		t.Fatalf("far side read %q after the half close", got)
	}
	if _, err := far.Write([]byte("still here")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, len("still here"))
	if _, err := io.ReadFull(oc, b); err != nil || string(b) != "still here" {
		t.Fatalf("read %q, %v", b, err)
	}
	select {
	case <-oc.Done():
		t.Fatal("a half close closed the connection")
	default:
	}
}

func conntestRead(t *testing.T, c net.Conn) string {
	t.Helper()
	done := make(chan []byte, 1)
	go func() { b, _ := io.ReadAll(c); done <- b }()
	b, _ := testwait.Recv(t, done, "the far side to see the half close")
	return string(b)
}

// failingHalfClose is a connection whose half close fails with err.
type failingHalfClose struct {
	net.Conn
	err    error
	closed bool
}

func (c *failingHalfClose) CloseWrite() error { return c.err }
func (c *failingHalfClose) Close() error      { c.closed = true; return c.Conn.Close() }

// A half close that fails for any reason but "unsupported" is the caller's to
// see: the error comes back and the connection stays open.
func TestCloseWriteReturnsAnotherErrorAndLeavesTheConnOpen(t *testing.T) {
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })
	boom := errors.New("boom")
	c := &failingHalfClose{Conn: a, err: boom}
	if err := client.CloseWrite(c); !errors.Is(err, boom) {
		t.Fatalf("CloseWrite returned %v, want the half close's own error", err)
	}
	if c.closed {
		t.Fatal("a failed half close closed the connection")
	}
	// An unsupported one is closed, as a connection with no half close is.
	d := &failingHalfClose{Conn: a, err: errors.ErrUnsupported}
	if err := client.CloseWrite(d); err != nil {
		t.Fatalf("CloseWrite of an unsupported half close returned %v", err)
	}
	if !d.closed {
		t.Fatal("an unsupported half close left the connection open")
	}
}
