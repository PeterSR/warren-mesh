package client_test

import (
	"io"
	"net"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/own"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/client"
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
