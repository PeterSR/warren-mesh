package h2c

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// lateClose is a connection whose Close is slow to get going, as when the
// goroutine closing it is descheduled on a loaded machine.
type lateClose struct{ net.Conn }

func (c lateClose) Close() error {
	time.Sleep(20 * time.Millisecond) // testwait:ok stands in for a descheduled closer, nothing to wait on
	return c.Conn.Close()
}

// A client kept across a broken connection must fail its next request at
// once. It used to wait for the request's own context, so a long poll on a
// peer session that closed between two polls hung until its timeout.
//
// The server end closes late on purpose: ServeConn used to return once its
// listener closed, before the connection itself was closed, and the next
// request was then still served.
func TestConnClientFailsOnceTheConnectionIsGone(t *testing.T) {
	clientEnd, serverEnd := net.Pipe()
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- ServeConn(ctx, own.Wrap(lateClose{serverEnd}), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
	}()
	hc := ConnClient(own.Wrap(clientEnd))
	get := func() error {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://warren/", nil)
		resp, err := hc.Do(req)
		if err == nil {
			resp.Body.Close()
		}
		return err
	}
	if err := get(); err != nil {
		t.Fatalf("first request: %v", err)
	}
	stop()
	testwait.Recv(t, served, "the server to end")
	done := make(chan error, 1)
	go func() { done <- get() }()
	if err, _ := testwait.Recv(t, done, "a request on the closed connection to fail"); err == nil {
		t.Fatal("request on a closed connection succeeded")
	}
}

// gone closes when the connection closes, whoever closes it: the owner, which
// is asserted at once, or the transport, once the far end has gone.
func TestConnClientGoneClosesWithTheConnection(t *testing.T) {
	t.Run("the owner closes it", func(t *testing.T) {
		a, b := net.Pipe()
		t.Cleanup(func() { b.Close() })
		c := own.Wrap(a)
		_, gone := ConnClientGone(c)
		select {
		case <-gone:
			t.Fatal("gone closed before the connection did")
		default:
		}
		_ = c.Close()
		select {
		case <-gone:
		default:
			t.Fatal("gone was not closed by the owner's Close")
		}
	})
	t.Run("the transport closes it", func(t *testing.T) {
		a, b := net.Pipe()
		c := own.Wrap(a)
		hc, gone := ConnClientGone(c)
		go func() { // the far end answers nothing and goes
			_ = b.Close()
		}()
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://warren/", nil)
		if resp, err := hc.Do(req); err == nil {
			resp.Body.Close()
			t.Fatal("a request on a connection whose far end is gone succeeded")
		}
		testwait.Closed(t, gone, "gone to close once the transport lets the connection go")
		select {
		case <-c.Done():
		default:
			t.Fatal("the connection is still open")
		}
	})
}
