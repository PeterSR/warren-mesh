package h2c

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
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
		served <- ServeConn(ctx, lateClose{serverEnd}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
	}()
	hc := ConnClient(clientEnd)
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
