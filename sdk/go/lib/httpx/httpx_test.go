package httpx

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/conntest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
}

// get sends one request on c and reads its answer.
func get(t *testing.T, c net.Conn) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "http://warren/", nil)
	if err := req.Write(c); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(c), req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp
}

func TestServeEndsWhenCtxEndsAndClosesTheListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	srv := &http.Server{Handler: okHandler()}
	go func() { served <- Serve(ctx, srv, ln) }()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if resp := get(t, c); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if srv.ReadHeaderTimeout != DefaultReadHeaderTimeout {
		t.Errorf("ReadHeaderTimeout = %v, want the default", srv.ReadHeaderTimeout)
	}
	cancel()
	if err, _ := testwait.Recv(t, served, "Serve to end"); err != nil {
		t.Fatalf("Serve after ctx ended = %v, want nil", err)
	}
	if _, err := ln.Accept(); err == nil {
		t.Fatal("the listener is still open")
	}
}

func TestServeWithACtxThatEndedFirstClosesTheListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Serve(ctx, &http.Server{Handler: okHandler()}, ln); err != nil {
		t.Fatalf("Serve = %v, want nil", err)
	}
	if _, err := ln.Accept(); err == nil {
		t.Fatal("the listener is still open")
	}
}

func TestServeReturnsAListenerFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- Serve(context.Background(), &http.Server{Handler: okHandler()}, ln) }()
	_ = ln.Close() // the listener fails on its own, not through the server
	if err, _ := testwait.Recv(t, served, "Serve to end"); err == nil {
		t.Fatal("Serve hid the failure of its listener")
	}
}

func TestServeOneWithACtxThatEndedFirstStillClosesTheConnection(t *testing.T) {
	mine, far := conntest.SocketPair(t)
	c := own.Wrap(mine)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ServeOne(ctx, &http.Server{Handler: okHandler()}, c); err != nil {
		t.Fatalf("ServeOne = %v, want nil", err)
	}
	testwait.Closed(t, c.Done(), "the connection to be closed")
	_, err := far.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("the far end still sees an open connection")
	}
}

func TestServeOneEndsWhenTheClientCloses(t *testing.T) {
	mine, far := conntest.SocketPair(t)
	c := own.Wrap(mine)
	served := make(chan error, 1)
	go func() { served <- ServeOne(context.Background(), &http.Server{Handler: okHandler()}, c) }()
	if resp := get(t, far); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status %d", resp.StatusCode)
	}
	_ = far.Close()
	if err, _ := testwait.Recv(t, served, "ServeOne to end"); err != nil {
		t.Fatalf("ServeOne = %v, want nil", err)
	}
	testwait.Closed(t, c.Done(), "the connection to be closed")
}

func TestServeOneEndsWhenTheServerClosesTheConnection(t *testing.T) {
	mine, far := conntest.SocketPair(t)
	c := own.Wrap(mine)
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusNoContent)
	})
	served := make(chan error, 1)
	go func() { served <- ServeOne(context.Background(), &http.Server{Handler: h}, c) }()
	get(t, far)
	if err, _ := testwait.Recv(t, served, "ServeOne to end"); err != nil {
		t.Fatalf("ServeOne = %v, want nil", err)
	}
}

func TestServeOneEndsWhenCtxEndsInTheMiddleOfARequest(t *testing.T) {
	mine, far := conntest.SocketPair(t)
	c := own.Wrap(mine)
	inside := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(inside)
		<-r.Context().Done() // a long request: it ends with the server
	})
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- ServeOne(ctx, &http.Server{Handler: h}, c) }()
	req, _ := http.NewRequest(http.MethodGet, "http://warren/", nil)
	if err := req.Write(far); err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, inside, "the request to arrive")
	cancel()
	if err, _ := testwait.Recv(t, served, "ServeOne to end"); err != nil {
		t.Fatalf("ServeOne = %v, want nil", err)
	}
	testwait.Closed(t, c.Done(), "the connection to be closed")
}

// A handler that hijacks the connection holds the *own.Conn itself, and its
// closing ends ServeOne.
func TestServeOneHijackedConnectionIsTheOwnConn(t *testing.T) {
	mine, far := conntest.SocketPair(t)
	c := own.Wrap(mine)
	hijacked := make(chan net.Conn, 1)
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hc, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		hijacked <- hc
	})
	served := make(chan error, 1)
	go func() { served <- ServeOne(context.Background(), &http.Server{Handler: h}, c) }()
	req, _ := http.NewRequest(http.MethodGet, "http://warren/", nil)
	if err := req.Write(far); err != nil {
		t.Fatal(err)
	}
	hc, _ := testwait.Recv(t, hijacked, "the hijack")
	oc, ok := hc.(*own.Conn)
	if !ok {
		t.Fatalf("hijacked a %T, want the *own.Conn", hc)
	}
	_ = oc.Close()
	if err, _ := testwait.Recv(t, served, "ServeOne to end"); err != nil && !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("ServeOne = %v", err)
	}
}
