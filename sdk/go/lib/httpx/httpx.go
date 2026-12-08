// Package httpx serves HTTP until a context ends, on a listener or on one
// connection, with one shutdown path. The caller builds the http.Server, so
// every field (ConnContext, ConnState, Protocols) stays available; httpx
// owns its lifetime.
//
// The two functions fill what the caller left zero: ReadHeaderTimeout
// becomes 10 s, and BaseContext makes every request's context a child of
// ctx.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package httpx

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
)

// DefaultReadHeaderTimeout is what a server gets that sets none.
const DefaultReadHeaderTimeout = 10 * time.Second

func prepare(ctx context.Context, srv *http.Server) {
	if srv.ReadHeaderTimeout == 0 {
		srv.ReadHeaderTimeout = DefaultReadHeaderTimeout
	}
	if srv.BaseContext == nil {
		srv.BaseContext = func(net.Listener) context.Context { return ctx }
	}
}

// end turns what Serve returned into the answer: a server that was
// closed, by ctx or by its owner, is a normal end. A listener that closed
// itself is one only if one is expected (the one connection's).
func end(err error, listenerEnds bool) error {
	if errors.Is(err, http.ErrServerClosed) || listenerEnds && errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// Serve runs srv on ln until ctx ends or ln fails. It returns nil when ctx
// ended or srv was closed. ln is closed when it returns, also when ctx had
// ended before Serve began.
func Serve(ctx context.Context, srv *http.Server, ln net.Listener) error {
	prepare(ctx, srv)
	finish := joined.AfterFunc(ctx, func() { _ = srv.Close() })
	err := srv.Serve(ln)
	_ = srv.Close()
	// The closer ctx started may still be running: return only when it has
	// finished, so whoever waits for Serve has waited for all of it.
	finish()
	return end(err, ctx.Err() != nil)
}

// ServeOne serves srv on c alone and returns when c is closed (by the
// client, the server, or an error) or ctx ends. It takes c over: c is closed
// by the time it returns, also when the server stopped before accepting it,
// so a caller that still holds a handle passes c.Keep().
//
// The server sees c itself, not a copy, so a handler that hijacks the
// connection holds the *own.Conn, and closing that ends ServeOne as well.
func ServeOne(ctx context.Context, srv *http.Server, c *own.Conn) error {
	prepare(ctx, srv)
	l := newOneListener(c)
	defer func() { _ = c.Close() }() // the server may have closed it already: Close is idempotent
	// The hook is the listener's context.CancelFunc, not a closure of this
	// package: it runs on whichever goroutine closes c, which can be
	// net/http's, and only context frames are left there.
	c.OnClose(l.cancel)
	finish := joined.AfterFunc(ctx, func() { _ = srv.Close() })
	err := srv.Serve(l)
	// Serve returns as soon as the listener ends, which on ctx is before
	// srv.Close has reached the connection itself: close the server again
	// here, which is safe to repeat and returns once the connection is closed.
	_ = srv.Close()
	// And wait for the closer ctx started, as Serve does. That is all it
	// waits for: when the client closes first, net/http's own goroutine closes
	// c, and the hooks the caller put on c run there, which ServeOne does not
	// wait for (a second Close of c returns at once). A caller that must know
	// they have finished waits for them itself.
	finish()
	return end(err, true)
}

// oneListener hands out one connection, then blocks until closed. Its
// close is a context.CancelFunc, so that it can be handed to a connection's
// close hook.
type oneListener struct {
	ch     chan net.Conn
	ctx    context.Context
	cancel context.CancelFunc
	addr   net.Addr
}

func newOneListener(c *own.Conn) *oneListener {
	l := &oneListener{ch: make(chan net.Conn, 1), addr: c.LocalAddr()}
	l.ctx, l.cancel = context.WithCancel(context.Background())
	l.ch <- c
	return l
}

func (l *oneListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.ctx.Done():
		return nil, net.ErrClosed
	}
}

func (l *oneListener) Close() error {
	l.cancel()
	return nil
}

func (l *oneListener) Addr() net.Addr { return l.addr }
