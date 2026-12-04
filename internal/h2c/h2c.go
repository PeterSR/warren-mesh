// Package h2c serves and speaks HTTP/2 with prior knowledge (no TLS, no
// Upgrade) over connections Warren already holds: a unix socket a plugin
// registered on, or a channel to another node after its TLS handshake.
package h2c

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// MaxStreams is the concurrent stream limit on every h2c connection.
const MaxStreams = 256

func config() *http.HTTP2Config {
	return &http.HTTP2Config{MaxConcurrentStreams: MaxStreams, StrictMaxConcurrentRequests: true, SendPingTimeout: 30 * time.Second, PingTimeout: 15 * time.Second}
}

func protocols() *http.Protocols {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	return &p
}

// ServeConn serves h on one connection until it closes or ctx ends. The
// connection is closed by the time it returns, so no request is served
// after that.
//
// Serve returns as soon as the listener closes, which on ctx is before
// srv.Close has reached the connection itself. The closing goroutine may
// not have got there yet, so ServeConn closes the server again itself:
// Close is safe to repeat and only returns once the connection is closed.
func ServeConn(ctx context.Context, c net.Conn, h http.Handler) error {
	srv := &http.Server{Handler: h, Protocols: protocols(), HTTP2: config(), ReadHeaderTimeout: 10 * time.Second}
	l := newOneConn(c)
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	err := srv.Serve(l)
	_ = srv.Close()
	if errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// dialError marks a failure to get a connection at all: nothing was sent.
type dialError struct{ err error }

func (e *dialError) Error() string { return e.err.Error() }
func (e *dialError) Unwrap() error { return e.err }

// IsDialError reports whether err means no connection could be had, so the
// request was not sent.
func IsDialError(err error) bool {
	var de *dialError
	return errors.As(err, &de)
}

// Client is an HTTP/2 client over the connections dial makes. It keeps one
// open while idle.
func Client(dial func(ctx context.Context) (net.Conn, error)) *http.Client {
	tr := &http.Transport{
		Protocols: protocols(),
		HTTP2:     config(),
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			c, err := dial(ctx)
			if err != nil {
				return nil, &dialError{err}
			}
			return c, nil
		},
	}
	return &http.Client{Transport: tr}
}

// ConnClient is an HTTP/2 client over exactly one existing connection. The
// first request takes the connection; a request that starts before that one
// has it waits for it (the transport hands it the pooled connection). Once
// the connection is gone, requests fail with a dial error at once.
//
// The gone arm of the dial is load-bearing, not a twin of ctx. The transport
// dials on a context detached from the request's (since Go 1.23) and cancels
// it only from CloseIdleConnections, so without gone a request on a dead
// connection waited out its own deadline (a directory long poll hung for its
// 45 s timeout) and its dial goroutine then blocked for good, one leaked
// goroutine per dial.
func ConnClient(c net.Conn) *http.Client {
	client, _ := ConnClientGone(c)
	return client
}

// ConnClientGone is ConnClient that also returns a channel closed once the
// transport has closed the connection: it broke, a ping went unanswered, or
// the other end closed it. The holder of a channel built on the connection
// closes it there, as the client can never serve another request.
func ConnClientGone(c net.Conn) (*http.Client, <-chan struct{}) {
	ch := make(chan net.Conn, 1)
	gone := make(chan struct{})
	ch <- &goneConn{Conn: c, gone: gone}
	return Client(func(ctx context.Context) (net.Conn, error) {
		select {
		case c := <-ch:
			return c, nil
		default:
		}
		select {
		case <-ctx.Done():
		case <-gone:
		}
		return nil, errors.New("h2c: connection already used")
	}), gone
}

// goneConn closes gone when the transport closes its connection, which it
// does once the connection breaks or the other end closes it.
type goneConn struct {
	net.Conn
	gone chan struct{}
	once sync.Once
}

func (c *goneConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { close(c.gone) })
	return err
}

// oneConn is a listener that hands out one connection, then blocks until
// closed.
type oneConn struct {
	ch   chan net.Conn
	done chan struct{}
	once sync.Once
	addr net.Addr
}

func newOneConn(c net.Conn) *oneConn {
	o := &oneConn{ch: make(chan net.Conn, 1), done: make(chan struct{}), addr: c.LocalAddr()}
	o.ch <- c
	return o
}

func (o *oneConn) Accept() (net.Conn, error) {
	select {
	case c := <-o.ch:
		return &closeNotify{Conn: c, o: o}, nil
	case <-o.done:
		return nil, net.ErrClosed
	}
}

func (o *oneConn) Close() error {
	o.once.Do(func() { close(o.done) })
	return nil
}

func (o *oneConn) Addr() net.Addr { return o.addr }

// closeNotify ends the listener when its one connection closes, so ServeConn
// returns.
type closeNotify struct {
	net.Conn
	o *oneConn
}

func (c *closeNotify) Close() error {
	err := c.Conn.Close()
	_ = c.o.Close()
	return err
}
