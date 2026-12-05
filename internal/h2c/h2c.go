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

	"github.com/warren-mesh/warren-mesh/internal/httpx"
	"github.com/warren-mesh/warren-mesh/internal/own"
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

// ServeConn serves h on one connection until it closes or ctx ends. It takes
// c over: c is closed by the time it returns, so no request is served after
// that. A c that is already an *own.Conn is used as it is.
func ServeConn(ctx context.Context, c net.Conn, h http.Handler) error {
	oc, ok := c.(*own.Conn)
	if !ok {
		oc = own.Wrap(c) // own:ok ServeConn consumes the connection it is given, as documented
	}
	srv := &http.Server{Handler: h, Protocols: protocols(), HTTP2: config()}
	return httpx.ServeOne(ctx, srv, oc)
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
