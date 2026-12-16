// Package h2c serves and speaks HTTP/2 with prior knowledge (no TLS, no
// Upgrade) over connections Warren already holds: a unix socket a plugin
// registered on, or a channel to another node after its TLS handshake.
//
// This package is shared by Warren and the SDK and is outside the SDK's compatibility promise; it may change in any release.
package h2c

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/httpx"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
)

// MaxStreams is the concurrent stream limit on every h2c connection.
const MaxStreams = 256

// Pings sets when an idle connection is probed: Send is how long nothing may
// arrive before a ping goes out, Timeout how long its answer may take. A
// connection whose peer is dead ends within Send+Timeout. A zero Send turns
// pings off and a zero Timeout means 15 s.
type Pings struct{ Send, Timeout time.Duration }

// DefaultPings suits the plugin sockets and the SDK.
func DefaultPings() Pings { return Pings{Send: 30 * time.Second, Timeout: 15 * time.Second} }

func config(p Pings) *http.HTTP2Config {
	return &http.HTTP2Config{MaxConcurrentStreams: MaxStreams, StrictMaxConcurrentRequests: true, SendPingTimeout: p.Send, PingTimeout: p.Timeout}
}

func protocols() *http.Protocols {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	return &p
}

// ServeConn serves h on one connection until it closes or ctx ends. It takes
// c over: c is closed by the time it returns, so no request is served after
// that.
func ServeConn(ctx context.Context, c *own.Conn, h http.Handler) error {
	return ServeConnPings(ctx, c, h, DefaultPings())
}

// ServeConnPings is ServeConn with its own ping timing.
func ServeConnPings(ctx context.Context, c *own.Conn, h http.Handler, p Pings) error {
	srv := &http.Server{Handler: h, Protocols: protocols(), HTTP2: config(p)}
	return httpx.ServeOne(ctx, srv, c)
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
	return clientPings(dial, DefaultPings())
}

func clientPings(dial func(ctx context.Context) (net.Conn, error), p Pings) *http.Client {
	tr := &http.Transport{
		Protocols: protocols(),
		HTTP2:     config(p),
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
func ConnClient(c *own.Conn) *http.Client {
	client, _ := ConnClientGone(c)
	return client
}

// ConnClientGone is ConnClient that also returns a channel closed once the
// connection is closed: by the transport (it broke, a ping went unanswered, or
// the other end closed it) or by c's owner. The holder of a channel built on
// the connection closes it there, as the client can never serve another
// request.
//
// The client does not take c over: it hands the transport c itself, so the
// transport and c's owner close the same connection, and gone closes (from an
// OnClose hook) whichever of them does it first. c must not be moved with
// Keep after this call: the transport's Close would then be refused, close
// nothing, and gone would not fire from the transport.
func ConnClientGone(c *own.Conn) (*http.Client, <-chan struct{}) {
	return ConnClientPings(c, DefaultPings())
}

// ConnClientPings is ConnClientGone with its own ping timing.
func ConnClientPings(c *own.Conn, p Pings) (*http.Client, <-chan struct{}) {
	ch := make(chan net.Conn, 1)
	gone := make(chan struct{})
	c.OnClose(func() { close(gone) })
	ch <- c
	return clientPings(func(ctx context.Context) (net.Conn, error) {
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
	}, p), gone
}
