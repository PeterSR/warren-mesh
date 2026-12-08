package supervisor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
)

// Headers of the contract: the seed token on lifecycle.sock, the
// caller's launch nonce, and the session id the handshake returns.
const (
	AuthHeader    = "X-Warren-Supervisor-Token"
	LaunchHeader  = "X-Warren-Launch"
	SessionHeader = "X-Warren-Supervisor-Session"
)

// Client calls one of the contract's sockets. It sends Token, Launch and
// Session on every request; Handshake fills in Session.
type Client struct {
	http                   *http.Client
	Token, Launch, Session string
}

// NewClient dials the unix socket at the path for each connection. A
// socket served by another user is refused where the system reports the
// peer (SO_PEERCRED, LOCAL_PEERCRED): the client carries the seed token and
// trusts what it is told, so whoever swapped a socket into a shared runtime
// directory must not be the one answering.
func NewClient(socket string) *Client {
	var dial net.Dialer
	return &Client{http: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			conn, err := fsutil.DialUnix(ctx, &dial, socket)
			if err != nil {
				return nil, err
			}
			if uid, ok := peerUID(conn); ok && uid != os.Geteuid() {
				conn.Close()
				return nil, fmt.Errorf("%s is served by uid %d, not by this user (uid %d)", socket, uid, os.Geteuid())
			}
			return conn, nil
		},
		ResponseHeaderTimeout: 3 * time.Minute,
		IdleConnTimeout:       30 * time.Second,
		MaxConnsPerHost:       1,
	}}}
}

// peerUID is the uid at the other end of a connection, where the system
// reports it; tests replace it.
var peerUID = platform.ConnUID

// StatusError is Warren answering a request with a non-2xx status: the
// connection is fine, the request was refused.
type StatusError struct{ Route, Status, Body string }

func (e *StatusError) Error() string {
	return fmt.Sprintf("supervisor %s: %s: %s", e.Route, e.Status, e.Body)
}

// Close drops idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Open sends a request to Prefix+route with body as JSON (none when nil)
// and returns the response of a 2xx answer, or a *StatusError.
func (c *Client) Open(ctx context.Context, method, route string, body any) (*http.Response, error) {
	var input io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		input = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://warren"+Prefix+route, input)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(AuthHeader, c.Token)
	req.Header.Set(LaunchHeader, c.Launch)
	req.Header.Set(SessionHeader, c.Session)
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		defer res.Body.Close()
		raw, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return nil, &StatusError{Route: route, Status: res.Status, Body: string(raw)}
	}
	return res, nil
}

// Do is Open that decodes a JSON answer into result (when not nil) and
// reads the body to its end, so the connection, and the session bound to
// it, is reused.
func (c *Client) Do(ctx context.Context, method, route string, body, result any) error {
	res, err := c.Open(ctx, method, route, body)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if result != nil {
		if err := json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(result); err != nil {
			return err
		}
	}
	// The handshake belongs to the underlying connection. Drain chunked
	// replies through EOF so the transport will reuse that connection.
	_, err = io.Copy(io.Discard, res.Body)
	return err
}

// Handshake starts a session on the connection and keeps its id in
// Session; it fails unless Warren speaks Contract.
func (c *Client) Handshake(ctx context.Context, req Handshake) (Hello, error) {
	var hello Hello
	res, err := c.Open(ctx, "POST", "handshake", req)
	if err != nil {
		return hello, err
	}
	defer res.Body.Close()
	if err := json.NewDecoder(res.Body).Decode(&hello); err != nil {
		return hello, err
	}
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		return hello, err
	}
	c.Session = res.Header.Get(SessionHeader)
	if c.Session == "" || hello.Contract != Contract {
		return hello, fmt.Errorf("supervisor handshake did not establish contract %d", Contract)
	}
	return hello, nil
}

// NewConnClient uses an already connected stream, for a supervisor that
// supplies Warren's initial connection as an inherited descriptor.
func NewConnClient(conn net.Conn) *Client {
	var used atomic.Bool
	return &Client{http: &http.Client{Transport: &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			if used.Swap(true) {
				return nil, io.EOF
			}
			return conn, nil
		},
		ResponseHeaderTimeout: 15 * time.Second, MaxConnsPerHost: 1,
	}}}
}
