package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// StreamProtocol is the upgrade a stream open switches to: a raw byte pipe
// between two services.
const StreamProtocol = "warren-stream"

// StreamHandler takes a stream channel an active member opened to this node.
// It owns c and answers with AcceptStream or RefuseStream.
type StreamHandler func(ctx context.Context, key string, req *http.Request, c *own.Conn)

// SetStreamHandler sets who takes stream opens (the service layer).
func (n *Node) SetStreamHandler(h StreamHandler) {
	n.mu.Lock()
	n.streams = h
	n.mu.Unlock()
}

// SetHandler adds the host's endpoints to every peer session (the service
// directory). The handler is called only for an active session's key.
func (n *Node) SetHandler(h func(key string) http.Handler) {
	n.mu.Lock()
	n.extra = h
	n.mu.Unlock()
}

// PeersUp lists the keys this node can call over a parent or reverse pipe.
func (n *Node) PeersUp() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for id, s := range n.sessions {
		if s.client != nil && !slices.Contains(out, id.key) {
			out = append(out, id.key)
		}
	}
	slices.Sort(out)
	return out
}

// Identify learns which key answers on a route. It proves nothing about
// membership: Connect and OpenStream check that.
func (n *Node) Identify(ctx context.Context, link Link, address string) (string, error) {
	c, err := link.Dial(ctx, address)
	if err != nil {
		return "", err
	}
	defer c.CloseUnlessKept()
	var key string
	err = c.Step(ctx, handshakeTimeout, func() error {
		var err error
		key, err = handshake(c, n.key, false)
		return err
	})
	return key, err
}

// AcceptStream writes the 101 that turns a stream channel into the stream. c
// is the connection the stream handler was given.
func AcceptStream(c *own.Conn) error {
	return c.Step(context.Background(), handshakeTimeout, func() error {
		_, err := c.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + StreamProtocol + "\r\n\r\n"))
		return err
	})
}

// RefuseStream answers a stream channel with an error. It does not close it:
// the handler's deferred CloseUnlessKept does.
func RefuseStream(c *own.Conn, status int, code, detail string) {
	_ = c.Step(context.Background(), handshakeTimeout, func() error {
		return refuse(c, status, code, errors.New(detail))
	})
}

// guard interrupts a stream when its peer stops being an active member or
// is not the incarnation inc, the one membership was checked against, and
// stops watching when the stream ends (c.Done). It frees nothing: the
// stream's owner closes c, and an interrupted stream ends the owner's pipe.
// It also interrupts when lost closes: a session with the peer ended on its
// own, which is how a dead peer or a broken link is found (see SessionPings),
// since an idle stream carries no traffic of its own to find it with.
// It reports false, with c interrupted, if the node cannot run it any more.
func (n *Node) guard(ctx context.Context, key string, inc uint64, c *own.Conn, inbound bool, lost <-chan struct{}) bool {
	if !n.spawn(func() {
		for {
			current, _, allowed, changed := n.engine.Channel(key)
			if inbound && n.refreshPolicy() != nil {
				c.Interrupt()
				return
			}
			n.mu.Lock()
			listen, settings := n.listen, n.changed
			n.mu.Unlock()
			if !allowed || inc != current || (inbound && !listen) {
				c.Interrupt()
				return
			}
			select {
			case <-c.Done():
				return
			case <-changed:
			case <-settings:
			case <-lost:
				c.Interrupt()
				return
			case <-ctx.Done():
				c.Interrupt()
				return
			}
		}
	}) {
		c.Interrupt()
		return false
	}
	return true
}

// answerStream answers a stream open. The returned function hands the
// connection to the stream handler, which owns it from then on (it is kept
// there, after the step that read the request has ended).
func (n *Node) answerStream(ctx context.Context, c *own.Conn, key string, o openRequest, req *http.Request) func() {
	// The incarnation Authorize decided under: it may be the one Authorize
	// itself moved to, by learning a member not known here yet.
	inc, err := n.engine.AuthorizeAt(key, o.Mesh, unwrapEnvelopes(o.Chain))
	if err != nil {
		_ = refuse(c, http.StatusForbidden, "not-member", err)
		return nil
	}
	lost := n.lostChan(key)
	n.mu.Lock()
	h := n.streams
	n.mu.Unlock()
	if h == nil {
		_ = refuse(c, http.StatusNotFound, "no-target", errors.New("no services here"))
		return nil
	}
	return func() {
		n.guard(ctx, key, inc, c, true, lost)
		handed := c.Keep()
		if !n.spawn(func() { h(ctx, key, req, handed) }) {
			_ = handed.Close() // still ours: nobody took it
		}
	}
}

// RouteError is a stream open that failed on the way to the member, before
// the open was sent: the link could not dial the address, the handshake
// failed, or another key answered. Nothing reached the member's services, so
// another route to it may be tried.
type RouteError struct{ Err error }

func (e *RouteError) Error() string { return e.Err.Error() }
func (e *RouteError) Unwrap() error { return e.Err }

// OpenStream opens a new channel to an active member on a direct route and
// sends a stream open carrying hdr. On 101 the connection is the stream.
// Failures the other node reported come back as *upgrade.Error, and failures
// before the open was sent as *RouteError.
func (n *Node) OpenStream(ctx context.Context, link Link, address, expected string, hdr http.Header) (*own.Conn, error) {
	mesh, chain, err := n.engine.Proof(n.engine.Self())
	if err != nil {
		return nil, err
	}
	inc, _, allowed, _ := n.engine.Channel(expected) // the incarnation the stream is guarded against
	if !allowed {
		return nil, receive.ErrNotMember
	}
	lost := n.lostChan(expected)
	c, err := dial(ctx, link, address, expected, n.key)
	if err != nil {
		return nil, &RouteError{Err: err}
	}
	defer c.CloseUnlessKept()
	body, err := json.Marshal(openRequest{Purpose: "stream", Mesh: mesh, Chain: wrapEnvelopes(chain)})
	if err != nil || len(body) > openBytes {
		return nil, receive.ErrProof
	}
	req, _ := http.NewRequest(http.MethodPost, "http://warren"+openPath, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header[k] = v
	}
	// The other end may wait for its service: the open has 60 s, or ctx's
	// deadline if that is sooner. Cancelling ctx aborts the wait.
	if err := c.Step(ctx, 60*time.Second, func() error {
		_, err := upgrade.Dial(c, req, StreamProtocol)
		return err
	}); err != nil {
		return nil, err
	}
	if !n.guard(context.Background(), expected, inc, c, false, lost) {
		return nil, errors.New("peer: the node is shutting down") // the deferred CloseUnlessKept closes c
	}
	return c.Keep(), nil
}
