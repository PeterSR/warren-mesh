package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/own"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

// StreamProtocol is the upgrade a stream open switches to: a raw byte pipe
// between two services.
const StreamProtocol = "warren-stream"

// StreamHandler takes a stream channel an active member opened to this node.
// It owns c and answers with AcceptStream or RefuseStream.
type StreamHandler func(ctx context.Context, key string, req *http.Request, c net.Conn)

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

// AcceptStream writes the 101 that turns a stream channel into the stream.
func AcceptStream(c net.Conn) error {
	_ = c.SetWriteDeadline(time.Now().Add(handshakeTimeout))
	_, err := c.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + StreamProtocol + "\r\n\r\n"))
	_ = c.SetWriteDeadline(time.Time{})
	return err
}

// RefuseStream answers a stream channel with an error and closes it.
func RefuseStream(c net.Conn, status int, code, detail string) {
	_ = c.SetWriteDeadline(time.Now().Add(handshakeTimeout))
	_ = refuse(c, status, code, errors.New(detail))
	_ = c.Close()
}

// guarded closes a stream when its peer stops being an active member, and
// stops watching when the stream is closed.
type guarded struct {
	net.Conn
	once sync.Once
	done chan struct{}
}

func (g *guarded) Close() error {
	g.once.Do(func() { close(g.done) })
	return g.Conn.Close()
}

func (g *guarded) CloseWrite() error { return upgrade.CloseWrite(g.Conn) }

func (n *Node) guard(ctx context.Context, key string, c net.Conn, inbound bool) net.Conn {
	g := &guarded{Conn: c, done: make(chan struct{})}
	inc, _, _, _ := n.engine.Channel(key)
	if !n.spawn(func() {
		for {
			current, _, allowed, changed := n.engine.Channel(key)
			if inbound && n.refreshPolicy() != nil {
				_ = g.Close()
				return
			}
			n.mu.Lock()
			listen, settings := n.listen, n.changed
			n.mu.Unlock()
			if !allowed || inc != current || (inbound && !listen) {
				_ = g.Close()
				return
			}
			select {
			case <-g.done:
				return
			case <-changed:
			case <-settings:
			case <-ctx.Done():
				_ = g.Close()
				return
			}
		}
	}) {
		_ = g.Close()
	}
	return g
}

// answerStream answers a stream open. The returned function hands the
// connection to the stream handler, which owns it from then on (it is kept
// there, after the step that read the request has ended).
func (n *Node) answerStream(ctx context.Context, c *own.Conn, key string, o openRequest, req *http.Request) func() {
	if err := n.engine.Authorize(key, o.Mesh, unwrapEnvelopes(o.Chain)); err != nil {
		_ = refuse(c, http.StatusForbidden, "not-member", err)
		return nil
	}
	n.mu.Lock()
	h := n.streams
	n.mu.Unlock()
	if h == nil {
		_ = refuse(c, http.StatusNotFound, "no-target", errors.New("no services here"))
		return nil
	}
	return func() {
		g := n.guard(ctx, key, c.Keep(), true)
		if !n.spawn(func() { h(ctx, key, req, g) }) {
			_ = g.Close()
		}
	}
}

// OpenStream opens a new channel to an active member on a direct route and
// sends a stream open carrying hdr. On 101 the connection is the stream.
// Failures the other node reported come back as *upgrade.Error.
func (n *Node) OpenStream(ctx context.Context, link Link, address, expected string, hdr http.Header) (net.Conn, error) {
	mesh, chain, err := n.engine.Proof(n.engine.Self())
	if err != nil {
		return nil, err
	}
	if _, _, allowed, _ := n.engine.Channel(expected); !allowed {
		return nil, receive.ErrNotMember
	}
	c, err := dial(ctx, link, address, expected, n.key)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(openRequest{Purpose: "stream", Mesh: mesh, Chain: wrapEnvelopes(chain)})
	if err != nil || len(body) > openBytes {
		_ = c.Close()
		return nil, receive.ErrProof
	}
	req, _ := http.NewRequest(http.MethodPost, "http://warren"+openPath, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header[k] = v
	}
	// The other end may wait for its service: the caller's deadline wins,
	// without one the open has 60 s. Cancelling ctx aborts the wait.
	deadline := time.Now().Add(60 * time.Second)
	if d, ok := ctx.Deadline(); ok {
		deadline = d
	}
	_ = c.SetDeadline(deadline)
	// Cancel by closing: the connection is not reused, and a close ends the
	// open at once rather than at the deadline.
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	sc, _, err := upgrade.Dial(c, req, StreamProtocol)
	if !stop() && err == nil {
		_ = sc.Close()
		return nil, ctx.Err()
	}
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	_ = c.SetDeadline(time.Time{})
	return n.guard(context.Background(), expected, sc, false), nil
}
