package peer

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// cutConn is one end of a link that can die on this side only, as a link
// whose far end never hears of it: once cut, reads and writes fail here and
// closing it does not reach the far end.
type cutConn struct {
	net.Conn
	cut  chan struct{}
	once sync.Once
}

var errCut = errors.New("link cut")

func (c *cutConn) sever() {
	c.once.Do(func() { close(c.cut) })
	_ = c.Conn.SetDeadline(time.Unix(1, 0)) // testwait:ok wakes a pending read on the pipe
}

func (c *cutConn) isCut() bool {
	select {
	case <-c.cut:
		return true
	default:
		return false
	}
}

func (c *cutConn) Read(b []byte) (int, error) {
	if c.isCut() {
		return 0, errCut
	}
	n, err := c.Conn.Read(b)
	if c.isCut() {
		return n, errCut
	}
	return n, err
}

func (c *cutConn) Write(b []byte) (int, error) {
	if c.isCut() {
		return 0, errCut
	}
	return c.Conn.Write(b)
}

func (c *cutConn) SetDeadline(t time.Time) error {
	if c.isCut() {
		return nil
	}
	return c.Conn.SetDeadline(t)
}

func (c *cutConn) SetReadDeadline(t time.Time) error {
	if c.isCut() {
		return nil
	}
	return c.Conn.SetReadDeadline(t)
}

func (c *cutConn) Close() error {
	if c.isCut() {
		return nil
	}
	return c.Conn.Close()
}

// cutLink dials through the harness and keeps the pipes it made, in order.
type cutLink struct {
	h     *harness
	mu    sync.Mutex
	conns []*cutConn
}

func (l *cutLink) Dial(ctx context.Context, address string) (*own.Conn, error) {
	c, err := l.h.Dial(ctx, address)
	if err != nil {
		return nil, err
	}
	cc := &cutConn{Conn: c, cut: make(chan struct{})}
	l.h.t.Cleanup(func() { _ = c.Close() })
	l.mu.Lock()
	l.conns = append(l.conns, cc)
	l.mu.Unlock()
	return own.Wrap(cc), nil
}

// A session whose client pipe dies closes, even while its pull waits for
// another session's sync and its other pipe stays up. Before, nothing closed
// it: PeerClient kept handing out its dead client, so every directory poll
// to the member failed, and the dialler saw a client and did not redial.
func TestSessionClosesWhenItsClientPipeDies(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	// Beta's dial gives alpha an inbound session, whose pull takes alpha's
	// sync slot for beta and keeps it.
	_ = b.connect(a)
	testwait.For(t, "alpha syncing from beta over its inbound session", func() bool {
		a.n.mu.Lock()
		defer a.n.mu.Unlock()
		in := a.n.sessions[sessionKey{b.fp(), true}]
		return in != nil && in.client != nil && a.n.pulling[b.fp()] != nil
	})
	a.n.mu.Lock()
	inbound := a.n.sessions[sessionKey{b.fp(), true}]
	a.n.mu.Unlock()

	link := &cutLink{h: h}
	out, err := a.n.Connect(a.ctx, link, b.name, b.fp())
	must(t, err)
	t.Cleanup(out.Close)
	hc := a.n.PeerClient(b.fp())
	if hc == nil || hc != out.Client() {
		t.Fatal("PeerClient does not prefer the outbound session")
	}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://warren/v1/peer/none", nil)
	resp, err := hc.Do(req)
	must(t, err)
	resp.Body.Close()

	link.mu.Lock()
	parent := link.conns[0]
	link.mu.Unlock()
	parent.sever()
	testwait.Closed(t, out.Done(), "the session with the dead client pipe to close")
	if got := a.n.PeerClient(b.fp()); got == nil || got != inbound.Client() {
		t.Fatal("PeerClient does not fall back to the live inbound session")
	}
	select {
	case <-inbound.Done():
		t.Fatal("the healthy inbound session closed too")
	default:
	}
}

// A session refused because Wait has begun must return, not deadlock on the
// node mutex it is registered under, and must leave nothing registered.
func TestSessionRefusedAfterWaitDoesNotDeadlock(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	a.n.Wait()

	c, far := net.Pipe()
	defer far.Close()
	done := make(chan error, 1)
	go func() {
		s, err := a.n.session(a.ctx, b.fp(), false, own.Wrap(c), "")
		if err == nil {
			s.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a node that is waiting took a session")
		}
	case <-time.After(10 * time.Second): // testwait:ok bound on a deadlock, not a wait for state
		t.Fatal("session deadlocked after Wait began")
	}
	if a.hasSession(b.fp(), false) {
		t.Fatal("refused session stayed registered")
	}
}
