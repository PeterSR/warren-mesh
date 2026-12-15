package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/h2c"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// holeLink dials through h and relays every channel, until hole is set: then
// both directions are read and dropped, as when a network goes silent
// without closing anything.
type holeLink struct {
	h       *harness
	hole    atomic.Bool
	carried atomic.Int64 // bytes relayed while the link was up

	mu   sync.Mutex
	held []io.Closer // ends kept open while the hole is on
}

// release closes what the hole kept open.
func (l *holeLink) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.held {
		_ = c.Close()
	}
	l.held = nil
}

func (l *holeLink) Dial(ctx context.Context, address string) (*own.Conn, error) {
	inner, err := l.h.Dial(ctx, address)
	if err != nil {
		return nil, err
	}
	near, far := net.Pipe()
	var once sync.Once
	// Once the hole is on nothing a node does reaches the other as a close: a
	// close at one end is held back, so each side finds out by its own pings.
	end := func(fromInner bool) {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.hole.Load() {
				if fromInner {
					l.held = append(l.held, near, far)
				} else {
					_ = near.Close()
					_ = far.Close()
				}
				l.held = append(l.held, inner)
				return
			}
			_ = near.Close()
			_ = far.Close()
			_ = inner.Close()
		})
	}
	relay := func(dst io.Writer, src io.Reader, fromInner bool) {
		defer end(fromInner)
		buf := make([]byte, 32<<10)
		for {
			n, err := src.Read(buf)
			if n > 0 && !l.hole.Load() {
				l.carried.Add(int64(n))
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}
	go relay(inner, far, false)
	go relay(far, inner, true)
	return own.Wrap(near), nil
}

// A stream with no traffic of its own outlives many ping rounds, and when its
// peer goes silent (nothing closes) both ends are interrupted, with the error
// a reader sees, once the session's ping goes unanswered.
func TestIdleStreamSurvivesAndASilentPeerEndsIt(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	must(t, a.n.SetPolicy(true, false))
	must(t, b.n.SetPolicy(true, false))
	fast := h2c.Pings{Send: 20 * time.Millisecond, Timeout: time.Second}
	a.n.pings, b.n.pings = fast, fast
	taken := make(chan *own.Conn, 1)
	b.n.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c *own.Conn) {
		if err := AcceptStream(c); err != nil {
			_ = c.Close()
			return
		}
		taken <- c
	})
	l := &holeLink{h: h}
	defer l.release()
	s, err := a.n.Connect(a.ctx, l, b.name, b.fp())
	must(t, err)
	defer s.Close()
	out, err := a.n.OpenStream(a.ctx, l, b.name, b.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "beta's handler to take the stream")
	defer in.Close()

	// The session's pings are the only traffic: wait for many rounds of them,
	// and the stream is still up and carries data.
	before := l.carried.Load()
	testwait.For(t, "many idle ping rounds to pass over the link", func() bool { return l.carried.Load() > before+4000 })
	select {
	case <-out.Done():
		t.Fatal("the idle stream ended while its peer was alive")
	case <-in.Done():
		t.Fatal("the idle stream ended at the far node while its peer was alive")
	default:
	}
	done := make(chan error, 1)
	go func() {
		_, err := out.Write([]byte("x"))
		done <- err
	}()
	buf := make([]byte, 1)
	if _, err := io.ReadFull(in, buf); err != nil {
		t.Fatalf("read on an idle stream: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("write on an idle stream: %v", err)
	}

	l.hole.Store(true)
	testwait.Closed(t, out.Done(), "the dialling end to be interrupted when the peer went silent")
	testwait.Closed(t, in.Done(), "the answering end to be interrupted when the peer went silent")
	if _, err := out.Read(buf); !errors.Is(err, own.ErrInterrupted) {
		t.Fatalf("Read on the cut stream = %v, want own.ErrInterrupted", err)
	}
}

// The far node closing its sessions on purpose (a guard, a failed sync) is not
// a lost peer: the streams with it stay up and carry data.
func TestFarSideSessionCloseLeavesStreamsUp(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	must(t, a.n.SetPolicy(true, false))
	must(t, b.n.SetPolicy(true, false))
	taken := make(chan *own.Conn, 1)
	b.n.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c *own.Conn) {
		if err := AcceptStream(c); err != nil {
			_ = c.Close()
			return
		}
		taken <- c
	})
	a.connect(b)
	out, err := a.n.OpenStream(a.ctx, h, b.name, b.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "beta's handler to take the stream")
	defer in.Close()

	b.n.CloseSessions(a.fp(), time.Duration(1<<62))
	// The session is removed after its loss was judged, so once it is gone
	// the streams have had their chance to be reset.
	testwait.For(t, "alpha to drop its session with beta", func() bool { return !a.hasSession(b.fp(), false) && !a.hasSession(b.fp(), true) })
	select {
	case <-out.Done():
		t.Fatal("alpha's stream was reset by the far node closing a session")
	case <-in.Done():
		t.Fatal("beta's stream was reset by its own session close")
	default:
	}
	done := make(chan error, 1)
	go func() {
		_, err := out.Write([]byte("x"))
		done <- err
	}()
	buf := make([]byte, 1)
	if _, err := io.ReadFull(in, buf); err != nil {
		t.Fatalf("read after the far side closed a session: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("write after the far side closed a session: %v", err)
	}
}
