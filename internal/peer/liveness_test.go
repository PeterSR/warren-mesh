package peer

import (
	"context"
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

// tcpPair makes the two ends of a loopback TCP connection, so that own's
// shutdown path runs as it does on a real link (net.Pipe ends through
// deadlines instead, and hides how a closed pipe reads).
func tcpPair() (net.Conn, net.Conn) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	type accepted struct {
		c   net.Conn
		err error
	}
	ch := make(chan accepted, 1)
	go func() {
		c, err := ln.Accept()
		ch <- accepted{c, err}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		panic(err)
	}
	a := <-ch
	if a.err != nil {
		panic(a.err)
	}
	return client, a.c
}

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
	near, far := tcpPair()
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

// liveNodes makes two joined, listening nodes on real sockets that probe a
// quiet peer every 50 ms and give up on an answer after (a scaled, capped) 4 s.
func liveNodes(t *testing.T) (h *harness, a, b *testNode) {
	t.Helper()
	// The answer timeout is scaled for slow machines, but capped so that the
	// loss of the first session of the two-session tests (the per-link ones)
	// is found, and its pull slot freed, before the idle second session's
	// pipe is closed by the far server's fixed 10 s wait for a first request.
	return liveNodesWith(t, h2c.Pings{Send: 50 * time.Millisecond, Timeout: min(testwait.Scale(4*time.Second), 6*time.Second)})
}

// liveNodesWith is liveNodes with the nodes' ping timing given.
func liveNodesWith(t *testing.T, p h2c.Pings) (h *harness, a, b *testNode) {
	t.Helper()
	h = newHarness(t)
	h.pipe = tcpPair
	a = h.node("alpha", false, store.Options{})
	b = h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	must(t, a.n.SetPolicy(true, false))
	must(t, b.n.SetPolicy(true, false))
	a.n.pings, b.n.pings = p, p
	return h, a, b
}

// settle waits until both nodes have heard data on both pipes of their session
// over the link named via: a pipe that never carried data is never judged
// lost, so the peer must not go silent before every pipe has heard from it.
func settle(t *testing.T, via string, a, b *testNode) {
	t.Helper()
	seen := func(n *testNode) int {
		n.n.mu.Lock()
		defer n.n.mu.Unlock()
		return n.n.seenVia[via]
	}
	testwait.For(t, "both pipes of the session over "+via+" to have carried data at both nodes", func() bool { return seen(a) >= 2 && seen(b) >= 2 })
}

// takeStreams makes n's stream handler accept and pass on every stream.
func takeStreams(n *Node) chan *own.Conn {
	taken := make(chan *own.Conn, 4)
	n.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c *own.Conn) {
		if err := AcceptStream(c); err != nil {
			_ = c.Close()
			return
		}
		taken <- c
	})
	return taken
}

// carries checks that a write on out arrives at in.
func carries(t *testing.T, out, in *own.Conn, what string) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := out.Write([]byte("x"))
		done <- err
	}()
	buf := make([]byte, 1)
	if _, err := io.ReadFull(in, buf); err != nil {
		t.Fatalf("read %s: %v", what, err)
	}
	if err := <-done; err != nil {
		t.Fatalf("write %s: %v", what, err)
	}
}

func up(t *testing.T, c *own.Conn, what string) {
	t.Helper()
	select {
	case <-c.Done():
		t.Fatalf("%s ended", what)
	default:
	}
}

// A stream with no traffic of its own outlives many ping rounds, and when its
// peer goes silent (nothing closes) both ends are interrupted once the
// session's ping goes unanswered.
func TestIdleStreamSurvivesAndASilentPeerEndsIt(t *testing.T) {
	h, a, b := liveNodes(t)
	taken := takeStreams(b.n)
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

	// The session's pings are the only traffic: wait for many rounds of them.
	before := l.carried.Load()
	testwait.For(t, "many idle ping rounds to pass over the link", func() bool { return l.carried.Load() > before+2000 })
	up(t, out, "the idle stream while its peer was alive")
	up(t, in, "the idle stream at the far node while its peer was alive")
	carries(t, out, in, "on an idle stream")

	settle(t, "", a, b)
	l.hole.Store(true)
	testwait.Closed(t, out.Done(), "the dialling end to be interrupted when the peer went silent")
	testwait.Closed(t, in.Done(), "the answering end to be interrupted when the peer went silent")
}

// The far node closing its sessions on purpose (a guard, a failed sync) is not
// a lost peer: the streams with it stay up and carry data.
func TestFarSideSessionCloseLeavesStreamsUp(t *testing.T) {
	h, a, b := liveNodes(t)
	taken := takeStreams(b.n)
	a.connect(b)
	out, err := a.n.OpenStream(a.ctx, h, b.name, b.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "beta's handler to take the stream")
	defer in.Close()

	b.n.CloseSessions(a.fp(), time.Duration(1<<62))
	// A session that is gone is not yet judged: wait for both its pipes.
	testwait.For(t, "alpha to judge both pipes of its session with beta", func() bool { return a.n.judged.Load() >= 2 })
	// The loss is decided before a pipe counts as judged, so no stream was
	// woken for good if this is zero.
	if n := a.n.lostFired.Load() + b.n.lostFired.Load(); n != 0 {
		t.Fatalf("%d stream channels were closed as lost after the far node closed a session on purpose", n)
	}
	up(t, out, "alpha's stream after the far node closed a session")
	up(t, in, "beta's stream after it closed a session")
	carries(t, out, in, "after the far side closed a session")
}

// Streams are reset per link: a session lost on one link leaves the streams
// on another, and the loss of that one then ends them.
func TestALostLinkResetsOnlyItsStreams(t *testing.T) {
	h, a, b := liveNodes(t)
	takeStreams(b.n)
	taken := takeStreams(a.n)
	l1, l2 := &holeLink{h: h}, &holeLink{h: h}
	defer l1.release()
	defer l2.release()
	ctx1, ctx2 := WithVia(a.ctx, "L1"), WithVia(b.ctx, "L2")
	s1, err := a.n.Connect(ctx1, l1, b.name, b.fp()) // alpha dials beta over L1
	must(t, err)
	defer s1.Close()
	s2, err := b.n.Connect(ctx2, l2, a.name, a.fp()) // beta dials alpha over L2
	must(t, err)
	defer s2.Close()
	out, err := b.n.OpenStream(ctx2, l2, a.name, a.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "alpha's handler to take the stream")
	defer in.Close()

	settle(t, "L1", a, b)
	l1.hole.Store(true)
	testwait.For(t, "both pipes of both sessions over L1 to be judged", func() bool { return a.n.judged.Load() >= 2 && b.n.judged.Load() >= 2 })
	if n := a.n.lostFired.Load() + b.n.lostFired.Load(); n != 0 {
		t.Fatalf("%d stream channels were closed as lost, but the stream's link was up", n)
	}
	up(t, out, "beta's stream over L2 after L1 was lost")
	up(t, in, "alpha's stream over L2 after L1 was lost")
	carries(t, out, in, "over L2 after L1 was lost")

	settle(t, "L2", a, b)
	l2.hole.Store(true)
	testwait.Closed(t, out.Done(), "beta's end to be interrupted when L2 went silent")
	testwait.Closed(t, in.Done(), "alpha's end to be interrupted when L2 went silent")
}

// A stream on a link that has no session (the dial fell back to it) is reset
// when the member's session over another link is lost: nothing else would.
func TestALostSessionResetsStreamsOnLinksWithNone(t *testing.T) {
	h, a, b := liveNodes(t)
	taken := takeStreams(b.n)
	l1, l3 := &holeLink{h: h}, &holeLink{h: h}
	defer l1.release()
	defer l3.release()
	s, err := a.n.Connect(WithVia(a.ctx, "L1"), l1, b.name, b.fp())
	must(t, err)
	defer s.Close()
	out, err := a.n.OpenStream(WithVia(a.ctx, "L3"), l3, b.name, b.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "beta's handler to take the stream")
	defer in.Close()

	settle(t, "L1", a, b)
	l1.hole.Store(true)
	testwait.Closed(t, out.Done(), "alpha's end to be interrupted when the only session was lost")
	testwait.Closed(t, in.Done(), "beta's end to be interrupted when the only session was lost")
}

// A member that is alive on another link keeps the streams on a link that has
// no session: only when it has no session left anywhere are those reset.
func TestAStreamOnALinkWithoutASessionStaysWhileTheMemberIsAliveElsewhere(t *testing.T) {
	h, a, b := liveNodes(t)
	taken := takeStreams(b.n)
	l1, l2, l3 := &holeLink{h: h}, &holeLink{h: h}, &holeLink{h: h}
	defer l1.release()
	defer l2.release()
	defer l3.release()
	s1, err := a.n.Connect(WithVia(a.ctx, "L1"), l1, b.name, b.fp())
	must(t, err)
	defer s1.Close()
	s2, err := b.n.Connect(WithVia(b.ctx, "L2"), l2, a.name, a.fp())
	must(t, err)
	defer s2.Close()
	out, err := a.n.OpenStream(WithVia(a.ctx, "L3"), l3, b.name, b.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "beta's handler to take the stream")
	defer in.Close()

	settle(t, "L1", a, b)
	l1.hole.Store(true)
	testwait.For(t, "both pipes of both sessions over L1 to be judged", func() bool { return a.n.judged.Load() >= 2 && b.n.judged.Load() >= 2 })
	if n := a.n.lostFired.Load() + b.n.lostFired.Load(); n != 0 {
		t.Fatalf("%d stream channels were closed as lost, but the member is alive over L2", n)
	}
	carries(t, out, in, "over L3 after L1 was lost")
	up(t, out, "alpha's stream over L3 after L1 was lost")

	settle(t, "L2", a, b)
	l2.hole.Store(true)
	testwait.Closed(t, out.Done(), "alpha's end to be interrupted once no session was left")
	testwait.Closed(t, in.Done(), "beta's end to be interrupted once no session was left")
}

// A pair can end up with two sessions on one link (both sides redial at once).
// Only one of them pulls, so the other never sends a request and the far
// server closes its idle pipe after 10 s. That says nothing about the link:
// the streams on it stay.
func TestAnIdleSecondSessionIsNotALostLink(t *testing.T) {
	h, a, b := liveNodesWith(t, sessionPings)
	taken := takeStreams(b.n)
	l := &holeLink{h: h}
	defer l.release()
	ctx := func(n *testNode) context.Context { return WithVia(n.ctx, "L") }
	s1, err := a.n.Connect(ctx(a), l, b.name, b.fp()) // alpha dials beta
	must(t, err)
	defer s1.Close()
	s2, err := b.n.Connect(ctx(b), l, a.name, a.fp()) // beta dials alpha, on the same link
	must(t, err)
	defer s2.Close()
	out, err := a.n.OpenStream(ctx(a), l, b.name, b.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "beta's handler to take the stream")
	defer in.Close()

	// The idle session's two pipes are closed by the far server's 10 s wait
	// and judged at each node.
	testwait.For(t, "the idle session's pipes to be judged at both nodes", func() bool { return a.n.judged.Load() >= 2 && b.n.judged.Load() >= 2 })
	if n := a.n.lostFired.Load() + b.n.lostFired.Load(); n != 0 {
		t.Fatalf("%d stream channels were closed as lost, but nothing was wrong with the link", n)
	}
	carries(t, out, in, "after the idle session was closed")
	up(t, out, "alpha's stream after the idle session was closed")
	up(t, in, "beta's stream after the idle session was closed")
}
