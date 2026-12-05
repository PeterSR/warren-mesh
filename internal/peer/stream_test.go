package peer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/conntest"
	"github.com/warren-mesh/warren-mesh/internal/own"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

// A member whose membership ends loses its streams, in both directions: the
// stream it opened to this node and the one this node opened to it are each
// interrupted by their guard, and Read and Write on this node's ends fail with
// own.ErrInterrupted, not a stream end. The guard frees nothing: the stream's
// owner closes it.
func TestRevokedMembersStreamsAreInterruptedInBothDirections(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	must(t, a.n.SetPolicy(true, false))
	must(t, b.n.SetPolicy(true, false))
	taken := make(chan *own.Conn, 2)
	handler := func(_ context.Context, _ string, _ *http.Request, c net.Conn) {
		if err := AcceptStream(c); err != nil {
			_ = c.Close()
			return
		}
		taken <- c.(*own.Conn)
	}
	a.n.SetStreamHandler(handler)
	b.n.SetStreamHandler(handler)

	// b opens to a: a's guard is the inbound one, b's end the outbound.
	out, err := b.n.OpenStream(b.ctx, h, a.name, a.fp(), nil)
	must(t, err)
	in, _ := testwait.Recv(t, taken, "a's handler to take the stream")
	defer out.Close()
	defer in.Close()
	// a opens to b: now a's end is the outbound one.
	out2, err := a.n.OpenStream(a.ctx, h, b.name, b.fp(), nil)
	must(t, err)
	in2, _ := testwait.Recv(t, taken, "b's handler to take the stream")
	defer out2.Close()
	defer in2.Close()

	// The guard frees nothing: no end's close hooks run on the interrupt.
	var freed atomic.Int32
	for _, c := range []net.Conn{in, out2} {
		c.(*own.Conn).OnClose(func() { freed.Add(1) })
	}

	a.publish(memberFact(a.fp(), b.fp(), b.name), true)

	// The ends a holds (the inbound one and the outbound one) are interrupted.
	// Bounded: a guard that frees the end instead leaves these calls blocked.
	failed := make(chan string, 1)
	go func() {
		for name, c := range map[string]net.Conn{"inbound": in, "outbound": out2} {
			if _, err := c.Read(make([]byte, 1)); !errors.Is(err, own.ErrInterrupted) {
				failed <- fmt.Sprintf("%s Read = %v, want own.ErrInterrupted", name, err)
				return
			}
			if _, err := c.Write([]byte("x")); !errors.Is(err, own.ErrInterrupted) {
				failed <- fmt.Sprintf("%s Write = %v, want own.ErrInterrupted", name, err)
				return
			}
		}
		failed <- ""
	}()
	if msg, _ := testwait.Recv(t, failed, "the interrupted ends to fail their Read and Write"); msg != "" {
		t.Fatal(msg)
	}
	if n := freed.Load(); n != 0 {
		t.Fatalf("%d close hooks ran on the interrupt: the guard freed a stream", n)
	}
}

// A stream is only as good as the incarnation its membership was checked
// against: a guard given an older one interrupts at once.
func TestGuardInterruptsAStreamOfAnotherIncarnation(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	inc, _, _, _ := a.e.Channel(b.fp())
	mine, far := conntest.SocketPair(t)
	defer far.Close()
	c := own.Wrap(mine)
	defer c.Close()
	a.n.guard(a.ctx, b.fp(), inc+2, c, false)
	testwait.Closed(t, c.Done(), "the guard to interrupt a stream of another incarnation")
}

// A member this node has not learned yet, admitted by another member, opens a
// stream to it: Authorize stores the member's chain, which moves its
// incarnation. The stream is guarded against the incarnation Authorize
// decided under, so it lives.
func TestAStreamFromAMemberLearnedByTheOpenIsNotInterrupted(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	g := h.node("gamma", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	g.join(b)
	if a.e.State().Members.Active(g.fp()) {
		t.Fatal("alpha already knows gamma: the test does not cover a member learned by the open")
	}
	must(t, a.n.SetPolicy(true, false))
	taken := make(chan *own.Conn, 1)
	a.n.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c net.Conn) {
		if err := AcceptStream(c); err != nil {
			_ = c.Close()
			return
		}
		taken <- c.(*own.Conn)
	})
	out, err := g.n.OpenStream(g.ctx, h, a.name, a.fp(), nil)
	must(t, err)
	defer out.Close()
	in, _ := testwait.Recv(t, taken, "alpha's handler to take the stream")
	defer in.Close()
	if !a.e.State().Members.Active(g.fp()) {
		t.Fatal("alpha did not learn gamma from the open")
	}
	// Alpha's end is alive: it reads what gamma sends.
	go func() { _, _ = out.Write([]byte("x")) }() // a pipe write waits for the read
	buf := make([]byte, 1)
	if _, err := io.ReadFull(in, buf); err != nil {
		t.Fatalf("alpha's end of the stream: %v", err)
	}
	select {
	case <-in.Done():
		t.Fatal("the guard interrupted a legitimate stream")
	default:
	}
}
