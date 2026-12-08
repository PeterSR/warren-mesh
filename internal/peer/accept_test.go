package peer

import (
	"net"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// An incoming channel that stays silent before or after the TLS handshake
// gives its pre-auth slot back after acceptTimeout, counted from the
// channel's start, not after handshakeTimeout for each of the handshake and
// the request as before.
func TestIdleIncomingChannelIsDroppedEarly(t *testing.T) {
	for name, handshake := range map[string]bool{"silent": false, "silent after TLS": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			a := h.node("a", false, store.Options{})
			a.n.acceptTimeout = 200 * time.Millisecond
			client, server := net.Pipe()
			defer client.Close()
			start := time.Now()
			done := make(chan struct{})
			go func() {
				defer close(done)
				a.n.Incoming(a.ctx, own.Wrap(server), "203.0.113.7:4000", nil)
			}()
			if handshake {
				if _, _, err := authenticate(a.ctx, client, key(t), false); err != nil {
					t.Fatal(err)
				}
			}
			testwait.Closed(t, done, "the idle channel to be dropped")
			if d := time.Since(start); d >= handshakeTimeout {
				t.Fatalf("an idle channel held its slot for %v", d)
			}
			if n := len(a.n.preauth); n != 0 {
				t.Fatalf("%d pre-auth slots still taken", n)
			}
		})
	}
}

// Channels that fill every pre-auth slot get the ones beyond refused at
// once, and the slots come back when they end.
func TestPreauthSlotsComeBack(t *testing.T) {
	h := newHarness(t)
	a := h.node("a", false, store.Options{})
	b := h.node("b", false, store.Options{})
	a.n.acceptTimeout = testwait.Timeout()
	must(t, a.e.Genesis(a.name))
	b.join(a)
	clients := make([]net.Conn, maxPreauth)
	for i := range clients {
		client, server := net.Pipe()
		clients[i] = client
		go a.n.Incoming(a.ctx, own.Wrap(server), "203.0.113.7:4000", nil)
	}
	testwait.For(t, "every slot taken", func() bool { return len(a.n.preauth) == maxPreauth })
	if _, err := b.n.Connect(b.ctx, h, "a", a.fp()); err == nil {
		t.Fatal("a session opened with every pre-auth slot taken")
	}
	for _, c := range clients {
		c.Close()
	}
	testwait.For(t, "the slots to come back", func() bool { return len(a.n.preauth) == 0 })
	b.connect(a)
	v := a.publish(program(a.fp(), "after-slots", "/a", 0), false)
	testwait.For(t, "an object over the new session", func() bool { return b.has(v) })
}
