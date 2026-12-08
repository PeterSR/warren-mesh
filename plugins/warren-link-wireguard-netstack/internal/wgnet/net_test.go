package wgnet

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

var k1 = strings.Repeat("1", 64)

func TestLimiterCapsPerKeyAndInAll(t *testing.T) {
	l := NewLimiter()
	var rel []func()
	for range MaxPendingKey {
		r, ok := l.Take("a")
		if !ok {
			t.Fatal("refused under the per key limit")
		}
		rel = append(rel, r)
	}
	if _, ok := l.Take("a"); ok {
		t.Error("over the per key limit")
	}
	if _, ok := l.Take("b"); !ok {
		t.Error("one key held another's slots")
	}
	rel[0]()
	rel[0]() // a release is once only
	if _, ok := l.Take("a"); !ok {
		t.Error("a released slot was not reusable")
	}
	if _, ok := l.Take("a"); ok {
		t.Error("a double release freed two slots")
	}
	l = NewLimiter()
	for i := range MaxPending {
		if _, ok := l.Take(strings.Repeat("k", 1+i%7) + string(rune('a'+i/7%26)) + string(rune('A'+i/182))); !ok {
			t.Fatalf("refused at %d of %d", i, MaxPending)
		}
	}
	if _, ok := l.Take("zz"); ok {
		t.Error("over the total limit")
	}
}

func TestPeerTable(t *testing.T) {
	pt := NewPeerTable()
	a := netip.MustParseAddr("fd00::1")
	pt.Replace(map[string]netip.Addr{k1: a})
	if got, ok := pt.Addr(k1); !ok || got != a {
		t.Error("addr")
	}
	if got, ok := pt.Key(a); !ok || got != k1 {
		t.Error("key")
	}
	pt.Replace(nil)
	if _, ok := pt.Key(a); ok {
		t.Error("a replaced table kept a peer")
	}
}

func TestDialRefusesWhatIsNotAPeerAtOnce(t *testing.T) {
	n := New(nil, func(string) { t.Error("a dial that never happened failed") })
	for _, addr := range []string{"", "tcp", "wireguard-netstack-xyz", "wireguard-netstack-" + k1, "wireguard-netstack-" + strings.Repeat("0", 64)} {
		if _, err := n.Dial(context.Background(), addr); err == nil {
			t.Errorf("%q was dialled", addr)
		}
	}
}

type inc struct{ got chan incoming }
type incoming struct {
	nc      net.Conn
	remote  string
	release func()
}

func (i inc) Incoming(_ context.Context, nc net.Conn, remote string, past func()) {
	i.got <- incoming{nc, remote, past}
}

func TestServeHandsOverPeersOnlyAndTracksChannels(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	n := New(nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	in := inc{got: make(chan incoming, 4)}
	go n.Serve(ctx, ln, in)

	// Not a peer: dropped, the far side sees the end.
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Error("a stranger was kept")
	}
	c.Close()

	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("127.0.0.1")})
	c, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, _ := testwait.Recv(t, in.got, "the peer's connection")
	if got.remote != wglink.RouteAddress(k1) {
		t.Errorf("remote %q", got.remote)
	}
	oc, ok := got.nc.(*own.Conn)
	if !ok {
		t.Fatalf("handed over a %T, want *own.Conn", got.nc)
	}
	if n.Chans.Count(k1) != 1 {
		t.Errorf("channels %d", n.Chans.Count(k1))
	}
	// The peer goes: its channel is interrupted, and the registry forgets it
	// when the owner closes it.
	n.Chans.Interrupt(k1)
	testwait.Closed(t, oc.Done(), "the channel to be interrupted")
	oc.Close()
	testwait.For(t, "the registry to forget the channel", func() bool { return n.Chans.Count(k1) == 0 })
	got.release()
}
