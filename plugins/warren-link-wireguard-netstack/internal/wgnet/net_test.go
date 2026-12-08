package wgnet

import (
	"context"
	"errors"
	"golang.zx2c4.com/wireguard/tun/netstack"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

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
	if _, err := readOrTimeout(c); !errors.Is(err, io.EOF) {
		t.Errorf("a stranger was not closed: %v", err)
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

// readOrTimeout reads one byte; the deadline is a safety net so a regression
// fails instead of hanging.
func readOrTimeout(c net.Conn) (int, error) {
	_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety-net bound on a blocking read
	return c.Read(make([]byte, 1))
}

type holdingInc struct{ got chan func() }

func (h holdingInc) Incoming(_ context.Context, nc net.Conn, _ string, past func()) {
	h.got <- past
	_, _ = nc.Read(make([]byte, 1)) // held until the test closes it
}

// The pending limit is wired into the accept path: with the per key limit
// taken and none released, the next connection from that peer is closed, and
// it is let in again once one is released.
func TestServeLimitsPendingPerKey(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	n := New(nil, nil)
	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("127.0.0.1")})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	in := holdingInc{got: make(chan func(), MaxPendingKey+2)}
	go n.Serve(ctx, ln, in)
	var rel []func()
	for range MaxPendingKey {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		r, _ := testwait.Recv(t, in.got, "a pending connection")
		rel = append(rel, r)
	}
	over, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer over.Close()
	if _, err := readOrTimeout(over); !errors.Is(err, io.EOF) {
		t.Fatalf("a connection over the per key limit was not closed: %v", err)
	}
	rel[0]()
	again, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	testwait.Recv(t, in.got, "the connection after a release")
}

func testNet(t *testing.T) *netstack.Net {
	t.Helper()
	_, tnet, err := netstack.CreateNetTUN([]netip.Addr{netip.MustParseAddr("fd00::1")}, nil, 1420)
	if err != nil {
		t.Fatal(err)
	}
	return tnet
}

// A dial that fails reports the peer, so its endpoint is reset; one that was
// only cancelled says nothing about it.
func TestDialReportsFailuresButNotCancels(t *testing.T) {
	failed := make(chan string, 4)
	n := New(testNet(t), func(k string) { failed <- k })
	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("fd00::2")})

	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := n.Dial(cctx, wglink.RouteAddress(k1)); err == nil {
		t.Fatal("a cancelled dial succeeded")
	}
	select {
	case k := <-failed:
		t.Fatalf("a cancelled dial reported %s", k)
	default:
	}

	dctx, dcancel := context.WithDeadline(context.Background(), time.Unix(1, 0)) // already past
	defer dcancel()
	if _, err := n.Dial(dctx, wglink.RouteAddress(k1)); err == nil {
		t.Fatal("a dial past its deadline succeeded")
	}
	if k, _ := testwait.Recv(t, failed, "the failure report"); k != k1 {
		t.Errorf("reported %q", k)
	}
}

// A channel added for a peer that has gone from the table is closed at once.
func TestRecheckClosesAChannelOfAGonePeer(t *testing.T) {
	n := New(nil, nil)
	a, b := net.Pipe()
	defer b.Close()
	oc := own.Wrap(a)
	defer oc.Close()
	n.Chans.Add(k1, oc)
	n.recheck(k1, oc)
	testwait.Closed(t, oc.Done(), "the channel of a peer that is not in the table")
	oc2 := own.Wrap(func() net.Conn { x, y := net.Pipe(); t.Cleanup(func() { y.Close() }); return x }())
	defer oc2.Close()
	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("fd00::2")})
	n.recheck(k1, oc2)
	select {
	case <-oc2.Done():
		t.Error("the channel of a known peer was closed")
	default:
	}
}

// A peer that is taken out of the table between its lookup and the channel
// being added to the registry (the removal interrupts what the registry holds
// at that moment) must not leave a channel open: the accept path looks again
// after adding.
func TestAdmitClosesAChannelOfAPeerRemovedMeanwhile(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	n := New(nil, nil)
	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("127.0.0.1")})
	n.beforeAdd = func() { n.Peers.Replace(nil) }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	in := holdingInc{got: make(chan func(), 2)}
	go n.Serve(ctx, ln, in)
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		// The server may close before the connect call returns.
		if !errors.Is(err, syscall.ECONNRESET) {
			t.Fatal(err)
		}
		return
	}
	defer c.Close()
	// Closed with a reset or an end, not the safety-net timeout of a kept one.
	if _, err := readOrTimeout(c); !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("the channel of a removed peer stayed open: %v", err)
	}
}

// The same for a dial: the peer goes while the dial is in flight.
func TestDialClosesAChannelOfAPeerRemovedMeanwhile(t *testing.T) {
	tnet := testNet(t)
	ln, err := tnet.ListenTCPAddrPort(netip.MustParseAddrPort("[fd00::1]:" + strconv.Itoa(int(wglink.InnerPort))))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	n := New(tnet, nil)
	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("fd00::1")})
	n.beforeAdd = func() { n.Peers.Replace(nil) }
	c, err := n.Dial(context.Background(), wglink.RouteAddress(k1))
	if err != nil {
		t.Fatal(err)
	}
	testwait.Closed(t, c.(*own.Conn).Done(), "the channel of a peer removed during the dial")
}
