package wgnet

import (
	"context"
	"errors"
	"golang.zx2c4.com/wireguard/tun/netstack"
	"io"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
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
	port    int // the port the connection came from
}

func (i inc) Incoming(_ context.Context, nc net.Conn, remote string, past func()) {
	i.got <- incoming{nc, remote, past, remotePort(nc)}
}

func remotePort(c net.Conn) int {
	if ta, ok := c.RemoteAddr().(*net.TCPAddr); ok {
		return ta.Port
	}
	return 0
}

func localPort(c net.Conn) int { return c.LocalAddr().(*net.TCPAddr).Port }

// farEnd waits for c to see its end, as a refused connection does. A
// connection handed over instead ends the test at once, so a regression does
// not wait for the read's deadline.
func farEnd(t *testing.T, c net.Conn, handed <-chan incoming, who string) {
	t.Helper()
	read := make(chan error, 1)
	go func() { _, err := readOrTimeout(c); read <- err }()
	select {
	case in := <-handed:
		t.Fatalf("%s was handed over (from port %d)", who, in.port)
	case err := <-read:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("%s was not closed: %v", who, err)
		}
	}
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

	// Not a peer: dropped, the far side sees the end, and nothing is handed over.
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	farEnd(t, c, in.got, "a stranger")
	c.Close()

	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("127.0.0.1")})
	c, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, _ := testwait.Recv(t, in.got, "the peer's connection")
	if got.port != localPort(c) {
		t.Fatalf("the first connection handed over came from port %d, not the peer's %d", got.port, localPort(c))
	}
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

type holdingInc struct{ got chan incoming }

func (h holdingInc) Incoming(_ context.Context, nc net.Conn, remote string, past func()) {
	h.got <- incoming{nc, remote, past, remotePort(nc)}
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
	in := holdingInc{got: make(chan incoming, MaxPendingKey+2)}
	go n.Serve(ctx, ln, in)
	var rel []func()
	for range MaxPendingKey {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		r, _ := testwait.Recv(t, in.got, "a pending connection")
		rel = append(rel, r.release)
	}
	over, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer over.Close()
	farEnd(t, over, in.got, "a connection over the per key limit")
	rel[0]()
	again, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if got, _ := testwait.Recv(t, in.got, "the connection after a release"); got.port != localPort(again) {
		t.Errorf("the connection let in came from port %d, not the one after the release (%d)", got.port, localPort(again))
	}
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

// addrConn is a conn that says it came from a given address.
type addrConn struct {
	net.Conn
	remote net.Addr
}

func (c addrConn) RemoteAddr() net.Addr { return c.remote }

func pipeFrom(t *testing.T, ip string) net.Conn {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })
	return addrConn{a, &net.TCPAddr{IP: net.ParseIP(ip), Port: 4000}}
}

// notClosed reports whether the channel is still open, without waiting.
func notClosed(c *own.Conn) bool {
	select {
	case <-c.Done():
		return false
	default:
		return true
	}
}

// A peer that is taken out of the table between its lookup and the channel
// being added to the registry (the removal interrupts what the registry holds
// at that moment) must not leave a channel open: the accept path looks again
// after adding. admit runs on the test's goroutine, and the handoff that
// reaches the Incomer is checked without waiting: recheck ran before it.
func TestAdmitClosesAChannelOfAPeerRemovedMeanwhile(t *testing.T) {
	n := New(nil, nil)
	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("fd00::2")})
	n.beforeAdd = func() { n.Peers.Replace(nil) }
	in := inc{got: make(chan incoming, 2)}
	n.admit(context.Background(), pipeFrom(t, "fd00::2"), in)
	got, _ := testwait.Recv(t, in.got, "the handoff")
	if notClosed(got.nc.(*own.Conn)) {
		t.Error("the channel of a removed peer stayed open")
	}
	n.Wait()

	// A peer that stays is not touched.
	n.beforeAdd = nil
	n.Peers.Replace(map[string]netip.Addr{k1: netip.MustParseAddr("fd00::2")})
	n.admit(context.Background(), pipeFrom(t, "fd00::2"), in)
	got, _ = testwait.Recv(t, in.got, "the second handoff")
	if !notClosed(got.nc.(*own.Conn)) {
		t.Error("the channel of a known peer was closed")
	}
	n.Wait()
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
	// Dial returns after recheck, so the end is already there.
	if notClosed(c.(*own.Conn)) {
		t.Error("the channel of a peer removed during the dial stayed open")
	}
}

func newPipeChan(t *testing.T) *own.Conn {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { a.Close(); b.Close() })
	return own.Wrap(a)
}

// ReplacePeers replaces the table and then interrupts the removed peers'
// channels; recheck is right only in that order. A channel added between the
// two steps is closed by recheck only if the table was replaced first, and one
// whose peer was looked up before the removal and added after it is closed by
// recheck too. Both interleavings are run, so swapping the steps fails.
func TestReplacePeersReplacesThenInterrupts(t *testing.T) {
	k2 := strings.Repeat("2", 64)
	a1, a2 := netip.MustParseAddr("fd00::2"), netip.MustParseAddr("fd00::3")
	known := map[string]netip.Addr{k1: a1, k2: a2}

	t.Run("added between the two steps", func(t *testing.T) {
		n := New(nil, nil)
		n.Peers.Replace(known)
		mid := newPipeChan(t)
		n.midRemoval = func() {
			n.Chans.Add(k1, mid)
			n.recheck(k1, mid)
		}
		n.ReplacePeers(map[string]netip.Addr{k2: a2}, []string{k1})
		if notClosed(mid) {
			t.Error("a channel added between the steps stayed open")
		}
	})

	t.Run("looked up before, added after", func(t *testing.T) {
		n := New(nil, nil)
		n.Peers.Replace(known)
		n.beforeAdd = func() { n.ReplacePeers(map[string]netip.Addr{k2: a2}, []string{k1}) }
		in := inc{got: make(chan incoming, 1)}
		n.admit(context.Background(), pipeFrom(t, "fd00::2"), in)
		got, _ := testwait.Recv(t, in.got, "the handoff")
		if notClosed(got.nc.(*own.Conn)) {
			t.Error("a channel added after the removal stayed open")
		}
		n.Wait()
	})

	t.Run("open before", func(t *testing.T) {
		n := New(nil, nil)
		n.Peers.Replace(known)
		gone, kept := newPipeChan(t), newPipeChan(t)
		n.Chans.Add(k1, gone)
		n.Chans.Add(k2, kept)
		n.ReplacePeers(map[string]netip.Addr{k2: a2}, []string{k1})
		if notClosed(gone) {
			t.Error("a removed peer's channel stayed open")
		}
		if !notClosed(kept) {
			t.Error("a kept peer's channel was interrupted")
		}
		if _, ok := n.Peers.Addr(k1); ok {
			t.Error("the table still has the removed peer")
		}
		if got, ok := n.Peers.Addr(k2); !ok || got != a2 {
			t.Error("the table lost the kept peer")
		}
	})
}

// Two peers with one tunnel address (the manager never writes both, so this is
// the table's backstop): the incumbent keeps it while it is still there, and a
// first table gives it to the lowest key, whatever the map order. The other is
// not in the table.
func TestPeerTableDuplicateAddressIncumbentKeepsIt(t *testing.T) {
	a := netip.MustParseAddr("fd00::7")
	other := netip.MustParseAddr("fd00::8")
	var keys []string
	for i := range 30 {
		keys = append(keys, strings.Repeat(string(rune('a'+i%6)), 63)+strconv.Itoa(i%10))
	}
	low, mid := slices.Min(keys), slices.Max(keys)
	last := strings.Repeat("f", 64)
	build := func(ks ...string) map[string]netip.Addr {
		m := map[string]netip.Addr{last: other}
		for _, k := range ks {
			m[k] = a
		}
		return m
	}
	owner := func(pt *PeerTable) string {
		k, ok := pt.Key(a)
		if !ok {
			t.Fatal("the address has no owner")
		}
		if got, ok := pt.Addr(k); !ok || got != a {
			t.Fatal("the owner has no address")
		}
		return k
	}
	for range 20 {
		pt := NewPeerTable()
		pt.Replace(build(keys...))
		if k := owner(pt); k != low {
			t.Fatalf("a first table gave the address to %q, want the lowest key %q", k, low)
		}
		for _, k := range keys {
			if _, ok := pt.Addr(k); ok && k != low {
				t.Fatalf("the loser %q is in the table", k)
			}
		}
		if k, ok := pt.Key(other); !ok || k != last {
			t.Fatal("an unrelated peer was dropped")
		}
	}
	// The incumbent keeps the address against a lower key that arrives.
	pt := NewPeerTable()
	pt.Replace(build(mid))
	pt.Replace(build(mid, low))
	if k := owner(pt); k != mid {
		t.Errorf("the incumbent lost the address to %q", k)
	}
	// Once it is gone the lowest of the rest has it.
	pt.Replace(build(low))
	if k := owner(pt); k != low {
		t.Errorf("after the incumbent went, the owner is %q", k)
	}
}

// scriptedListener answers its accepts from a script: an error, or a
// connection (a nil error entry), and then reports itself closed.
type scriptedListener struct {
	script []error
	conn   func() net.Conn
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	if len(l.script) == 0 {
		return nil, net.ErrClosed
	}
	err := l.script[0]
	l.script = l.script[1:]
	if err == nil {
		return l.conn(), nil
	}
	return nil, err
}
func (*scriptedListener) Close() error   { return nil }
func (*scriptedListener) Addr() net.Addr { return &net.TCPAddr{} }

var errAccept = errors.New("accept failed")

func errs(n int) []error {
	out := make([]error, n)
	for i := range out {
		out[i] = errAccept
	}
	return out
}

// The backoff after an accept error is waited on the net's own clock: it
// starts at 5 ms, doubles, stops at 1 s and starts again after a good accept.
func TestServeBacksOffOnTheInjectedClock(t *testing.T) {
	n := New(nil, nil)
	var waits []time.Duration
	n.Sleep = func(d time.Duration, _ <-chan struct{}) bool { waits = append(waits, d); return true }
	n.Serve(context.Background(), &scriptedListener{script: errs(10)}, inc{})
	want := []time.Duration{5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000}
	for i := range want {
		want[i] *= time.Millisecond
	}
	if !slices.Equal(waits, want) {
		t.Errorf("waits %v, want %v", waits, want)
	}

	// A good accept (a stranger here, closed at once) starts the backoff over.
	waits = nil
	l := &scriptedListener{script: append(append(errs(3), nil), errs(2)...), conn: func() net.Conn { return pipeFrom(t, "fd00::9") }}
	n.Serve(context.Background(), l, inc{})
	if want := []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond}; !slices.Equal(waits, want) {
		t.Errorf("waits after a good accept %v, want %v", waits, want)
	}

	// A wait that is cut short (the context ended) ends Serve at once, though
	// the listener would still fail.
	calls := 0
	n.Sleep = func(time.Duration, <-chan struct{}) bool { calls++; return false }
	n.Serve(context.Background(), &scriptedListener{script: errs(3)}, inc{})
	if calls != 1 {
		t.Errorf("Serve waited %d times after its wait was cut short", calls)
	}
}

// A Net that was not made by New still backs off, on real time.
func TestServeWithNoSleepSetUsesRealTime(t *testing.T) {
	n := &Net{}
	n.Serve(context.Background(), &scriptedListener{script: errs(1)}, inc{})
}
