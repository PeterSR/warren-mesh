package wgrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/warrenfake"
)

// Two plugins in one process, over real UDP on loopback, each against its own
// fake Warren. The tests carry an advert from one fake to the other by hand
// (mirror), as Warren's sync would, so every step is the test's own and waits
// on the exact thing it needs: a trace point, a route, a counter.

// counter is a set of named counts a test waits on.
type counter struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *counter) hit(kind string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]int{}
	}
	c.n[kind]++
}

func (c *counter) count(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[kind]
}

// waitFor waits until kind has been hit at least n times in all.
func (c *counter) waitFor(t *testing.T, kind string, n int) {
	t.Helper()
	testwait.For(t, fmt.Sprintf("%d x %s", n, kind), func() bool { return c.count(kind) >= n })
}

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) { l.mu.Lock(); defer l.mu.Unlock(); return l.b.Write(p) }
func (l *logBuf) String() string              { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func testTimers() *Timers {
	return &Timers{PendingPoll: 5 * time.Millisecond, SteadyPoll: 20 * time.Millisecond, QuietAfter: time.Hour, FullRound: time.Hour,
		WaitMin: time.Millisecond, WaitMax: 5 * time.Millisecond, PortRetry: 10 * time.Second, PublishMin: time.Millisecond,
		LeftGrace: time.Hour, IfacePoll: time.Hour, ReportEvery: time.Millisecond}
}

// placeholderEndpoint is the configured endpoint of a node whose port is not
// known before it runs: the plugin listens on port 0, and mirror puts the port
// it really bound in the advert it carries to the other node.
const placeholderEndpoint = "127.0.0.1:1"

// node is one plugin and its fake Warren.
type node struct {
	t      *testing.T
	fake   *warrenfake.Fake
	dir    string
	ready  chan Handle
	name   string
	host   string // the host name; "host-<name>.example" if empty
	nodeID string
	port   int            // 0 until the plugin has run once, then the port it bound; a node that must listen on a given port is given it first
	cfg    map[string]any // extra Link config
	timers *Timers
	tr     *counter
	log    *logBuf
	h      Handle
	cancel context.CancelFunc
	done   chan int

	ifaces func() ([]wglink.Iface, error)
	lookup wglink.LookupFunc
	clock  Clock
	stall  string // a trace point at which the run is held as it ends, to show Run waits for it
	hold   chan struct{}
	held   chan struct{} // closed when the run first reaches the stall
	heldOn sync.Once
}

func (n *node) trace(kind string) {
	n.tr.hit(kind)
	if n.stall == kind {
		n.heldOn.Do(func() { close(n.held) })
		<-n.hold
	}
}

func newNode(t *testing.T, name string) *node {
	t.Helper()
	dir, err := os.MkdirTemp("", "wgp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	id := "ed25519:" + strings.Repeat(name, 8)
	f, err := warrenfake.NewWith(dir, warrenfake.StoreConfig{Node: id, Program: wglink.Program, WatchWait: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	f.SetKeySeed(name)
	return &node{t: t, fake: f, dir: dir, name: name, nodeID: id, timers: testTimers(), log: &logBuf{},
		hold: make(chan struct{}), held: make(chan struct{})}
}

func (n *node) config() []byte {
	c := map[string]any{"listenPort": n.port, "endpoints": []string{placeholderEndpoint},
		"autoEndpoints": false, "allowLoopbackEndpoints": true}
	for k, v := range n.cfg {
		c[k] = v
	}
	b, _ := json.Marshal(c)
	return b
}

// start runs the plugin and, unless noWait, waits for its device.
func (n *node) start(wait bool) {
	n.t.Helper()
	n.tr = &counter{}
	ctx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel
	n.done = make(chan int, 1)
	ready := make(chan Handle, 1)
	n.ready = ready
	done := n.done
	deps := Deps{Dir: n.dir, ConfigJSON: n.config(), Timers: n.timers,
		Log: slog.New(slog.NewTextHandler(n.log, nil)), Hostname: n.hostname(), Trace: n.trace,
		Ready: func(h Handle) { ready <- h }, Ifaces: n.ifaces, Lookup: n.lookup, Clock: n.clock}
	go func() { done <- Run(ctx, deps) }()
	n.t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(testwait.Timeout()): // testwait:ok a safety net for a hung plugin at the end of a test
		}
	})
	if wait {
		n.waitReady()
	}
}

func (n *node) hostname() string {
	if n.host != "" {
		return n.host
	}
	return "host-" + n.name + ".example"
}

func (n *node) waitReady() {
	n.t.Helper()
	n.h, _ = testwait.Recv(n.t, n.ready, n.name+" device")
	n.port = int(n.h.Port())
}

// stop ends the plugin as SIGTERM would and returns its exit code.
func (n *node) stop() int {
	n.t.Helper()
	n.cancel()
	return n.exit()
}

// exit waits for the plugin to return and gives the code back to the channel,
// so the cleanup of the test finds it too.
func (n *node) exit() int {
	n.t.Helper()
	code, _ := testwait.Recv(n.t, n.done, n.name+" to exit")
	n.done <- code
	return code
}

func (n *node) ipc() string {
	n.t.Helper()
	st, err := n.h.IpcGet()
	if err != nil {
		n.t.Fatal(err)
	}
	return st
}

func (n *node) key() string { return n.h.Key() }

func (n *node) waitPuts(count int) {
	n.t.Helper()
	testwait.For(n.t, n.name+" advert puts", func() bool { return len(n.fake.Puts()) >= count })
}

func (n *node) waitRoute(peerKey string, want bool) {
	n.t.Helper()
	_, err := n.fake.WaitRoutes(testwait.Timeout(), func(rs []warrenfake.Route) bool {
		return slices.ContainsFunc(rs, func(r warrenfake.Route) bool { return r.Address == wglink.RouteAddress(peerKey) }) == want
	})
	if err != nil {
		n.t.Fatalf("%s: route to %.8s wanted=%v: %v", n.name, peerKey, want, err)
	}
}

// mirror copies from's advert into to's view, as signed by from's node, and
// removes it there if from has none.
func mirror(t *testing.T, from, to *node) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testwait.Timeout())
	defer cancel()
	cl := store.NewSocket(from.fake.StorePath())
	defer cl.Close()
	v, err := cl.Objects(ctx, store.Filter{Kind: "Status", Names: []string{wglink.AdvertName}}, "")
	if err != nil {
		t.Fatal(err)
	}
	// Only from's own advert: its view holds the other's too, with the port
	// already put in, and that must not replace the other's own.
	v.Objects = slices.DeleteFunc(v.Objects, func(e store.Entry) bool { return e.Signer != from.nodeID })
	if len(v.Objects) == 0 {
		to.fake.RemoveObject("Status", from.nodeID, wglink.AdvertName)
	}
	for _, e := range v.Objects {
		obj := e.Object
		obj.Body = bytes.ReplaceAll(obj.Body, []byte(`"`+placeholderEndpoint+`"`), []byte(fmt.Sprintf(`"127.0.0.1:%d"`, from.port)))
		if _, err := to.fake.AddObject(e.Signer, obj); err != nil {
			t.Fatal(err)
		}
	}
}

// pair starts two plugins, carries their adverts across and waits for each to
// route to the other.
func pair(t *testing.T) (a, b *node) {
	t.Helper()
	a, b = newNode(t, "a"), newNode(t, "b")
	a.start(true)
	b.start(true)
	connect(t, a, b)
	return a, b
}

func connect(t *testing.T, a, b *node) {
	t.Helper()
	a.waitPuts(1)
	b.waitPuts(1)
	// One at a time: an initiation from a node the other side does not know
	// yet is dropped, and only wireguard-go's 5 s retransmit would follow. B
	// has A before A has B, so A's initiation finds B ready.
	mirror(t, a, b)
	testwait.For(t, "b to have a as a peer", func() bool { st, err := b.h.IpcGet(); return err == nil && strings.Contains(st, a.key()) })
	mirror(t, b, a)
	a.waitRoute(b.key(), true)
	b.waitRoute(a.key(), true)
}

type halfCloser interface{ CloseWrite() error }

// echo serves one incoming channel by sending back what it reads.
func echoIncoming(t *testing.T, n *node) <-chan error {
	t.Helper()
	res := make(chan error, 1)
	in, _ := testwait.Recv(t, n.fake.Incoming(), n.name+" incoming channel")
	go func() {
		_, err := io.Copy(in.Conn, in.Conn)
		if hc, ok := in.Conn.(halfCloser); ok {
			_ = hc.CloseWrite()
		}
		res <- err
	}()
	return res
}

func roundTrip(c net.Conn, msg string) error {
	if _, err := c.Write([]byte(msg)); err != nil {
		return err
	}
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(c, got); err != nil {
		return err
	}
	if string(got) != msg {
		return fmt.Errorf("echoed %q for %q", got, msg)
	}
	return nil
}

func dial(t *testing.T, from *node, toKey string) net.Conn {
	t.Helper()
	c, err := from.fake.Dial(wglink.RouteAddress(toKey))
	if err != nil {
		t.Fatalf("dial from %s: %v", from.name, err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestPairJoinAdvertHandshakeAndStream(t *testing.T) {
	a, b := pair(t)

	// What each published: its own key, name and candidate, nothing else.
	var ad wglink.Advert
	var err error
	if ad, err = wglink.ParseBody(a.nodeID, a.fake.Puts()[0].Body, wglink.AddrCheck{Tunnel: wglink.Prefix("abcdefghijklmnopqrstuvwxyz234567"), AllowLoopback: true}); err != nil {
		t.Fatal(err)
	}
	if ad.Key != a.key() || ad.Name != "host-a" || len(ad.Candidates) != 1 || ad.Candidates[0].Addr != placeholderEndpoint {
		t.Errorf("advert %+v", ad)
	}
	if rs, _ := a.fake.WaitRoutes(testwait.Timeout(), func([]warrenfake.Route) bool { return true }); len(rs) != 1 || rs[0].Name != "host-b" {
		t.Errorf("a routes %+v", rs)
	}
	if got := a.fake.Self(); got.Name != "host-a" || got.Address != "" {
		t.Errorf("self %+v", got)
	}

	// A channel from A to B arrives with A's route address, and carries bytes
	// and a half close both ways.
	c := dial(t, a, b.key())
	in, _ := testwait.Recv(t, b.fake.Incoming(), "b incoming channel")
	if in.Address != wglink.RouteAddress(a.key()) {
		t.Errorf("incoming from %q", in.Address)
	}
	go func() {
		_, _ = io.Copy(in.Conn, in.Conn)
		_ = in.Conn.(halfCloser).CloseWrite()
	}()
	if err := roundTrip(c, "ping from a"); err != nil {
		t.Fatal(err)
	}
	big := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	wrote := make(chan error, 1)
	go func() { _, err := c.Write(big); wrote <- err }()
	got := make([]byte, len(big))
	if _, err := io.ReadFull(c, got); err != nil || !bytes.Equal(got, big) {
		t.Fatalf("64 KiB back: %v", err)
	}
	if err, _ := testwait.Recv(t, wrote, "the write"); err != nil {
		t.Fatal(err)
	}
	if err := c.(halfCloser).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Errorf("after the half close: %v", err)
	}

	// A key that is not a peer is refused at once.
	_, err = a.fake.Dial(wglink.RouteAddress(strings.Repeat("ab", 32)))
	var de *warrenfake.DialError
	if !errors.As(err, &de) || de.Status != 502 || de.Code != "not-sent" {
		t.Errorf("unknown key: %v", err)
	}
	if _, err = a.fake.Dial("tcp-host:1"); !errors.As(err, &de) || de.Status != 502 {
		t.Errorf("not a route address: %v", err)
	}
	if code := a.stop(); code != 0 {
		t.Errorf("a exited %d", code)
	}
	if code := b.stop(); code != 0 {
		t.Errorf("b exited %d", code)
	}
}

func TestRestartPublishesNothingAndComesBack(t *testing.T) {
	a, b := pair(t)
	key, port := a.key(), a.port
	if len(a.fake.Puts()) != 1 {
		t.Fatalf("puts %d", len(a.fake.Puts()))
	}
	// wireguard-go drops an initiation for either of two reasons, and then
	// only its 5 s retransmit gets through. (1) It came within 20 ms of the
	// last initiation the peer accepted (HandshakeInitationRate, a flood
	// limit). (2) Its TAI64N stamp, whitened to 2^24 ns (about 16.8 ms), is not
	// after the last stamp the peer took (a replay). An initiation is never
	// later than the handshake it made, and A and B share this host's clock, so
	// the restarted device's first initiation is accepted once the clock is
	// past the last handshake by 20 ms and by the whitening, and the whitened
	// clock is past the whitened handshake time. Wait for that exact
	// condition, so the restart never needs the retransmit.
	const whiten = 1<<24 - 1
	const flood = 20 * time.Millisecond
	var last int64
	for _, l := range strings.Split(a.ipc(), "\n") {
		if v, ok := strings.CutPrefix(l, "last_handshake_time_sec="); ok {
			sec, _ := strconv.ParseInt(v, 10, 64)
			last += sec * 1e9
		}
		if v, ok := strings.CutPrefix(l, "last_handshake_time_nsec="); ok {
			ns, _ := strconv.ParseInt(v, 10, 64)
			last += ns
		}
	}
	if last == 0 {
		t.Fatal("A has no handshake time")
	}
	testwait.For(t, "the whitened clock to pass the last handshake", func() bool {
		now := time.Now().UnixNano()
		return now&^whiten > last&^whiten && now > last+int64(flood)+int64(time.Millisecond)
	})
	if code := a.stop(); code != 0 {
		t.Fatalf("exit %d", code)
	}
	began := time.Now()
	a.start(true)
	if a.key() != key || a.port != port {
		t.Fatal("a restart changed the key or port")
	}
	// The store already holds the same advert: nothing is published.
	a.tr.waitFor(t, "same", 1)
	if n := len(a.fake.Puts()); n != 1 {
		t.Errorf("a restart published (%d puts)", n)
	}
	// The fake still lists the route of the run before, and the dial socket
	// of the new run appears a moment after its device: wait for the socket.
	testwait.For(t, "the restarted plugin's dial socket", func() bool {
		_, err := os.Stat(filepath.Join(a.dir, "dial.sock"))
		return err == nil
	})
	a.waitRoute(b.key(), true)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "again"); err != nil {
		t.Fatal(err)
	}
	// Far under the 5 s retransmit, with room for a slow host.
	if took := time.Since(began); took > 4*time.Second {
		t.Errorf("the restart took %v: it waited for wireguard-go's 5 s retransmit", took)
	}
}

func TestWaitsForTheSocketAndMembership(t *testing.T) {
	a := newNode(t, "a")
	// The port is held for as long as the node must not touch it: a plugin
	// that tried to bind it would find it busy and say so.
	held := holdPort(t, a)
	if err := a.fake.WithholdStore(true); err != nil {
		t.Fatal(err)
	}
	a.start(false)
	a.tr.waitFor(t, "waiting", 2)
	assertNothingBound := func() {
		t.Helper()
		if n := a.tr.count("port-busy"); n != 0 {
			t.Fatalf("the UDP port was tried %d times before membership", n)
		}
		if err := a.fake.WaitLink(0); err == nil {
			t.Fatal("a routes request before membership")
		}
	}
	assertNothingBound()
	if !strings.Contains(a.log.String(), "waiting for this node to join a mesh") {
		t.Errorf("log %q", a.log.String())
	}

	// The socket is back but the node is not an active member yet.
	a.fake.Refuse(warrenfake.OpSelf)
	if err := a.fake.WithholdStore(false); err != nil {
		t.Fatal(err)
	}
	before := a.tr.count("waiting")
	a.tr.waitFor(t, "waiting", before+2)
	assertNothingBound()
	if !strings.Contains(a.log.String(), "waiting for this node to be an active member") {
		t.Errorf("log %q", a.log.String())
	}

	// Membership: it comes up, holds a routes request with no routes, and
	// publishes. It tries the port now, and finds it busy: that is the first
	// time. The port is let go after that, and the plugin's own retry takes
	// it, so no other process can slip in between with the test none the wiser.
	a.fake.Refuse()
	a.tr.waitFor(t, "port-busy", 1)
	held.Close()
	ready := make(chan struct{})
	go func() { _ = a.fake.WaitLink(testwait.Timeout()); close(ready) }()
	testwait.Closed(t, ready, "a routes request")
	if rs, err := a.fake.WaitRoutes(testwait.Timeout(), func([]warrenfake.Route) bool { return true }); err != nil || len(rs) != 0 {
		t.Errorf("routes %v %v", rs, err)
	}
	a.waitPuts(1)
}

// twoFace is a UDP relay that is the only path between two plugins, both
// ways, from the start: a sends to face a1 to reach b, b sends to face b to
// reach a. The faces are bound before either plugin runs, so they can be
// advertised, and the plugins' real ports (they listen on port 0) are given
// once they are up. moveAFace makes what b sends from then on reach a from a
// second face, which is the roam.
type twoFace struct {
	a1, a2, b *net.UDPConn
	outA      atomic.Pointer[net.UDPConn]
	toA, toB  atomic.Pointer[netip.AddrPort]
	wg        sync.WaitGroup
}

func newTwoFace(t *testing.T) *twoFace {
	t.Helper()
	f := &twoFace{}
	var cs [3]*net.UDPConn
	for i := range cs {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		cs[i] = c
	}
	f.a1, f.a2, f.b = cs[0], cs[1], cs[2]
	f.outA.Store(f.a1)
	f.wg.Add(3)
	go f.pump(f.a1, func() *net.UDPConn { return f.b }, &f.toB)
	go f.pump(f.a2, func() *net.UDPConn { return f.b }, &f.toB)
	go f.pump(f.b, f.outA.Load, &f.toA)
	t.Cleanup(func() {
		for _, c := range cs {
			c.Close()
		}
		f.wg.Wait()
	})
	return f
}

func (f *twoFace) pump(in *net.UDPConn, out func() *net.UDPConn, to *atomic.Pointer[netip.AddrPort]) {
	defer f.wg.Done()
	buf := make([]byte, 65535)
	for {
		n, _, err := in.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		if dst := to.Load(); dst != nil {
			_, _ = out().WriteToUDPAddrPort(buf[:n], *dst)
		}
	}
}

func face(c *net.UDPConn) netip.AddrPort { return c.LocalAddr().(*net.UDPAddr).AddrPort() }

func (f *twoFace) setReal(portA, portB uint16) {
	lo := netip.MustParseAddr("127.0.0.1")
	a, b := netip.AddrPortFrom(lo, portA), netip.AddrPortFrom(lo, portB)
	f.toA.Store(&a)
	f.toB.Store(&b)
}

func (f *twoFace) moveAFace() netip.AddrPort {
	f.outA.Store(f.a2)
	return face(f.a2)
}

// The forwarder is the only path both ways from the start, so no packet can
// reach either plugin from the other's real address and nothing can undo a
// roam. B's advert lists only the forwarder's first a face. After one
// round trip A has learned that face; the forwarder then moves b's traffic to
// a second face, one echo makes A roam there, and the plan puts it first,
// with no new advert.
func TestRoamingThroughAForwarder(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	f := newTwoFace(t)
	a.cfg = map[string]any{"listenPort": 0, "endpoints": []string{face(f.b).String()}}
	b.cfg = map[string]any{"listenPort": 0, "endpoints": []string{face(f.a1).String()}}
	a.start(true)
	b.start(true)
	f.setReal(a.h.Port(), b.h.Port())
	connect(t, a, b)

	c := dial(t, a, b.key())
	in, _ := testwait.Recv(t, b.fake.Incoming(), "b incoming channel")
	go func() { _, _ = io.Copy(in.Conn, in.Conn) }() // echo
	if err := roundTrip(c, "direct"); err != nil {
		t.Fatal(err)
	}
	endpointOfB := func() string {
		st, err := a.h.IpcGet()
		if err != nil {
			return err.Error()
		}
		for _, blk := range strings.Split(st, "public_key=")[1:] {
			if strings.HasPrefix(blk, b.key()) {
				for _, l := range strings.Split(blk, "\n") {
					if v, ok := strings.CutPrefix(l, "endpoint="); ok {
						return v
					}
				}
			}
		}
		return ""
	}
	first := face(f.a1).String()
	testwait.For(t, "A to hold the forwarder's first face for B", func() bool { return endpointOfB() == first })

	puts := len(b.fake.Puts()) + len(a.fake.Puts())
	second := f.moveAFace()
	if err := roundTrip(c, "after the move"); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "A to roam to the second face", func() bool { return endpointOfB() == second.String() })
	bk := b.key()
	testwait.For(t, "the learned endpoint first in A's set", func() bool {
		cs := a.h.Bind().Candidates(bk)
		return len(cs) > 0 && cs[0] == second
	})
	if got := len(b.fake.Puts()) + len(a.fake.Puts()); got != puts {
		t.Errorf("an advert was published for a roam: %d -> %d puts", puts, got)
	}
}

func TestFanOutFindsTheAddressThatAnswers(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	dead, err := net.ListenPacket("udp", "127.0.0.1:0") // bound, never read
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dead.Close() })
	b.cfg = map[string]any{"endpoints": []string{dead.LocalAddr().String(), placeholderEndpoint}}
	// A must not know B's real address from A's side: only B's advert lists it.
	a.start(true)
	b.start(true)
	connect(t, a, b)
	want := fmt.Sprintf("127.0.0.1:%d", b.port)
	testwait.For(t, "A's peer endpoint to become the working one", func() bool {
		st, err := a.h.IpcGet()
		return err == nil && strings.Contains(st, "endpoint="+want+"\n")
	})
}

func TestFreezeOnRefusalAndWarrenRestart(t *testing.T) {
	a, b := pair(t)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "before"); err != nil {
		t.Fatal(err)
	}
	puts := len(a.fake.Puts())

	// Access is refused: nothing moves, and the channel keeps carrying.
	a.fake.Refuse(warrenfake.OpWatch, warrenfake.OpSelf, warrenfake.OpPut)
	a.tr.waitFor(t, "frozen", 1)
	a.tr.waitFor(t, "waiting", 2)
	a.waitRoute(b.key(), true)
	if err := roundTrip(c, "frozen"); err != nil {
		t.Fatal(err)
	}
	if n := len(a.fake.Puts()); n != puts {
		t.Errorf("published while frozen: %d -> %d", puts, n)
	}
	a.fake.Refuse()
	a.tr.waitFor(t, "resumed", 1)
	a.waitRoute(b.key(), true)
	if err := roundTrip(c, "resumed"); err != nil {
		t.Fatal(err)
	}

	// Warren restarts: the socket goes and comes back. That is never lost
	// access: no freeze, routes stay, the watch is held again.
	if err := a.fake.RestartStore(); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the watch to be held again", func() bool { return a.fake.HeldWatches() == 1 })
	if got := a.tr.count("frozen"); got != 1 {
		t.Errorf("a restart froze the plugin (%d freezes)", got)
	}
	a.waitRoute(b.key(), true)
	if err := roundTrip(c, "restarted"); err != nil {
		t.Fatal(err)
	}
}

// The program is judged once, before the key is derived. A running plugin that
// loses access and gets it back does not judge it again: that would end the
// store loop with nothing to say for it, and the node would stop seeing
// adverts. Here the program Self reports changes meanwhile, and the plugin
// still resumes.
func TestResumeDoesNotJudgeTheProgramAgain(t *testing.T) {
	a := newNode(t, "a")
	a.start(true)
	a.waitPuts(1)
	a.fake.Refuse(warrenfake.OpWatch, warrenfake.OpSelf)
	a.tr.waitFor(t, "frozen", 1)
	a.tr.waitFor(t, "waiting", 1)
	a.fake.SetSelf(warrenfake.Self{Program: "not-this-plugin"})
	a.fake.Refuse()
	// A store loop that ends instead of resuming says so at once.
	testwait.For(t, "the plugin to resume or its store loop to end", func() bool {
		return a.tr.count("resumed") > 0 || a.tr.count("store-loop-ended") > 0
	})
	if a.tr.count("resumed") != 1 || a.tr.count("store-loop-ended") != 0 {
		t.Fatalf("resumed %d, store loop ended %d", a.tr.count("resumed"), a.tr.count("store-loop-ended"))
	}
}

func TestOwnKeyChangeAfterAccessReturnsRestarts(t *testing.T) {
	a := newNode(t, "a")
	a.start(true)
	a.waitPuts(1)
	a.fake.Refuse(warrenfake.OpWatch, warrenfake.OpSelf)
	a.tr.waitFor(t, "frozen", 1)
	a.tr.waitFor(t, "waiting", 1)
	a.fake.SetKeySeed("another node key")
	a.fake.Refuse()
	if code := a.exit(); code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
}

func TestStartWhileLeavingBuildsPeersAndPublishesNothing(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	b.start(true)
	a.fake.SetLeaving(true)
	a.start(true)
	b.waitPuts(1)
	mirror(t, b, a)
	testwait.For(t, "a to have b as a peer", func() bool { st, err := a.h.IpcGet(); return err == nil && strings.Contains(st, b.key()) })
	// A leaving node's own advert is already out: put it in B's view by hand.
	if _, err := b.fake.AddObject(a.nodeID, store.Object{APIVersion: "warren/v1", Kind: "Status",
		Metadata: store.Metadata{Name: wglink.AdvertName, Scope: a.nodeID},
		Body:     json.RawMessage(mustBody(t, a))}); err != nil {
		t.Fatal(err)
	}
	a.waitRoute(b.key(), true)
	b.waitRoute(a.key(), true)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "leaving"); err != nil {
		t.Fatal(err)
	}
	if n := len(a.fake.Puts()); n != 0 {
		t.Errorf("a leaving node published %d times", n)
	}
}

func mustBody(t *testing.T, n *node) []byte {
	t.Helper()
	body, err := wglink.EncodeBody(n.key(), "host-"+n.name, []wglink.Candidate{{Addr: fmt.Sprintf("127.0.0.1:%d", n.port), Kind: wglink.KindConfig}})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestMemberRemovedKeepsThePeerForTheGrace(t *testing.T) {
	a, b := pair(t)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "one"); err != nil {
		t.Fatal(err)
	}
	// B's advert leaves A's view: the route goes at once; the peer and the
	// channel stay (LeftGrace is an hour here), and B can still open one to A.
	a.fake.RemoveObject("Status", b.nodeID, wglink.AdvertName)
	a.waitRoute(b.key(), false)
	if err := roundTrip(c, "two"); err != nil {
		t.Fatal(err)
	}
	cb := dial(t, b, a.key())
	echoIncoming(t, a)
	if err := roundTrip(cb, "from b"); err != nil {
		t.Fatal(err)
	}
	// It comes back within the grace: a peer again, route included.
	mirror(t, b, a)
	a.waitRoute(b.key(), true)
	if got := a.tr.count("peer-removed"); got != 0 {
		t.Errorf("peer removed %d times", got)
	}
}

func TestMemberRemovedGoesAfterTheGrace(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	a.timers.LeftGrace = 20 * time.Millisecond
	a.start(true)
	b.start(true)
	connect(t, a, b)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "one"); err != nil {
		t.Fatal(err)
	}
	a.fake.RemoveObject("Status", b.nodeID, wglink.AdvertName)
	a.waitRoute(b.key(), false)
	a.tr.waitFor(t, "peer-removed", 1)
	// The channel was closed with the peer, and a dial is refused.
	ended := make(chan struct{})
	go func() { _, _ = c.Read(make([]byte, 1)); close(ended) }()
	testwait.Closed(t, ended, "the channel to end")
	var de *warrenfake.DialError
	if _, err := a.fake.Dial(wglink.RouteAddress(b.key())); !errors.As(err, &de) || de.Status != 502 {
		t.Errorf("dial after the grace: %v", err)
	}
	if st, _ := a.h.IpcGet(); strings.Contains(st, b.key()) {
		t.Error("the WireGuard peer is still on the device")
	}
}

func TestJunkBeforeAKnownExchangeIsDroppedAndHarmless(t *testing.T) {
	a, b := pair(t)
	junk, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: a.port})
	if err != nil {
		t.Fatal(err)
	}
	defer junk.Close()
	const dropped = 20
	for i := range dropped {
		// First bytes that are no WireGuard message type, never 1 to 4.
		if _, err := junk.Write([]byte{byte(5 + i), 'j', 'u', 'n', 'k'}); err != nil {
			t.Fatal(err)
		}
	}
	// Four that look like WireGuard but carry no valid MAC: the device drops
	// them itself and answers nothing.
	for typ := byte(1); typ <= 4; typ++ {
		if _, err := junk.Write(append([]byte{typ, 0, 0, 0}, make([]byte, 60)...)); err != nil {
			t.Fatal(err)
		}
	}
	testwait.For(t, "the bind to count the junk", func() bool { return a.h.Bind().Dropped() >= dropped })
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "after the junk"); err != nil {
		t.Fatal(err)
	}
	if got := a.h.Bind().Dropped(); got != dropped {
		t.Errorf("dropped %d, want %d: genuine traffic was filtered", got, dropped)
	}
}

// holdPort binds a UDP port the system chose and keeps it, and makes it the
// node's port: nothing picks a port and lets it go.
func holdPort(t *testing.T, n *node) net.PacketConn {
	t.Helper()
	held, err := net.ListenPacket("udp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Close() })
	n.port = held.LocalAddr().(*net.UDPAddr).Port
	return held
}

func TestPortInUseIsRetriedThenGivenUp(t *testing.T) {
	a := newNode(t, "a")
	held := holdPort(t, a)
	a.start(false)
	a.tr.waitFor(t, "port-busy", 2)
	held.Close()
	a.waitReady()
	if !strings.Contains(a.log.String(), "UDP port busy, retrying") {
		t.Errorf("log %q", a.log.String())
	}
}

func TestPortNeverFreedReturns1(t *testing.T) {
	a := newNode(t, "a")
	a.timers.PortRetry = 40 * time.Millisecond
	holdPort(t, a)
	a.start(false)
	if code := a.exit(); code != 1 {
		t.Errorf("exit %d", code)
	}
	if !strings.Contains(a.log.String(), fmt.Sprintf("cannot listen on UDP %d: in use", a.port)) {
		t.Errorf("log %q", a.log.String())
	}
}

func TestBadConfigAndWrongProgramExit2(t *testing.T) {
	a := newNode(t, "a")
	a.cfg = map[string]any{"mode": "tun"}
	a.start(false)
	if code := a.exit(); code != 2 {
		t.Errorf("mode tun: exit %d", code)
	}
	b := newNode(t, "b")
	b.fake.SetSelf(warrenfake.Self{Program: "other"})
	// A copy installed under another name has no key access: the program
	// check must come before the derive, or it would wait for ever.
	b.fake.Refuse(warrenfake.OpDerive)
	b.start(false)
	if code := b.exit(); code != 2 {
		t.Errorf("wrong program: exit %d", code)
	}
}

// A wanted name that cannot be resolved is looked up again once its hold is
// over, and the answer reaches the device. Time is fake and every plugin timer
// is an hour, so only the resolver's own wiring can make this happen: the
// alarm must be armed for its next due time, and a finished lookup must plan
// again. Nothing here sleeps or repeats a step.
func TestResolverWiringRetriesAFailedLookupAndAppliesTheAnswer(t *testing.T) {
	a := newNode(t, "a")
	clk := newFakeClockAt(time.Now())
	start := clk.Now()
	a.clock = clk
	tm := testTimers()
	hour := time.Hour
	tm.PendingPoll, tm.SteadyPoll, tm.PublishMin, tm.ReportEvery = hour, hour, hour, hour
	a.timers = tm
	lookups := make(chan string, 8)
	var calls atomic.Int32
	a.lookup = func(_ context.Context, host string) ([]netip.Addr, error) {
		lookups <- host
		if calls.Add(1) == 1 {
			return nil, errors.New("no such host")
		}
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	a.start(true)
	bKey := strings.Repeat("ab", 32)
	body, err := wglink.EncodeBody(bKey, "host-b", []wglink.Candidate{{Addr: "b.test:4242", Kind: wglink.KindConfig}})
	if err != nil {
		t.Fatal(err)
	}
	bID := "ed25519:" + strings.Repeat("b", 8)
	if _, err := a.fake.AddObject(bID, store.Object{APIVersion: "warren/v1", Kind: "Status",
		Metadata: store.Metadata{Name: wglink.AdvertName, Scope: bID}, Body: body}); err != nil {
		t.Fatal(err)
	}
	if host, _ := testwait.Recv(t, lookups, "the first lookup"); host != "b.test" {
		t.Fatalf("looked up %q", host)
	}
	testwait.For(t, "the alarm to be armed for the failed name's next try", func() bool {
		return clk.armedAt(start.Add(wglink.FailureTTL))
	})
	clk.Advance(wglink.FailureTTL)
	testwait.Recv(t, lookups, "the second lookup")
	want := netip.MustParseAddrPort("127.0.0.1:4242")
	testwait.For(t, "the answer to reach the device's candidates", func() bool {
		return slices.Contains(a.h.Bind().Candidates(bKey), want)
	})
}

// Losing the right to publish while running, then learning the node is
// leaving, is 5.13 step 6: the refused publish freezes everything, nothing is
// published while frozen, and when access returns as "leaving" the plugin
// publishes no more. Routes and the channel stay as they were throughout.
func TestPublishRefusedFreezesAndLeavingStopsPublishing(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	var addr atomic.Value
	addr.Store("192.0.2.7")
	a.ifaces = func() ([]wglink.Iface, error) {
		return []wglink.Iface{{Name: "eth0", Up: true, Addrs: []wglink.IfAddr{{Addr: netip.MustParseAddr(addr.Load().(string))}}}}, nil
	}
	a.cfg = map[string]any{"autoEndpoints": true}
	a.timers.IfacePoll = time.Millisecond
	a.start(true)
	b.start(true)
	connect(t, a, b)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "before"); err != nil {
		t.Fatal(err)
	}
	// The advert carries the automatic address with the port that was bound.
	last := a.fake.Puts()[len(a.fake.Puts())-1]
	if !strings.Contains(string(last.Body), fmt.Sprintf("192.0.2.7:%d", a.port)) {
		t.Fatalf("advert %s", last.Body)
	}
	// Publishing is refused, and so is asking who we are: the freeze lasts.
	a.fake.SetLeaving(true)
	a.fake.Refuse(warrenfake.OpPut, warrenfake.OpSelf)
	addr.Store("192.0.2.8")
	a.tr.waitFor(t, "put-refused", 1)
	a.tr.waitFor(t, "frozen", 1)
	puts := len(a.fake.Puts()) // the refused attempt is one of them

	// Frozen: a new advert is wanted and nothing is attempted.
	quiet := func(what string) {
		t.Helper()
		wants, polls := a.tr.count("want"), a.tr.count("poll")
		a.tr.waitFor(t, "want", wants+1)
		a.tr.waitFor(t, "poll", polls+2) // a whole later pass has run
		if n := a.tr.count("put-refused"); n != 1 {
			t.Fatalf("%s: %d refused publishes, want the one", what, n)
		}
		if n := len(a.fake.Puts()); n != puts {
			t.Fatalf("%s: %d puts, want %d", what, n, puts)
		}
	}
	addr.Store("192.0.2.9")
	quiet("frozen")

	// Access is back, and the node is leaving: still nothing is published.
	a.fake.Refuse(warrenfake.OpPut)
	a.tr.waitFor(t, "resumed", 1)
	addr.Store("192.0.2.10")
	quiet("leaving")
	a.waitRoute(b.key(), true)
	if err := roundTrip(c, "after"); err != nil {
		t.Fatal(err)
	}
}

// Run returns only when everything it started has ended: no goroutine of the
// plugin is left to touch the closed device or store.
//
// One part of the run is held as it ends, on a channel, and Run must be seen
// parked on the wait for it before the part is let go. A Run that does not
// wait for it returns instead, which ends the test at once. The test waits for
// the run's own state, never for a time.
func TestRunJoinsEverythingItStarted(t *testing.T) {
	for _, tc := range []struct {
		stall   string
		stalled []string // the nodes held at the stall
		parked  []string // frames of a Run waiting for it
		not     []string // frames that make it a different wait
	}{
		{"store-loop-ended", []string{"a", "b"}, []string{"(*runner).run", "sync.(*WaitGroup).Wait"}, []string{"wgnet.(*Net).Wait", "wglink.(*Resolver).Wait"}},
		{"handoff-ended", []string{"b"}, []string{"wgnet.(*Net).Wait"}, nil},
	} {
		t.Run(tc.stall, func(t *testing.T) { runJoins(t, tc.stall, tc.stalled, tc.parked, tc.not) })
	}
}

func runJoins(t *testing.T, stall string, stalled, parked, not []string) {
	defer joined.SetAfterDone(300 * time.Millisecond)()
	before := goroutineStacks()
	a, b := newNode(t, "a"), newNode(t, "b")
	byName := map[string]*node{"a": a, "b": b}
	var held []*node
	for _, name := range stalled {
		byName[name].stall = stall
		held = append(held, byName[name])
	}
	release := sync.OnceFunc(func() {
		for _, n := range held {
			close(n.hold)
		}
	})
	defer release() // a failed test does not leave the run held
	a.start(true)
	b.start(true)
	connect(t, a, b)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "up"); err != nil {
		t.Fatal(err)
	}
	// Both end at once, so a's end does not let b's channel finish early.
	a.cancel()
	b.cancel()
	for _, n := range held {
		testwait.Closed(t, n.held, n.name+" to reach the stall")
	}
	exited := func() bool {
		for _, n := range held {
			if len(n.done) > 0 {
				return true
			}
		}
		return false
	}
	waiting := func() int {
		count := 0
		for id, block := range goroutineStacks() {
			if _, old := before[id]; old {
				continue
			}
			frames, _, _ := strings.Cut(block, "created by")
			if !slices.ContainsFunc(parked, func(f string) bool { return !strings.Contains(frames, f) }) && !slices.ContainsFunc(not, func(f string) bool { return strings.Contains(frames, f) }) {
				count++
			}
		}
		return count
	}
	testwait.For(t, "Run to wait for the held part or to return", func() bool { return exited() || waiting() >= len(held) })
	if exited() {
		t.Fatal("Run returned while a part of it was still ending")
	}
	release()
	if code := a.exit(); code != 0 {
		t.Errorf("a exited %d", code)
	}
	if code := b.exit(); code != 0 {
		t.Errorf("b exited %d", code)
	}
	if leaked := leakedAfter(before); len(leaked) > 0 {
		t.Fatalf("%d goroutines of the plugin outlived Run:\n%s", len(leaked), strings.Join(leaked, "\n\n"))
	}
}

// goroutineStacks is the stack of every goroutine but the caller's, by id.
func goroutineStacks() map[string]string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	out := map[string]string{}
	for i, block := range strings.Split(string(buf), "\n\n") {
		if i == 0 {
			continue
		}
		id, _, _ := strings.Cut(strings.TrimPrefix(block, "goroutine "), " ")
		out[id] = block
	}
	return out
}

// leakedAfter is the goroutines started since before that still run in the
// plugin's own code. It is exact for what the run counts: those end inside
// sdk/go/lib/joined, whose frames are not scanned.
func leakedAfter(before map[string]string) []string {
	var out []string
	for id, block := range goroutineStacks() {
		if _, old := before[id]; old {
			continue
		}
		frames, creator, _ := strings.Cut(block, "created by")
		if strings.Contains(creator, "_test.go") {
			continue // the test's own goroutines
		}
		if strings.Contains(frames, "internal/wgrun.") || strings.Contains(frames, "internal/wgnet.") {
			out = append(out, block)
		}
	}
	return out
}

// A publish that Warren answered counts as stored until the next view says
// otherwise: the run does not send the same body again while it waits for the
// watch to catch up.
func TestAnsweredPublishCountsAsStored(t *testing.T) {
	d := Deps{}.withDefaults()
	body := []byte(`{"key":"k"}`)
	r := &runner{d: d, inFlight: true, view: View{Own: []byte(`{"key":"old"}`)}, haveView: true, active: true, want: body}
	r.published(pubResult{body: body})
	if r.inFlight {
		t.Error("still in flight")
	}
	if !bytes.Equal(r.view.Own, body) {
		t.Fatalf("the view holds %s after an answered put", r.view.Own)
	}
	now := time.Now()
	p := Publish{Now: now.Add(time.Hour), Min: time.Millisecond, Last: now, Want: r.want, Have: r.view.Own,
		CanPublish: true, HaveView: true}
	if do, _ := p.Decide(); do {
		t.Error("an answered body was published again")
	}
}

// A node's name is the same printable first label in the route list as in the
// advert, whatever the host is called.
func TestSelfNameInTheRouteListIsSanitised(t *testing.T) {
	a := newNode(t, "a")
	a.host = "bad\u200bname.lan" // a zero width space is not printable
	a.start(true)
	a.waitPuts(1)
	if err := a.fake.WaitLink(testwait.Timeout()); err != nil {
		t.Fatal(err)
	}
	if got := a.fake.Self().Name; got != "badname" {
		t.Errorf("the route list names this node %q, want %q", got, "badname")
	}
}
