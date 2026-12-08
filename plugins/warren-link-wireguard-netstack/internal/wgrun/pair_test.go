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
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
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

func freeUDPPort(t *testing.T) int {
	t.Helper()
	pc, err := net.ListenPacket("udp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	return pc.LocalAddr().(*net.UDPAddr).Port
}

// node is one plugin and its fake Warren.
type node struct {
	t      *testing.T
	fake   *warrenfake.Fake
	dir    string
	ready  chan Handle
	name   string
	nodeID string
	port   int
	cfg    map[string]any // extra Link config
	timers *Timers
	tr     *counter
	log    *logBuf
	h      Handle
	cancel context.CancelFunc
	done   chan int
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
	return &node{t: t, fake: f, dir: dir, name: name, nodeID: id, port: freeUDPPort(t), timers: testTimers(), log: &logBuf{}}
}

func (n *node) config() []byte {
	c := map[string]any{"listenPort": n.port, "endpoints": []string{fmt.Sprintf("127.0.0.1:%d", n.port)},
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
		Log: slog.New(slog.NewTextHandler(n.log, nil)), Hostname: "host-" + n.name + ".example", Trace: n.tr.hit,
		Ready: func(h Handle) { ready <- h }}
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

func (n *node) waitReady() {
	n.t.Helper()
	n.h, _ = testwait.Recv(n.t, n.ready, n.name+" device")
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
	if len(v.Objects) == 0 {
		to.fake.RemoveObject("Status", from.nodeID, wglink.AdvertName)
	}
	for _, e := range v.Objects {
		if _, err := to.fake.AddObject(e.Signer, e.Object); err != nil {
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
	if ad.Key != a.key() || ad.Name != "host-a" || len(ad.Candidates) != 1 || ad.Candidates[0].Addr != fmt.Sprintf("127.0.0.1:%d", a.port) {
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
	if code := a.stop(); code != 0 {
		t.Fatalf("exit %d", code)
	}
	a.start(true)
	if a.key() != key || a.port != port {
		t.Fatal("a restart changed the key or port")
	}
	// The store already holds the same advert: nothing is published.
	a.tr.waitFor(t, "same", 1)
	if n := len(a.fake.Puts()); n != 1 {
		t.Errorf("a restart published (%d puts)", n)
	}
	a.waitRoute(b.key(), true)
	c := dial(t, a, b.key())
	echoIncoming(t, b)
	if err := roundTrip(c, "again"); err != nil {
		t.Fatal(err)
	}
}

func TestWaitsForTheSocketAndMembership(t *testing.T) {
	a := newNode(t, "a")
	if err := a.fake.WithholdStore(true); err != nil {
		t.Fatal(err)
	}
	a.start(false)
	a.tr.waitFor(t, "waiting", 2)
	assertNothingBound := func() {
		t.Helper()
		pc, err := net.ListenPacket("udp", fmt.Sprintf(":%d", a.port))
		if err != nil {
			t.Fatalf("the UDP port is bound before membership: %v", err)
		}
		pc.Close()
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

	// Membership: it comes up, holds a routes request with no routes, and publishes.
	a.fake.Refuse()
	ready := make(chan struct{})
	go func() { _ = a.fake.WaitLink(testwait.Timeout()); close(ready) }()
	testwait.Closed(t, ready, "a routes request")
	if rs, err := a.fake.WaitRoutes(testwait.Timeout(), func([]warrenfake.Route) bool { return true }); err != nil || len(rs) != 0 {
		t.Errorf("routes %v %v", rs, err)
	}
	a.waitPuts(1)
}

func TestRoamingThroughAForwarder(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("127.0.0.2 is loopback on Linux only")
	}
	a, b := pair(t)
	fwd, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 2)})
	if err != nil {
		t.Skipf("no 127.0.0.2: %v", err)
	}
	t.Cleanup(func() { fwd.Close() })
	fwdAddr := fwd.LocalAddr().(*net.UDPAddr).AddrPort()
	aAddr := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(a.port))
	go func() {
		var bFrom netip.AddrPort
		buf := make([]byte, 65535)
		for {
			n, from, err := fwd.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			if from.Addr().Unmap() == aAddr.Addr() && from.Port() == aAddr.Port() {
				if bFrom.IsValid() {
					_, _ = fwd.WriteToUDPAddrPort(buf[:n], bFrom)
				}
				continue
			}
			bFrom = from
			_, _ = fwd.WriteToUDPAddrPort(buf[:n], aAddr)
		}
	}()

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
	if got := endpointOfB(); got != fmt.Sprintf("127.0.0.1:%d", b.port) {
		t.Fatalf("before: A's endpoint for B is %s", got)
	}
	// B now sends to A through the forwarder (a test-only endpoint set by
	// hand), and speaks first: any packet B gets from A would put its
	// endpoint back on A's own address, as roaming does. A's advert is not
	// republished and nothing else changes. If a packet from A slips in
	// between, the step is repeated.
	puts := len(b.fake.Puts()) + len(a.fake.Puts())
	var stepErr error
	testwait.For(t, "A to see B at the forwarder's address", func() bool {
		if stepErr = b.h.IpcSet(fmt.Sprintf("public_key=%s\nendpoint=%s\n", a.key(), fwdAddr)); stepErr != nil {
			return true
		}
		if _, stepErr = in.Conn.Write([]byte{'r'}); stepErr != nil {
			return true
		}
		one := make([]byte, 1)
		if _, stepErr = io.ReadFull(c, one); stepErr != nil || one[0] != 'r' {
			return true
		}
		return endpointOfB() == fwdAddr.String()
	})
	if stepErr != nil {
		t.Fatal(stepErr)
	}
	// The channel carries on, now through the forwarder both ways.
	if err := roundTrip(c, "after"); err != nil {
		t.Fatal(err)
	}
	// The plan learns it: A tries the forwarder's address first from now on.
	bk := b.key()
	testwait.For(t, "the learned endpoint first in A's set", func() bool {
		cs := a.h.Bind().Candidates(bk)
		return len(cs) > 0 && cs[0] == fwdAddr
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
	b.cfg = map[string]any{"endpoints": []string{dead.LocalAddr().String(), fmt.Sprintf("127.0.0.1:%d", b.port)}}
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

func TestPortInUseIsRetriedThenGivenUp(t *testing.T) {
	a := newNode(t, "a")
	held, err := net.ListenPacket("udp", fmt.Sprintf(":%d", a.port))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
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
	held, err := net.ListenPacket("udp", fmt.Sprintf(":%d", a.port))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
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
	b.start(false)
	if code := b.exit(); code != 2 {
		t.Errorf("wrong program: exit %d", code)
	}
}
