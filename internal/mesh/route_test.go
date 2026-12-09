package mesh

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	sdklink "github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// cutNode is a node with two links, "tcp" and "wg", whose tcp plugin and dial
// loop stop on their own: the cutover from tcp to another link. "wg" sorts
// after "tcp", as wireguard-netstack does.
type cutNode struct {
	*Node
	tcp, wg *tcplink.Link
	stopTCP context.CancelFunc
	stopRun context.CancelFunc
}

func startCutNode(t *testing.T, ctx context.Context, name string) *cutNode {
	t.Helper()
	root, err := os.MkdirTemp("", "wm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	runtime := filepath.Join(root, "r")
	n, err := Open(Config{StateDir: filepath.Join(root, "s"), RuntimeDir: runtime, Log: quietLog().With("node", name)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	c := &cutNode{Node: n}
	plugin := func(ctx context.Context, id string) *tcplink.Link {
		sock, err := n.AddLink(ctx, id, id, filepath.Join(runtime, "programs", id))
		if err != nil {
			t.Fatal(err)
		}
		l, err := tcplink.Listen(ctx, sock, name, "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go l.Run(ctx)
		return l
	}
	tctx, stop := context.WithCancel(ctx)
	c.tcp, c.stopTCP = plugin(tctx, "tcp"), stop
	c.wg = plugin(ctx, "wg")
	rctx, stopRun := context.WithCancel(ctx)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		n.Run(rctx)
	}()
	c.stopRun = func() {
		stopRun()
		<-runDone
	}
	for _, id := range []string{"tcp", "wg"} {
		testwait.For(t, name+" "+id+" up", func() bool { _, up := n.Links()[id].Up(); return up })
	}
	n.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c *own.Conn) {
		if peer.AcceptStream(c) == nil {
			_ = c.Close()
		}
	})
	return c
}

// cutPair is a laptop and a server it sponsored. The join keeps the tcp
// routes both ways (the server's to its sponsor, the laptop's back to the
// server), which neither link reports, and each node's wg link reports the
// other's wg address.
func cutPair(t *testing.T, ctx context.Context) (a, b *cutNode) {
	t.Helper()
	a, b = startCutNode(t, ctx, "laptop"), startCutNode(t, ctx, "server")
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Join(ctx, JoinOptions{Code: &code, KeepRoute: true}); err != nil {
		t.Fatal(err)
	}
	a.wg.Client.SetRoutes([]sdklink.Route{{Name: "server", Address: b.wg.Address()}})
	b.wg.Client.SetRoutes([]sdklink.Route{{Name: "laptop", Address: a.wg.Address()}})
	testwait.For(t, "tcp and wg routes identified", func() bool {
		return a.routeOn("tcp", "server") != "none" && a.routeOn("wg", "server") != "none" &&
			b.routeOn("tcp", "laptop") != "none" && b.routeOn("wg", "laptop") != "none"
	})
	return a, b
}

// routeOn is the status Routes shows for n's route to the member on link id.
func (n *cutNode) routeOn(id, member string) string {
	for _, r := range n.Routes() {
		if r.Link == id && r.Member == member {
			return r.Status
		}
	}
	return "none"
}

// stored is the status n keeps for the route k, apart from what Routes shows.
func (n *Node) stored(k routeKey) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if st := n.routes[k]; st != nil {
		return st.status
	}
	return "none"
}

func (n *Node) probeKey(k routeKey) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if st := n.routes[k]; st != nil {
		return st.key
	}
	return ""
}

// stopCutTCP waits for both the link report and the remote listener to go away.
func stopCutTCP(t *testing.T, ctx context.Context, n *cutNode) {
	t.Helper()
	n.stopTCP()
	testwait.For(t, n.Name()+" tcp link down and listener closed", func() bool {
		if _, up := n.Links()["tcp"].Up(); up {
			return false
		}
		var dialer net.Dialer
		c, err := dialer.DialContext(ctx, "tcp", n.tcp.Address())
		if err != nil {
			return true
		}
		_ = c.Close()
		return false
	})
}

func assertFailedRoute(t *testing.T, n *Node, k routeKey) {
	t.Helper()
	n.mu.Lock()
	failedAt := n.routes[k].failedAt
	n.mu.Unlock()
	if failedAt.IsZero() {
		t.Fatalf("the first stream did not record a failed dial to %v", k)
	}
}

// openStreams opens count streams from one node to the other; every one must
// be taken.
func openStreams(t *testing.T, ctx context.Context, from, to *cutNode, count int) {
	t.Helper()
	for range count {
		c, err := from.OpenStream(ctx, to.Self(), nil)
		if err != nil {
			t.Fatalf("stream %s to %s: %v", from.Name(), to.Name(), err)
		}
		_ = c.Close()
	}
}

// checkStreams checks that streams from one node to the other go over wg
// first, and are taken.
func checkStreams(t *testing.T, ctx context.Context, from, to *cutNode) {
	t.Helper()
	for range 64 {
		if id, _, ok := from.RouteTo(to.Self()); !ok || id != "wg" {
			t.Fatalf("%s routes to %s over %q (%v), want wg", from.Name(), to.Name(), id, ok)
		}
	}
	openStreams(t, ctx, from, to, 8)
}

// A Link whose program stops keeps its routes (pinned and learned ones),
// but they carry nothing: a stream goes over the link that carries the
// session, and the routes of a Link that is down are not up. This is the
// cutover of a mesh from tcp to WireGuard: tcp stops on the far node first,
// then on this one, while the other link takes the session.
func TestStreamsFollowTheSessionWhenALinkStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	aTCP := routeKey{"tcp", b.tcp.Address()}
	bTCP := routeKey{"tcp", a.tcp.Address()}

	// tcp stops on the server: the session moves to wg, while the
	// laptop's own tcp link is still up and its tcp route to the server
	// waits, up, behind the session.
	b.stopTCP()
	onWG := func(n *cutNode, key string) bool {
		return slices.Equal(n.peer.SessionLinks(key), []string{"wg"})
	}
	testwait.For(t, "the session on wg", func() bool { return onWG(a, b.Self()) && onWG(b, a.Self()) })
	testwait.For(t, "the server's tcp route down", func() bool { return b.routeOn("tcp", "laptop") == "link down" })
	testwait.For(t, "the server's tcp route stored down", func() bool { return b.stored(bTCP) == "link down" })
	testwait.For(t, "the laptop's tcp route waiting", func() bool { return a.stored(aTCP) == "up" })
	checkStreams(t, ctx, a, b)
	checkStreams(t, ctx, b, a)

	// tcp stops on the laptop too: no route on tcp is up, and streams
	// still go over wg.
	a.stopTCP()
	testwait.For(t, "the laptop's tcp route down", func() bool { return a.routeOn("tcp", "server") == "link down" })
	testwait.For(t, "the laptop's tcp route stored down", func() bool { return a.stored(aTCP) == "link down" })
	for _, n := range []*cutNode{a, b} {
		for _, r := range n.Routes() {
			if r.Link == "tcp" && r.Status == "up" {
				t.Errorf("%s: tcp route up after tcp stopped: %+v", n.Name(), r)
			}
		}
	}
	testwait.For(t, "the wg routes up", func() bool { return a.routeOn("wg", "server") == "up" && b.routeOn("wg", "laptop") == "up" })
	checkStreams(t, ctx, a, b)
	checkStreams(t, ctx, b, a)
}

// A route whose address died after it was identified stays up while a
// session to its member runs over another route of the same link, and can
// come first: a stream goes on to the next route when it fails on the way.
func TestStreamSkipsADeadAddressOnTheSessionLink(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	// The laptop's wg link also lists the server at the server's tcp
	// address, which dies with tcp. "127.0.0.1:..." sorts before
	// "localhost:...", so the dead route comes first among equals.
	_, port, err := net.SplitHostPort(b.wg.Address())
	if err != nil {
		t.Fatal(err)
	}
	live, dead := routeKey{"wg", "localhost:" + port}, routeKey{"wg", b.tcp.Address()}
	a.wg.Client.SetRoutes([]sdklink.Route{{Name: "server", Address: live.address}, {Name: "server", Address: dead.address}})
	testwait.For(t, "both wg routes identified", func() bool {
		return a.probeKey(live) == b.Self() && a.probeKey(dead) == b.Self()
	})
	stopCutDials(t, a, b)
	stopCutTCP(t, ctx, b)
	stopCutTCP(t, ctx, a)
	// Dial the session on the live address without restarting route probes.
	s, err := a.peer.Connect(peer.WithVia(ctx, live.link), a.Links()[live.link], live.address, b.Self())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := a.peer.SessionLinks(b.Self()); !slices.Equal(got, []string{live.link}) {
		t.Fatalf("session links = %v, want [%s]", got, live.link)
	}
	a.mu.Lock()
	a.routes[dead].status, a.routes[live].status = "up", "up"
	a.mu.Unlock()
	assertRouteOrder(t, a, b, dead, live)
	openStreams(t, ctx, a, b, 1)
	assertFailedRoute(t, a.Node, dead)
	openStreams(t, ctx, a, b, 7)
}

// Just after the far node stops a link, before the session has moved, the
// route on that link can still come first: a stream goes on to the next
// route. The dial loops are stopped, which holds the window open.
func TestStreamFallsThroughJustAfterALinkStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	tcp, wg := orderCutRoutes(t, a, b)
	stopCutTCP(t, ctx, b)
	assertRouteOrder(t, a, b, tcp, wg)
	openStreams(t, ctx, a, b, 1)
	assertFailedRoute(t, a.Node, tcp)
	openStreams(t, ctx, a, b, 7)
}

// The routes a channel tries are those on a link that is up, an up route
// first, the rest by link and address, the same on every call. Routes shows
// a route of a link that is down as down at once, whatever it last stored; a
// look at such a route stores "link down" and keeps its backoff, and a link
// that comes back clears the stored "link down".
func TestRoutesToOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root, err := os.MkdirTemp("", "wm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	runtime := filepath.Join(root, "r")
	var elapsed atomic.Int64
	start := time.Now()
	n, err := Open(Config{
		StateDir: filepath.Join(root, "s"), RuntimeDir: runtime, Log: quietLog(),
		Now: func() time.Time { return start.Add(time.Duration(elapsed.Load())) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	// Not run: nothing dials, so the states set below stay. "down" has no
	// plugin and sorts before "up".
	if _, err := n.AddLink(ctx, "down", "down", filepath.Join(runtime, "programs", "down")); err != nil {
		t.Fatal(err)
	}
	sock, err := n.AddLink(ctx, "up", "up", filepath.Join(runtime, "programs", "up"))
	if err != nil {
		t.Fatal(err)
	}
	l, err := tcplink.Listen(ctx, sock, "me", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	reported := []sdklink.Route{{Address: "10.0.0.2:1"}, {Address: "10.0.0.3:1"}, {Address: "10.0.0.4:1"}, {Address: "10.0.0.5:1"}}
	l.Client.SetRoutes(reported)
	go l.Run(ctx)
	testwait.For(t, "the routes reported", func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		return len(n.routes) == len(reported)
	})
	const member, other = "member-key", "other-key"
	n.mu.Lock()
	for k, st := range map[routeKey]routeState{
		{"down", "10.0.0.1:1"}: {key: member, status: "up"},
		{"up", "10.0.0.2:1"}:   {key: member, status: "up"},
		{"up", "10.0.0.3:1"}:   {key: member, status: "lost"},
		{"up", "10.0.0.4:1"}:   {key: member, status: "up"},
		{"up", "10.0.0.5:1"}:   {key: other, status: "up"},
	} {
		if n.routes[k] == nil {
			n.routes[k] = &routeState{}
		}
		n.routes[k].key, n.routes[k].status = st.key, st.status
	}
	n.mu.Unlock()

	want := []routeKey{{"up", "10.0.0.2:1"}, {"up", "10.0.0.4:1"}, {"up", "10.0.0.3:1"}}
	for range 64 {
		if got := n.routesTo(member); !slices.Equal(got, want) {
			t.Fatalf("routesTo = %v, want %v", got, want)
		}
	}
	n.mu.Lock()
	n.routes[want[0]].failedAt = start
	n.mu.Unlock()
	demoted := []routeKey{want[1], want[0], want[2]}
	elapsed.Store(int64(29 * time.Second))
	if got := n.routesTo(member); !slices.Equal(got, demoted) {
		t.Fatalf("routesTo after 29 seconds = %v, want %v", got, demoted)
	}
	elapsed.Store(int64(30 * time.Second))
	if got := n.routesTo(member); !slices.Equal(got, want) {
		t.Fatalf("routesTo after 30 seconds = %v, want %v", got, want)
	}
	if id, addr, ok := n.RouteTo(member); !ok || id != "up" || addr != "10.0.0.2:1" {
		t.Fatalf("RouteTo = %s %s %v, want up 10.0.0.2:1", id, addr, ok)
	}
	if _, _, ok := n.RouteTo("nobody"); ok {
		t.Fatal("a route to a key no route led to")
	}

	down := routeKey{"down", "10.0.0.1:1"}
	for _, r := range n.Routes() {
		if r.Link == "down" && r.Status != "link down" {
			t.Errorf("route of a link that is down shows %q", r.Status)
		}
		if r.Link == "up" && r.Status == "link down" {
			t.Errorf("route of a link that is up shows %q", r.Status)
		}
	}
	if got := n.stored(down); got != "up" {
		t.Errorf("stored status of the route of a link that is down = %q, want it kept", got)
	}

	// A look at the route of a link that is down stores so, and keeps a
	// later time of its backoff: a link that flaps does not cut it short.
	backoff := n.cfg.Now().Add(10 * time.Minute)
	n.mu.Lock()
	n.routes[down].next = backoff
	n.mu.Unlock()
	n.dialPeer(ctx, down)
	n.mu.Lock()
	next := n.routes[down].next
	n.mu.Unlock()
	if got := n.stored(down); got != "link down" {
		t.Errorf("stored status after a look with the link down = %q, want link down", got)
	}
	if !next.Equal(backoff) {
		t.Errorf("next look at %v, want the backoff's %v kept", next, backoff)
	}

	// A late probe can store "link down" after the link has come back.
	up := routeKey{"up", "10.0.0.3:1"}
	n.mu.Lock()
	n.routes[up].status = "link down"
	n.mu.Unlock()
	routes := n.Routes()
	i := slices.IndexFunc(routes, func(r Route) bool { return r.Link == up.link && r.Address == up.address })
	if i < 0 || routes[i].Status != "" {
		t.Errorf("routes = %v, want %v with empty status while its link is up", routes, up)
	}

	// The next route report clears the stored status too.
	n.setRoutes("up", []linkapi.Route{{Address: "10.0.0.2:1"}, {Address: "10.0.0.3:1"}, {Address: "10.0.0.4:1"}, {Address: "10.0.0.5:1"}})
	if got := n.stored(up); got != "" {
		t.Errorf("stored status after the link came back = %q, want none", got)
	}
}
