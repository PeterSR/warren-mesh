package mesh

import (
	"context"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	sdklink "github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func stopCutDials(t *testing.T, nodes ...*cutNode) {
	t.Helper()
	for _, n := range nodes {
		n.stopRun()
	}
	for _, n := range nodes {
		testwait.For(t, n.Name()+" has no sessions or dials", func() bool {
			if len(n.PeersUp()) != 0 {
				return false
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			for _, st := range n.routes {
				if st.inflight {
					return false
				}
			}
			return true
		})
	}
}

func assertRouteOrder(t *testing.T, a, b *cutNode, want ...routeKey) {
	t.Helper()
	if got := a.routesTo(b.Self()); !slices.Equal(got, want) {
		t.Fatalf("routes to %s = %v, want %v", b.Name(), got, want)
	}
}

func orderCutRoutes(t *testing.T, a, b *cutNode) (tcp, wg routeKey) {
	t.Helper()
	stopCutDials(t, a, b)
	tcp, wg = routeKey{"tcp", b.tcp.Address()}, routeKey{"wg", b.wg.Address()}
	a.mu.Lock()
	a.routes[tcp].status, a.routes[wg].status = "up", "up"
	a.mu.Unlock()
	assertRouteOrder(t, a, b, tcp, wg)
	return tcp, wg
}

func countingHandler(n *cutNode, calls *atomic.Int32, refuse bool) {
	n.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c *own.Conn) {
		calls.Add(1)
		defer c.Close()
		if refuse {
			peer.RefuseStream(c, http.StatusForbidden, "refused", "no")
			return
		}
		_ = peer.AcceptStream(c)
	})
}

func TestCancelledStreamKeepsRouteOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	tcp, wg := orderCutRoutes(t, a, b)
	openStreams(t, ctx, a, b, 1)

	cancelled, stop := context.WithCancel(ctx)
	stop()
	c, err := a.OpenStream(cancelled, b.Self(), nil)
	if c != nil {
		_ = c.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("OpenStream error = %v, want context.Canceled", err)
	}
	assertRouteOrder(t, a, b, tcp, wg)
}

func TestRefusalIsNotRetriedOnAnotherRoute(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	var calls atomic.Int32
	countingHandler(b, &calls, true)
	orderCutRoutes(t, a, b)
	c, err := a.OpenStream(ctx, b.Self(), nil)
	if c != nil {
		_ = c.Close()
	}
	if !upgrade.IsCode(err, "refused") {
		t.Fatalf("err = %v, want refused", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("the member's handler ran %d times, want 1", got)
	}
}

func TestDropAfterOpenIsNotRetried(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	var calls atomic.Int32
	b.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c *own.Conn) {
		calls.Add(1)
		_ = c.Close()
	})
	orderCutRoutes(t, a, b)
	c, err := a.OpenStream(ctx, b.Self(), nil)
	if c != nil {
		_ = c.Close()
	}
	if err == nil {
		t.Fatal("a dropped open succeeded")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("the member's handler ran %d times, want 1", got)
	}
}

func TestAnotherKeyNeverGetsTheStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	c := startCutNode(t, ctx, "other")
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Join(ctx, JoinOptions{Code: &code}); err != nil {
		t.Fatal(err)
	}
	var bCalls, cCalls atomic.Int32
	countingHandler(b, &bCalls, false)
	countingHandler(c, &cCalls, false)
	wrong := routeKey{"wg", c.wg.Address()}
	a.wg.Client.SetRoutes([]sdklink.Route{{Name: "server", Address: b.wg.Address()}, {Name: "other", Address: wrong.address}})
	testwait.For(t, "the other's wg route identified", func() bool { return a.probeKey(wrong) == c.Self() })
	stopCutDials(t, a, b, c)
	tcp, wg := routeKey{"tcp", b.tcp.Address()}, routeKey{"wg", b.wg.Address()}
	a.mu.Lock()
	a.routes[tcp].status, a.routes[wg].status = "", ""
	a.routes[wrong].key, a.routes[wrong].status = b.Self(), "up"
	a.mu.Unlock()
	assertRouteOrder(t, a, b, wrong, tcp, wg)
	openStreams(t, ctx, a, b, 4)
	if got := cCalls.Load(); got != 0 {
		t.Fatalf("the other member got %d streams meant for the server", got)
	}
	if got := bCalls.Load(); got != 4 {
		t.Fatalf("the server got %d streams, want 4", got)
	}
}

// tarpitNetwork lets one address hang until the SDK link's dial times out.
// Both addresses reach the same member once the tarpit recovers.
type tarpitNetwork struct {
	pit, live string
	attempts  atomic.Int32
	recovered atomic.Bool
}

func (n *tarpitNetwork) Dial(ctx context.Context, address string) (net.Conn, error) {
	if address == n.pit {
		n.attempts.Add(1)
		if !n.recovered.Load() {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}
	var dialer net.Dialer
	return dialer.DialContext(ctx, "tcp", n.live)
}

func TestAFailedRouteIsTriedLastForAWhile(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := cutPair(t, ctx)
	stopCutDials(t, a, b)
	a.RemoveLink("tcp")
	a.RemoveLink("wg")

	const id = "tarpit"
	pit, live := routeKey{id, "127.0.0.1:1"}, routeKey{id, "localhost:1"}
	sock, err := a.AddLink(ctx, id, id, filepath.Join(a.cfg.RuntimeDir, "programs", id))
	if err != nil {
		t.Fatal(err)
	}
	network := &tarpitNetwork{pit: pit.address, live: b.wg.Address()}
	plugin := &sdklink.Client{
		Socket: sock, Self: sdklink.Self{Name: a.Name(), Address: a.wg.Address()}, Net: network,
		DialTimeout: testwait.Scale(250 * time.Millisecond),
	}
	plugin.SetRoutes([]sdklink.Route{{Address: pit.address}, {Address: live.address}})
	go plugin.Run(ctx)
	testwait.For(t, "both routes reported on the tarpit link", func() bool {
		_, up := a.Links()[id].Up()
		return up && a.stored(pit) != "none" && a.stored(live) != "none"
	})
	a.mu.Lock()
	for _, k := range []routeKey{pit, live} {
		a.routes[k].key, a.routes[k].status = b.Self(), "up"
	}
	a.routes[pit].back = time.Minute
	a.routes[pit].next = a.cfg.Now().Add(time.Minute)
	before := *a.routes[pit]
	a.mu.Unlock()

	assertRouteOrder(t, a, b, pit, live)
	openStreams(t, ctx, a, b, 1)
	assertRouteOrder(t, a, b, live, pit)
	openStreams(t, ctx, a, b, 3)
	if got := network.attempts.Load(); got != 1 {
		t.Fatalf("the tarpit was dialled %d times, want 1", got)
	}
	a.mu.Lock()
	after := *a.routes[pit]
	a.mu.Unlock()
	if after.failedAt.IsZero() {
		t.Fatal("the timed-out dial did not mark the route")
	}
	after.failedAt = before.failedAt
	if after != before {
		t.Fatalf("timed-out route state = %+v, want %+v apart from the failure mark", after, before)
	}

	// With both routes marked, the first route can be tried again and recover.
	network.recovered.Store(true)
	a.mu.Lock()
	a.routes[live].failedAt = a.cfg.Now()
	a.mu.Unlock()
	assertRouteOrder(t, a, b, pit, live)
	openStreams(t, ctx, a, b, 1)
	a.mu.Lock()
	failedAt := a.routes[pit].failedAt
	a.mu.Unlock()
	if !failedAt.IsZero() {
		t.Fatalf("the successful stream left the route marked at %v", failedAt)
	}
}
