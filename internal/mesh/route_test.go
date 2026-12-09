package mesh

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	sdklink "github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// cutNode is a node with two links, "tcp" and "alt", whose plugins stop on
// their own: the cutover from tcp to another link.
type cutNode struct {
	*Node
	tcp, alt *tcplink.Link
	stopTCP  context.CancelFunc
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
	c.alt = plugin(ctx, "alt")
	go n.Run(ctx)
	for _, id := range []string{"tcp", "alt"} {
		testwait.For(t, name+" "+id+" up", func() bool { _, up := n.Links()[id].Up(); return up })
	}
	n.SetStreamHandler(func(_ context.Context, _ string, _ *http.Request, c *own.Conn) {
		if peer.AcceptStream(c) == nil {
			_ = c.Close()
		}
	})
	return c
}

// routeOn is the status of from's route to the member on link id.
func (n *cutNode) routeOn(id, member string) string {
	for _, r := range n.Routes() {
		if r.Link == id && r.Member == member {
			return r.Status
		}
	}
	return "none"
}

// checkStreams opens streams from one node to the other: every one must go
// over alt and be taken.
func checkStreams(t *testing.T, ctx context.Context, from, to *cutNode) {
	t.Helper()
	for range 64 {
		if id, _, ok := from.RouteTo(to.Self()); !ok || id != "alt" {
			t.Fatalf("%s routes to %s over %q (%v), want alt", from.Name(), to.Name(), id, ok)
		}
	}
	for range 8 {
		c, err := from.OpenStream(ctx, to.Self(), nil)
		if err != nil {
			t.Fatalf("stream %s to %s: %v", from.Name(), to.Name(), err)
		}
		_ = c.Close()
	}
}

// A Link whose program stops keeps its routes (pinned and learned ones),
// but they carry nothing: a stream goes over the link that carries the
// session, and the routes of a Link that is down are not up. This is the
// cutover of a mesh from tcp to WireGuard: tcp stops on the far node first,
// then on this one, while the other link takes the session.
func TestStreamsFollowTheSessionWhenALinkStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := startCutNode(t, ctx, "laptop"), startCutNode(t, ctx, "server")
	if err := a.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	code, err := a.Invite("", "tcp", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	// The join keeps the tcp routes both ways: the server's to its sponsor,
	// and the laptop's back to the server. Neither link reports them.
	if err := b.Join(ctx, JoinOptions{Code: &code, KeepRoute: true}); err != nil {
		t.Fatal(err)
	}
	a.alt.Client.SetRoutes([]sdklink.Route{{Name: "server", Address: b.alt.Address()}})
	b.alt.Client.SetRoutes([]sdklink.Route{{Name: "laptop", Address: a.alt.Address()}})
	testwait.For(t, "tcp and alt routes identified", func() bool {
		return a.routeOn("tcp", "server") != "none" && a.routeOn("alt", "server") != "none" &&
			b.routeOn("tcp", "laptop") != "none" && b.routeOn("alt", "laptop") != "none"
	})

	// tcp stops on the server: the session moves to alt, while the
	// laptop's own tcp link is still up.
	b.stopTCP()
	onAlt := func(n *cutNode, key string) bool {
		return slices.Equal(n.peer.SessionLinks(key), []string{"alt"})
	}
	testwait.For(t, "the session on alt", func() bool { return onAlt(a, b.Self()) && onAlt(b, a.Self()) })
	testwait.For(t, "the server's tcp route down", func() bool { return b.routeOn("tcp", "laptop") == "link down" })
	checkStreams(t, ctx, a, b)
	checkStreams(t, ctx, b, a)

	// tcp stops on the laptop too: no route on tcp is up, and streams
	// still go over alt.
	a.stopTCP()
	testwait.For(t, "the laptop's tcp route down", func() bool { return a.routeOn("tcp", "server") == "link down" })
	for _, n := range []*cutNode{a, b} {
		for _, r := range n.Routes() {
			if r.Link == "tcp" && r.Status == "up" {
				t.Errorf("%s: tcp route up after tcp stopped: %+v", n.Name(), r)
			}
		}
	}
	testwait.For(t, "the alt routes up", func() bool { return a.routeOn("alt", "server") == "up" && b.routeOn("alt", "laptop") == "up" })
	checkStreams(t, ctx, a, b)
	checkStreams(t, ctx, b, a)
}
