//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// pluginLink is an in-process Link plugin on a program's link socket whose
// exit the test controls.
type pluginLink struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func startPluginLink(t *testing.T, n *enode, program, link string) *pluginLink {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	l, err := tcplink.Listen(ctx, filepath.Join(n.rt, "programs", program, "link.sock"), n.name, "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	p := &pluginLink{cancel: cancel}
	p.wg.Go(func() { l.Run(ctx) })
	t.Cleanup(p.exit)
	testwait.For(t, "the plugin's Link is up", func() bool { return n.linkUp(link) })
	return p
}

func (p *pluginLink) exit() {
	p.cancel()
	p.wg.Wait()
}

func (n *enode) linkUp(link string) bool {
	srv := n.d.Node().Links()[link]
	if srv == nil {
		return false
	}
	_, up := srv.Up()
	return up
}

// pluginsReady asks the guard's readiness question about a generation.
func (n *enode) pluginsReady(gen uint64) bool {
	return n.d.guardPluginsReady(&store.Guard{Gen: gen})
}

func (n *enode) wantApplied(t *testing.T, gen uint64) {
	t.Helper()
	testwait.For(t, "the reconciler applied the generation", func() bool { return n.d.recGen.Load() >= gen })
}

// Stopping the Program that fills a Link takes the Link down. The guard must
// not wait for that Link to be up: whether it was sampled before or after the
// plugin exited decides nothing, and the principal's confirm over a fresh
// channel is what proves it can still reach the node. Starting the Program
// again still needs its Link up.
func TestGuardReadyIgnoresLinkOfStoppedProgram(t *testing.T) {
	n := meshOf(t, "solo")[0]
	ctx := context.Background()
	apply(t, n.d, prog("plug", sleeperExe), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	n.wantState("plug", "running")
	plugin := startPluginLink(t, n, "plug", "plugl")

	changes, err := n.d.SetEnabled(ctx, "", "plug", false)
	if err != nil || len(changes) != 1 || changes[0].Generation == 0 {
		t.Fatalf("stop: %+v %v", changes, err)
	}
	stop := changes[0].Generation
	n.wantApplied(t, stop)
	n.wantState("plug", "stopped")

	// Sampled before the plugin exited.
	if !n.pluginsReady(stop) {
		t.Fatal("the stop is not ready while the Link is still up")
	}
	// Sampled after: the Link is down because the Program was stopped.
	plugin.exit()
	testwait.For(t, "the Link is down", func() bool { return !n.linkUp("plugl") })
	if !n.pluginsReady(stop) {
		t.Fatal("the stop is not ready once its Link went down")
	}

	// Starting it again must still see the Link up before it is ready.
	changes, err = n.d.SetEnabled(ctx, "", "plug", true)
	if err != nil || len(changes) != 1 || changes[0].Generation == 0 {
		t.Fatalf("start: %+v %v", changes, err)
	}
	start := changes[0].Generation
	n.wantApplied(t, start)
	n.wantState("plug", "running")
	if n.pluginsReady(start) {
		t.Fatal("the start is ready with its Link down")
	}
	startPluginLink(t, n, "plug", "plugl")
	if !n.pluginsReady(start) {
		t.Fatal("the start is not ready with its Link up")
	}
}

// A Program that stays enabled and is changed (here, its arguments) with its
// Link down is not ready: the guard still catches a change that broke the
// route.
func TestGuardReadyNeedsLinkOfEnabledProgram(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, prog("plug", sleeperExe), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	n.wantState("plug", "running")
	plugin := startPluginLink(t, n, "plug", "plugl")

	res := apply(t, n.d, prog("plug", sleeperExe, "changed"))
	gen := res[0].Generation
	n.wantApplied(t, gen)
	plugin.exit()
	testwait.For(t, "the Link is down", func() bool { return !n.linkUp("plugl") })
	if n.pluginsReady(gen) {
		t.Fatal("a changed enabled Program is ready with its Link down")
	}
}
