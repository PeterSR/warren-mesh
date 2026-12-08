//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/supapi"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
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

func (n *enode) wantSupState(t *testing.T, program, state string) {
	t.Helper()
	testwait.For(t, program+" is "+state+" under the supervisor", func() bool { return n.d.sup.Status()[program].State == state })
}

func (n *enode) wantApplied(t *testing.T, gen uint64) {
	t.Helper()
	testwait.For(t, "the reconciler applied the generation", func() bool { return n.d.recGen.Load() >= gen })
}

// stubbornPlugin is a Program that ignores TERM until the test releases it,
// so its stop drains for as long as the test wants.
func stubbornPlugin(name string) Manifest {
	return man(object.KindProgram, name, map[string]any{"path": "/bin/sh",
		"args": []string{"-c", `trap '' TERM; while [ ! -e "$WARREN_PROGRAM_DIR/release" ]; do sleep 0.05; done`}})
}

func (n *enode) release(t *testing.T, program string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(n.rt, "programs", program, "release"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

// Stopping the Program that fills a Link takes the Link down once its
// process exits. The guard must not wait for that Link to be up: whether it
// was sampled before or after the plugin went down decides nothing. The
// principal's confirm over a fresh channel is what proves it can still
// reach the node. Starting the Program again still needs its Link up.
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
	// The plugin is its process: its Link goes down when the process has.
	n.wantState("plug", "stopped")
	plugin.exit()
	testwait.For(t, "the Link is down", func() bool { return !n.linkUp("plugl") })
	if !n.pluginsReady(stop) {
		t.Fatal("the stop is not ready once its process and Link are gone")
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

// The stopped Program's Link still carries sessions while its process
// drains, so the principal could confirm over the route the stop removes.
// Ready waits for the process to be gone, however long the drain.
func TestGuardReadyWaitsForStoppedProcess(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, stubbornPlugin("plug"), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	n.wantState("plug", "running")
	plugin := startPluginLink(t, n, "plug", "plugl")

	changes, err := n.d.SetEnabled(context.Background(), "", "plug", false)
	if err != nil {
		t.Fatal(err)
	}
	stop := changes[0].Generation
	n.wantApplied(t, stop)
	n.wantSupState(t, "plug", supervisor.StateStopping)
	for range 20 {
		if n.pluginsReady(stop) {
			t.Fatal("ready while the stopped plugin's process still runs and its Link is up")
		}
	}
	n.release(t, "plug")
	n.wantSupState(t, "plug", supervisor.StateStopped)
	plugin.exit()
	testwait.For(t, "the Link is down", func() bool { return !n.linkUp("plugl") })
	if !n.pluginsReady(stop) {
		t.Fatal("not ready after the process exited")
	}
}

// A Program deleted by the generation is waited for the same way.
func TestGuardReadyWaitsForDeletedProcess(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, stubbornPlugin("plug"), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	n.wantState("plug", "running")
	plugin := startPluginLink(t, n, "plug", "plugl")

	// The Link left without its Program is reported, but the delete committed.
	res, err := n.d.Delete(context.Background(), "", []ObjectRef{{object.KindProgram, "plug"}})
	if len(res) != 1 || res[0].Generation == 0 {
		t.Fatalf("delete: %+v %v", res, err)
	}
	del := res[0].Generation
	n.wantApplied(t, del)
	n.wantSupState(t, "plug", supervisor.StateStopping)
	for range 20 {
		if n.pluginsReady(del) {
			t.Fatal("ready while the deleted plugin's process still runs")
		}
	}
	n.release(t, "plug")
	testwait.For(t, "the process is gone", func() bool { return !supapi.IsLive(n.d.sup.Status()["plug"]) })
	plugin.exit()
	testwait.For(t, "the Link is down", func() bool { return !n.linkUp("plugl") })
	if !n.pluginsReady(del) {
		t.Fatal("not ready after the process exited")
	}
}

// A Link edited together with its filler's stop, or while its filler is
// already stopped, is not waited for: nothing fills it.
func TestGuardReadyLinkEditOfStoppedFiller(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, prog("plug", sleeperExe), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	n.wantState("plug", "running")
	plugin := startPluginLink(t, n, "plug", "plugl")

	stopped := prog("plug", sleeperExe)
	stopped.Spec = json.RawMessage(`{"path":` + strconv.Quote(sleeperExe) + `,"args":[],"enabled":false}`)
	res := apply(t, n.d, stopped, man(object.KindLink, "plugl", map[string]any{"program": "plug", "priority": 1}))
	last := res[len(res)-1].Generation
	n.wantApplied(t, last)
	n.wantState("plug", "stopped")
	plugin.exit()
	testwait.For(t, "the Link is down", func() bool { return !n.linkUp("plugl") })
	for _, c := range res {
		if !n.pluginsReady(c.Generation) {
			t.Fatalf("%s/%s edited with its filler stopped is not ready", c.Kind, c.Name)
		}
	}

	// Later, with the filler still stopped.
	res = apply(t, n.d, man(object.KindLink, "plugl", map[string]any{"program": "plug", "priority": 2}))
	n.wantApplied(t, res[0].Generation)
	if !n.pluginsReady(res[0].Generation) {
		t.Fatal("a Link edit with its filler stopped is not ready")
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
