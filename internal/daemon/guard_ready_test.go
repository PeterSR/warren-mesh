//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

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
func stubbornPlugin(name string, extra ...string) Manifest {
	return man(object.KindProgram, name, map[string]any{"path": "/bin/sh", "stopTimeout": "10m",
		"args": append([]string{"-c", `trap '' TERM; while [ ! -e "$WARREN_PROGRAM_DIR/release" ]; do sleep 0.05; done`, "sh"}, extra...)})
}

// startStubbornPlugin applies a stubborn Program as the filler of a Link and
// waits for it to run. The reconciler runs between the objects of one apply,
// so a Program applied together with its Link may start first, without the
// Link's settings, and then be stopped for the spec that has them: a stop a
// stubborn plugin never finishes. So the Program goes in disabled with its
// Link, and is enabled by an apply of its own, with nothing left to change.
func startStubbornPlugin(t *testing.T, n *enode, name, link string) {
	t.Helper()
	off := stubbornPlugin(name)
	off.Spec = json.RawMessage(`{"enabled":false,"path":"/bin/sh"}`)
	apply(t, n.d, off, man(object.KindLink, link, map[string]any{"program": name}))
	apply(t, n.d, stubbornPlugin(name))
	n.wantState(name, "running")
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
	startStubbornPlugin(t, n, "plug", "plugl")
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
	// A guard that misses its ready deadline now says why.
	if why := n.d.explainGuard(&store.Guard{Gen: stop}); why != "plug still stopping" {
		t.Fatalf("the rollback reason is %q", why)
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
	startStubbornPlugin(t, n, "plug", "plugl")
	plugin := startPluginLink(t, n, "plug", "plugl")

	// The Link left without its Program is reported, but the delete committed.
	res, err := n.d.Delete(context.Background(), "", []ObjectRef{{object.KindProgram, "plug"}})
	if len(res) != 1 || res[0].Generation == 0 {
		t.Fatalf("delete: %+v %v", res, err)
	}
	del := res[0].Generation
	n.wantApplied(t, del)
	// A removed Program always gets the supervisor's fixed 20 s grace before
	// its KILL; the samples below take milliseconds, so they stay inside it.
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

// freeze stops the test supervisor process so its report stays as it is
// until the returned thaw runs.
func (n *enode) freeze(t *testing.T) (thaw func()) {
	t.Helper()
	if err := n.sup.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	thaw = func() { once.Do(func() { _ = n.sup.Process.Signal(syscall.SIGCONT) }) }
	t.Cleanup(thaw)
	return thaw
}

// Until the supervisor has seen the change, its report still shows the old
// process of an edited Program, which still serves the Link. Ready needs the
// report to carry the new spec running.
func TestGuardReadyNeedsNewSpecRunning(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, prog("plug", sleeperExe), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	n.wantState("plug", "running")
	startPluginLink(t, n, "plug", "plugl")
	old := n.d.sup.Status()["plug"].Spec
	if old == "" {
		t.Fatal("the running plugin has no spec digest")
	}

	thaw := n.freeze(t)
	res := apply(t, n.d, prog("plug", sleeperExe, "changed"))
	gen := res[0].Generation
	n.wantApplied(t, gen)
	for range 20 {
		if got := n.d.sup.Status()["plug"]; got.Spec != old {
			t.Fatalf("the frozen supervisor's report changed: %+v", got)
		}
		if n.pluginsReady(gen) {
			t.Fatal("ready on the old process's report")
		}
	}
	thaw()
	testwait.For(t, "the new spec runs and is ready", func() bool { return n.pluginsReady(gen) })
	if got := n.d.sup.Status()["plug"]; got.Spec == old || got.State != supervisor.StateRunning {
		t.Fatalf("ready without the new spec running: %+v", got)
	}
}

// An edit that leaves the Program unable to start (here, no executable)
// drops it from the supervisor's desired set and is never ready, even
// while its old report and its Link still look fine.
func TestGuardReadyNeverForProgramThatCannotStart(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, prog("plug", sleeperExe), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	n.wantState("plug", "running")
	startPluginLink(t, n, "plug", "plugl")

	thaw := n.freeze(t)
	res := apply(t, n.d, prog("plug", filepath.Join(n.root, "missing-plugin")))
	gen := res[0].Generation
	n.wantApplied(t, gen)
	if n.pluginsReady(gen) {
		t.Fatal("ready on the old process's report")
	}
	thaw()
	testwait.For(t, "the old process is stopped", func() bool { return !supapi.IsLive(n.d.sup.Status()["plug"]) })
	if !n.linkUp("plugl") {
		t.Fatal("the test's Link should still be up")
	}
	if n.pluginsReady(gen) {
		t.Fatal("a Program that cannot start is ready")
	}
}

// An edit of a Link filler stops its old process before the new spec starts,
// so it drains like a stop, and a guard that waits on it says so.
func TestGuardReadyExplainsDrainingOldSpec(t *testing.T) {
	n := meshOf(t, "solo")[0]
	startStubbornPlugin(t, n, "plug", "plugl")
	startPluginLink(t, n, "plug", "plugl")

	res := apply(t, n.d, stubbornPlugin("plug", "edited"))
	gen := res[0].Generation
	n.wantApplied(t, gen)
	n.wantSupState(t, "plug", supervisor.StateStopping)
	for range 20 {
		if n.pluginsReady(gen) {
			t.Fatal("ready while the old process of the edited plugin still drains")
		}
	}
	if why := n.d.explainGuard(&store.Guard{Gen: gen}); why != "plug old spec still stopping" {
		t.Fatalf("the rollback reason is %q", why)
	}
	n.release(t, "plug")
	// The new spec exits at once on the release file, so only the old
	// process going away is asserted.
	testwait.For(t, "the old process is gone", func() bool { return n.d.explainGuard(&store.Guard{Gen: gen}) == "" })
}

// A crash-looping filler reports "failed" between restarts. A supervisor pass
// that has not seen the disable may still restart it, so that report does
// not count as gone: the guard waits for a pass that saw the change.
func TestGuardReadyCrashLoopingFillerNeedsFreshPass(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, prog("plug", "/bin/false"), man(object.KindLink, "plugl", map[string]any{"program": "plug"}))
	var thaw func()
	testwait.For(t, "the supervisor reports the crash loop's failed state while frozen", func() bool {
		thaw = n.freeze(t)
		if n.d.sup.Status()["plug"].State == supervisor.StateFailed {
			return true
		}
		thaw()
		return false
	})
	changes, err := n.d.SetEnabled(context.Background(), "", "plug", false)
	if err != nil {
		t.Fatal(err)
	}
	gen := changes[0].Generation
	n.wantApplied(t, gen)
	if n.pluginsReady(gen) {
		t.Fatal("ready on a stale failed report that a pass before the disable made")
	}
	thaw()
	testwait.For(t, "a pass that saw the disable reports it gone", func() bool { return n.pluginsReady(gen) })
}

// A deleted Program, or one replaced by an ExternalProgram of the same name,
// is waited on while its process runs: it still serves the same sockets.
func TestGuardDrainingProgramOfReplacedByExternal(t *testing.T) {
	n := meshOf(t, "solo")[0]
	apply(t, n.d, prog("plug", sleeperExe))
	n.wantState("plug", "running")
	changed := map[string]bool{object.KindProgram + "/plug": true}
	external := map[string]program{"plug": {Name: "plug", External: true, Enabled: true}}
	if got := n.d.drainingProgram(changed, external); got != "plug" {
		t.Fatalf("a Program replaced by an ExternalProgram is not waited on: %q", got)
	}
	managed := map[string]program{"plug": {Name: "plug", Enabled: true}}
	if got := n.d.drainingProgram(changed, managed); got != "" {
		t.Fatalf("an enabled Program that is still there is waited on as draining: %q", got)
	}
}

// A rolling plugin (with replace) keeps its old process running until the
// new one is ready: nothing is stopping, so the guard is not ready but no
// drain is named. The supervisor is frozen so its report is the old one.
func TestGuardExplainNamesNoDrainForRollingPlugin(t *testing.T) {
	n := meshOf(t, "solo")[0]
	rolling := func(path string) Manifest {
		return man(object.KindProgram, "acc", map[string]any{"path": path, "replace": map[string]string{"ready": "started"}})
	}
	apply(t, n.d, rolling(sleeperExe), man(object.KindStoreAccess, "acc", map[string]any{"program": "acc", "read": []string{"Program"}}))
	n.wantState("acc", "running")

	n.freeze(t)
	res := apply(t, n.d, rolling("/bin/false"))
	gen := res[0].Generation
	n.wantApplied(t, gen)
	if got := n.d.sup.Status()["acc"]; got.State != supervisor.StateRunning {
		t.Fatalf("the old instance is not the one reported: %+v", got)
	}
	if n.pluginsReady(gen) {
		t.Fatal("ready on the old instance")
	}
	if why := n.d.explainGuard(&store.Guard{Gen: gen}); why != "" {
		t.Fatalf("a running old instance is named as a drain: %q", why)
	}
}

// The explanation names only what the guarded generation touched: another
// Program's drain, from an earlier generation, is not its business.
func TestGuardExplainOnlyNamesTouchedPrograms(t *testing.T) {
	n := meshOf(t, "solo")[0]
	startStubbornPlugin(t, n, "plug", "plugl")
	apply(t, n.d, prog("other", sleeperExe), man(object.KindLink, "otherl", map[string]any{"program": "other"}))
	n.wantState("other", "running")

	res := apply(t, n.d, stubbornPlugin("plug", "edited"))
	edit := res[0].Generation
	n.wantApplied(t, edit)
	n.wantSupState(t, "plug", supervisor.StateStopping)
	if why := n.d.explainGuard(&store.Guard{Gen: edit}); why != "plug old spec still stopping" {
		t.Fatalf("the edit's reason is %q", why)
	}
	res = apply(t, n.d, man(object.KindLink, "otherl", map[string]any{"program": "other", "priority": 1}))
	n.wantApplied(t, res[0].Generation)
	if why := n.d.explainGuard(&store.Guard{Gen: res[0].Generation}); why != "" {
		t.Fatalf("another generation's drain is named: %q", why)
	}
	n.release(t, "plug")
}

// The daemon gives the engine its explainer: a guard that misses its ready
// deadline because a stopped plugin still drains says so on the guard record.
func TestGuardRolledBackReasonNamesDrainingPlugin(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	b.grant(t, true, adminRule(a.key()))
	startStubbornPlugin(t, b, "plug", "plugl")
	startPluginLink(t, b, "plug", "plugl")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_, _ = a.d.SetEnabled(ctx, "server", "plug", false)
	var reason string
	testwait.For(t, "the guard rolled back with its reason", func() bool {
		rows, err := b.d.node.Store().Guards()
		if err != nil {
			return false
		}
		for _, g := range rows {
			if g.State == store.GuardRolledBack {
				reason = g.Reason
				return true
			}
		}
		return false
	})
	if reason != "ready deadline passed: plug still stopping" {
		t.Fatalf("the rollback reason is %q", reason)
	}
	b.release(t, "plug")
}
