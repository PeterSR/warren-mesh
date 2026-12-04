package receive

import (
	"encoding/json"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// A reachable leaver's Distribution that its Leave lists keeps its creator
// acceptance, evaluated by the leaver's key against the committed
// NodePolicy; a guarded change from it waits for a live principal.
func TestLeaverDistributionAcceptance(t *testing.T) {
	g := newGate(t)
	creator := g.cre.Self()
	g.policy("Distribution", "ExternalProgram", "Link")
	dist := func(name string, objs ...map[string]any) *object.Version {
		g.seq++
		spec, _ := json.Marshal(map[string]any{"nodes": []any{map[string]any{"keys": []string{g.node.Self()}}}, "objects": objs})
		o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindDistribution,
			Metadata: object.Metadata{Scope: creator, Name: name, Created: hlc.Time{Wall: g.now.UnixNano() + int64(g.seq)}}, Spec: spec}
		v, err := g.cre.sign(o, false, g.seq, hlc.Time{Wall: g.now.UnixNano() + int64(g.seq)}, g.mesh)
		must(t, err)
		if _, err := g.receive(v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	ext := func(name string) map[string]any {
		return map[string]any{"apiVersion": object.GroupWarren, "kind": object.KindExternalProgram, "metadata": map[string]any{"name": name}, "spec": map[string]any{}}
	}
	link := map[string]any{"apiVersion": object.GroupPlugin, "kind": object.KindLink, "metadata": map[string]any{"name": "l"}, "spec": map[string]any{"program": "p"}}
	listed := dist("listed", ext("a"))
	unlisted := dist("unlisted", ext("b"))
	guarded := dist("guarded", ext("p"), link)
	leave, err := g.cre.sign(manifest(object.KindLeave, creator, "node", object.LeaveBody{Inventory: []string{listed.Digest.String(), guarded.Digest.String()}}),
		false, 1, hlc.Time{Wall: g.now.UnixNano() + 100}, g.mesh)
	must(t, err)
	if _, err := g.receive(leave); err != nil {
		t.Fatal(err)
	}
	view := g.node.State().Members
	if !view.Left(creator) || !view.Reachable(creator) {
		t.Fatal("the creator should be a reachable leaver")
	}
	results, err := g.node.ReconcileDistributions("linux/amd64")
	must(t, err)
	states := map[string]string{}
	for _, r := range results {
		states[r.Target.Name] = r.State
	}
	if states["listed"] != DistApplied {
		t.Fatalf("listed: %v", states)
	}
	if s := states["unlisted"]; s == DistApplied {
		t.Fatalf("an unlisted version of a leaver applied: %v", states)
	}
	if states["guarded"] != DistWaitingSigner {
		t.Fatalf("guarded: %v", states)
	}
	if _, err := g.node.db.Committed((object.Identity{Kind: object.KindExternalProgram, Scope: g.node.Self(), Name: "a"}).Key()); err != nil {
		t.Fatal("the listed Distribution did not commit", err)
	}
	_ = unlisted
}
