package receive

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// Engine-level matrix for Distribution apply: conflict, adopt and removal,
// with the creator and the target on one node.

const testPlatform = "linux/amd64"

type distHarness struct {
	t *testing.T
	e *Engine
}

func newDistHarness(t *testing.T) *distHarness {
	t.Helper()
	e := newEngine(t, time.Now())
	if err := e.Genesis("solo"); err != nil {
		t.Fatal(err)
	}
	return &distHarness{t: t, e: e}
}

func (h *distHarness) local(kind, name string, spec map[string]any, deleted bool) {
	h.t.Helper()
	raw, _ := json.Marshal(spec)
	o := object.Object{APIVersion: object.GroupWarren, Kind: kind,
		Metadata: object.Metadata{Scope: h.e.Self(), Name: name}, Spec: raw}
	if _, err := h.e.Publish(o, deleted); err != nil {
		h.t.Fatalf("publish %s/%s: %v", kind, name, err)
	}
}

func (h *distHarness) dist(name, version string, adopt []map[string]any, objs ...string) {
	h.t.Helper()
	var items []map[string]any
	for _, n := range objs {
		items = append(items, map[string]any{"apiVersion": object.GroupWarren, "kind": object.KindExternalProgram,
			"metadata": map[string]any{"name": n}, "spec": map[string]any{}})
	}
	spec := map[string]any{"version": version, "nodes": []any{map[string]any{"keys": []string{h.e.Self()}}}, "objects": items}
	if adopt != nil {
		spec["adopt"] = adopt
	}
	raw, _ := json.Marshal(spec)
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindDistribution,
		Metadata: object.Metadata{Scope: h.e.Self(), Name: name}, Spec: raw}
	if _, err := h.e.Publish(o, false); err != nil {
		h.t.Fatalf("publish Distribution %s: %v", name, err)
	}
}

func (h *distHarness) state(name string) DistResult {
	h.t.Helper()
	rs, err := h.e.ReconcileDistributions(testPlatform)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, r := range rs {
		if r.Target.Name == name {
			return r
		}
	}
	h.t.Fatalf("no result for Distribution %s in %+v", name, rs)
	return DistResult{}
}

func (h *distHarness) want(name, state string) DistResult {
	h.t.Helper()
	r := h.state(name)
	if r.State != state && !(state == DistApplied && r.State == DistHealthy) {
		h.t.Fatalf("Distribution %s: state %q (%s), want %q", name, r.State, r.Detail, state)
	}
	return r
}

func (h *distHarness) base(name string) RequestBase {
	h.t.Helper()
	b, err := h.e.base(object.Identity{Kind: object.KindExternalProgram, Scope: h.e.Self(), Name: name})
	if err != nil {
		h.t.Fatal(err)
	}
	return b
}

func (h *distHarness) live(name string) bool {
	b := h.base(name)
	return b.Version != nil && !b.Tombstone
}

func adoptOf(name, base string) []map[string]any {
	return []map[string]any{{"kind": object.KindExternalProgram, "name": name, "base": base}}
}

func TestDistributionConflictAdoptRemovalMatrix(t *testing.T) {
	h := newDistHarness(t)

	// Fresh objects are created and owned.
	h.dist("d1", "1", nil, "own", "keep")
	h.want("d1", DistApplied)
	if !h.live("own") {
		t.Fatal("applied Distribution did not create its object")
	}

	// An unrelated local object is a conflict, and a wrong adopt base too.
	h.local(object.KindExternalProgram, "mine", map[string]any{}, false)
	h.dist("d2", "1", nil, "mine")
	r := h.want("d2", DistConflict)
	if len(r.Conflicts) != 1 || !strings.HasSuffix(r.Conflicts[0], "/mine") {
		t.Fatalf("conflicts %v", r.Conflicts)
	}
	h.dist("d2", "2", adoptOf("mine", "sha256:"+strings.Repeat("0", 64)), "mine")
	h.want("d2", DistConflict)
	// The exact committed digest adopts it.
	h.dist("d2", "3", adoptOf("mine", h.base("mine").Digest), "mine")
	h.want("d2", DistApplied)
	if v := h.base("mine").Version; v == nil || len(v.Object.Metadata.Owners) != 1 {
		t.Fatal("adopt did not take ownership")
	}

	// Removal from a newer version deletes what the Distribution owned.
	h.dist("d1", "2", nil, "keep")
	h.want("d1", DistApplied)
	if h.live("own") {
		t.Fatal("an object dropped from the Distribution stayed")
	}

	// An owned object deleted locally is a conflict for the next version; a
	// tombstone base lets adopt resolve it.
	h.dist("d3", "1", nil, "gone")
	h.want("d3", DistApplied)
	h.local(object.KindExternalProgram, "gone", nil, true)
	if h.live("gone") {
		t.Fatal("local delete did not remove the object")
	}
	h.dist("d3", "2", nil, "gone")
	h.want("d3", DistConflict)
	tomb := h.base("gone")
	if !tomb.Tombstone {
		t.Fatalf("base of a deleted object is %+v", tomb)
	}
	h.dist("d3", "3", adoptOf("gone", tomb.Digest), "gone")
	h.want("d3", DistApplied)
	if !h.live("gone") {
		t.Fatal("adopt with the tombstone digest did not recreate the object")
	}

	// Deleting the Distribution removes what it still owns.
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindDistribution,
		Metadata: object.Metadata{Scope: h.e.Self(), Name: "d3"}, Spec: []byte("{}")}
	if _, err := h.e.Publish(o, true); err != nil {
		t.Fatal(err)
	}
	h.want("d3", DistRemoved)
	if h.live("gone") {
		t.Fatal("deleting the Distribution left its object")
	}
}

func TestServiceNamePinsArePerPlatform(t *testing.T) {
	byPlatform := map[string][]string{
		"linux/amd64":   {"chat.a"},
		"windows/amd64": {"chat.a", "tray.b"},
	}
	cases := []struct {
		platform string
		want     []string
	}{
		{"linux/amd64", []string{"chat.a"}},
		{"windows/amd64", []string{"chat.a", "tray.b"}},
		{"darwin/arm64", nil},
		{"", nil},
	}
	for _, c := range cases {
		got := pinsFor(false, nil, byPlatform, c.platform)
		if strings.Join(got, ",") != strings.Join(c.want, ",") {
			t.Errorf("%q: pins %v, want %v", c.platform, got, c.want)
		}
	}
	if got := pinsFor(true, []string{"x.y"}, byPlatform, "linux/amd64"); len(got) != 1 || got[0] != "x.y" {
		t.Errorf("inline pins %v", got)
	}
}

// Undoing a failed self-update's candidate for an identity whose base was a
// tombstone signs a tombstone of the created uid, as the lockout guard does.
func TestFinishCoreDistTombstonesUID(t *testing.T) {
	h := newDistHarness(t)
	id := object.Identity{Kind: object.KindExternalProgram, Scope: h.e.Self(), Name: "gone"}
	h.local(object.KindExternalProgram, "gone", map[string]any{}, false)
	oldUID := h.base("gone").UID
	h.local(object.KindExternalProgram, "gone", nil, true)
	tomb := h.base("gone")
	if !tomb.Tombstone {
		t.Fatalf("base %+v", tomb)
	}
	// The staged attempt retains its bases; without it the tombstone's blob
	// is dropped once replaced.
	h.e.mu.Lock()
	_, err := h.e.dbCommit(&store.Mutation{Retain: []string{tomb.Digest}})
	h.e.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	h.local(object.KindExternalProgram, "gone", map[string]any{}, false)
	cand := h.base("gone")
	if cand.UID == oldUID || cand.Tombstone {
		t.Fatalf("candidate %+v (old uid %s)", cand, oldUID)
	}
	intent := CoreIntent{Candidate: "x", Subject: "sha256:" + strings.Repeat("1", 64), Dist: &CoreDist{
		Bases:      map[string]string{id.Key(): tomb.Digest},
		Candidates: map[string]string{id.Key(): cand.Digest},
	}}
	m := &store.Mutation{Meta: map[string]string{}}
	h.e.mu.Lock()
	err = h.e.finishCoreDist(m, intent, "failed")
	h.e.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Versions) != 1 {
		t.Fatalf("versions: %d", len(m.Versions))
	}
	v, err := object.ParseStored(m.Versions[0].Envelope)
	if err != nil {
		t.Fatal(err)
	}
	if !v.Deleted || v.Object.Metadata.UID != cand.UID {
		t.Fatalf("tombstone of uid %s (deleted %v), want the created uid %s", v.Object.Metadata.UID, v.Deleted, cand.UID)
	}
}
