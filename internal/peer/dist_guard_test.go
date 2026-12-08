package peer

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

const distPlatform = "linux/amd64"

// linkDist is a Distribution of op for target that carries an
// ExternalProgram and a Link to it (a guarded change).
func linkDist(op, target *testNode, name string, priority int, rollout bool, annotations map[string]string) object.Object {
	item := func(kind, n string, spec map[string]any) map[string]any {
		api := object.GroupWarren
		if kind == object.KindLink {
			api = object.GroupPlugin
		}
		return map[string]any{"apiVersion": api, "kind": kind, "metadata": map[string]any{"name": n}, "spec": spec}
	}
	spec := map[string]any{
		"nodes": []any{map[string]any{"keys": []string{target.fp()}}},
		"objects": []any{item(object.KindExternalProgram, "xp", map[string]any{}),
			item(object.KindLink, "lk", map[string]any{"program": "xp", "priority": priority})},
	}
	if rollout {
		spec["rollout"] = "required"
	}
	raw, _ := json.Marshal(spec)
	return object.Object{APIVersion: object.GroupWarren, Kind: object.KindDistribution,
		Metadata: object.Metadata{Scope: op.fp(), Name: name, Annotations: annotations}, Spec: raw}
}

func reconcile(t *testing.T, target *testNode, name string) receive.DistResult {
	t.Helper()
	rs, err := target.e.ReconcileDistributions(distPlatform)
	must(t, err)
	for _, r := range rs {
		if r.Target.Name == name {
			return r
		}
	}
	return receive.DistResult{}
}

func reconcileUntil(t *testing.T, target *testNode, name, state string) receive.DistResult {
	t.Helper()
	var r receive.DistResult
	testwait.For(t, name+" "+state, func() bool {
		r = reconcile(t, target, name)
		return r.State == state
	})
	return r
}

func linkIdentity(target *testNode) object.Identity {
	return object.Identity{Kind: object.KindLink, Scope: target.fp(), Name: "lk"}
}

func linkLive(target *testNode) bool {
	row, err := target.db.Committed(linkIdentity(target).Key())
	if err != nil {
		return false
	}
	v, err := target.db.Blob(row.Digest)
	return err == nil && !v.Deleted
}

// A guarded Distribution generation takes its confirm window from the
// Distribution's warren/guard annotation, and a restart with its guard open
// rolls it back.
func TestDistributionGuardWindowAndRestart(t *testing.T) {
	_, op, target := guardFixture(t)
	op.publish(linkDist(op, target, "web", 1, false, map[string]string{object.AnnGuard: "10m"}), false)
	reconcileUntil(t, target, "web", receive.DistApplied)
	g := openGuard(t, target)
	if time.Duration(g.Window) != 10*time.Minute || g.SubjectKind != "distribution" {
		t.Fatalf("guard: %+v", g)
	}
	if !linkLive(target) {
		t.Fatal("the Link is not committed")
	}
	target.stop()
	target.open()
	if linkLive(target) {
		t.Fatal("a restart with the Distribution's guard open did not roll it back")
	}
	rows, err := target.db.Guards()
	must(t, err)
	if len(rows) != 1 || rows[0].State != store.GuardRolledBack {
		t.Fatalf("guards: %+v", rows)
	}
}

func TestDistributionGuardDefaultAndInvalidWindow(t *testing.T) {
	_, op, target := guardFixture(t)
	op.publish(linkDist(op, target, "bad", 1, false, map[string]string{object.AnnGuard: "99h"}), false)
	r := reconcileUntil(t, target, "bad", receive.DistNotAccepted)
	if linkLive(target) {
		t.Fatalf("applied with an invalid window: %+v", r)
	}
	op.publish(linkDist(op, target, "bad", 1, false, nil), false)
	reconcileUntil(t, target, "bad", receive.DistApplied)
	if g := openGuard(t, target); time.Duration(g.Window) != 120*time.Second {
		t.Fatalf("default window: %+v", g)
	}
}

// A Distribution the node signed itself is not held by an open guard.
func TestOwnDistributionNotGuarded(t *testing.T) {
	_, op, target := guardFixture(t)
	op.publish(linkDist(op, target, "web", 1, false, nil), false)
	reconcileUntil(t, target, "web", receive.DistApplied)
	openGuard(t, target)
	own := linkDist(target, target, "own", 1, false, nil)
	var spec map[string]any
	must(t, json.Unmarshal(own.Spec, &spec))
	spec["objects"] = []any{map[string]any{"apiVersion": object.GroupWarren, "kind": object.KindExternalProgram,
		"metadata": map[string]any{"name": "mine"}, "spec": map[string]any{}}}
	own.Spec, _ = json.Marshal(spec)
	target.publish(own, false)
	if r := reconcile(t, target, "own"); r.State != receive.DistApplied {
		t.Fatalf("own Distribution under an open guard: %s (%s)", r.State, r.Detail)
	}
	// The remote one stays held.
	op.publish(linkDist(op, target, "web", 2, false, nil), false)
	reconcileUntil(t, target, "web", receive.DistHeld)
}

// When the lockout guard undoes a Rollout rollback, the node stays on the
// failed version: the decision stays final, onFailure is halted and does not
// run again for the attempt, and a new attempt goes on.
func TestGuardUndoneRolloutRollbackHalts(t *testing.T) {
	_, op, target := guardFixture(t)
	confirm := func() {
		t.Helper()
		g := openGuard(t, target)
		principal, at, err := target.e.GuardReady(g.Attempt)
		must(t, err)
		must(t, target.e.ConfirmGuard(principal, g.Gen, g.Attempt, at+1))
	}
	rolloutOf := func(name, digest string) string {
		spec, _ := json.Marshal(map[string]any{"distribution": digest, "waves": [][]string{{target.fp()}}, "onFailure": "rollback"})
		v := op.publish(object.Object{APIVersion: object.GroupWarren, Kind: object.KindRollout,
			Metadata: object.Metadata{Scope: op.fp(), Name: name}, Spec: spec}, false)
		return v.Object.Metadata.UID
	}
	statusOf := func(uid string) object.StatusBody {
		t.Helper()
		row, err := target.db.Version((object.Identity{Kind: object.KindStatus, Scope: target.fp(), Name: "rollout.web." + uid}).Key(), target.fp())
		must(t, err)
		v, err := target.db.Blob(row.Digest)
		must(t, err)
		var body object.StatusBody
		must(t, json.Unmarshal(v.Object.Body, &body))
		return body
	}
	d1 := op.publish(linkDist(op, target, "web", 1, true, nil), false)
	r1 := rolloutOf("web", d1.Digest.String())
	reconcileUntil(t, target, "web", receive.DistApplied)
	confirm()
	must(t, target.e.DecideRollout(r1, d1.Digest.String(), store.RolloutHealthy, ""))

	d2 := op.publish(linkDist(op, target, "web", 2, true, nil), false)
	r2 := rolloutOf("web", d2.Digest.String())
	reconcileUntil(t, target, "web", receive.DistApplied)
	confirm()
	target.clock.wall.Add(int64(time.Second))
	must(t, target.e.DecideRollout(r2, d2.Digest.String(), store.RolloutFailed, "test"))
	reconcileUntil(t, target, "web", receive.DistRolledBack)
	rec, err := target.db.RolloutRecordFor(r2, d2.Digest.String())
	must(t, err)
	if rec.Handled != "rolled-back" {
		t.Fatalf("record: %+v", rec)
	}
	// The rollback needs a guard: the principal does not confirm it.
	openGuard(t, target)
	target.clock.wall.Add(int64(time.Second))
	target.clock.elapsed.Add(int64(3 * time.Minute))
	must(t, target.e.CheckGuards())
	rec, err = target.db.RolloutRecordFor(r2, d2.Digest.String())
	must(t, err)
	if rec.Handled != "halted" || rec.Decision != store.RolloutFailed {
		t.Fatalf("record after the guard undid the rollback: %+v", rec)
	}
	if st := statusOf(r2); st.State != store.RolloutFailed || st.Subject != d2.Digest.String() ||
		!strings.Contains(st.Detail, "lockout guard undid the rollback") || !strings.Contains(st.Detail, "halted") {
		t.Fatalf("status after the undo: %+v", st)
	}
	// No second rollback, however often it reconciles.
	for i := 0; i < 5; i++ {
		if r := reconcile(t, target, "web"); r.State == receive.DistRolledBack || r.State == receive.DistHeld {
			t.Fatalf("pass %d: %s (%s)", i, r.State, r.Detail)
		}
		if open, err := target.e.OpenGuards(); err != nil || len(open) != 0 {
			t.Fatalf("pass %d: open guards %v %v", i, open, err)
		}
	}
	// A new attempt goes on.
	d3 := op.publish(linkDist(op, target, "web", 3, true, nil), false)
	rolloutOf("web", d3.Digest.String())
	reconcileUntil(t, target, "web", receive.DistApplied)
}

// A node's unlisted selected peers count by their platform: a selector
// restricted to a platform still selects them.
func TestRolloutCountsUnlistedPeersByPlatform(t *testing.T) {
	h, op, target := guardFixture(t)
	other := h.node("other", false, store.Options{})
	other.join(op)
	target.connect(other)
	d := linkDist(op, target, "web", 1, true, nil)
	var spec map[string]any
	must(t, json.Unmarshal(d.Spec, &spec))
	spec["nodes"] = []any{map[string]any{"keys": []string{target.fp(), other.fp()}, "platform": "linux/*"}}
	d.Spec, _ = json.Marshal(spec)
	d1 := op.publish(d, false)
	rspec, _ := json.Marshal(map[string]any{"distribution": d1.Digest.String(), "waves": [][]string{{target.fp()}}, "onFailure": "rollback"})
	r := op.publish(object.Object{APIVersion: object.GroupWarren, Kind: object.KindRollout,
		Metadata: object.Metadata{Scope: op.fp(), Name: "web"}, Spec: rspec}, false)
	reconcileUntil(t, target, "web", receive.DistApplied)
	g := openGuard(t, target)
	principal, at, err := target.e.GuardReady(g.Attempt)
	must(t, err)
	must(t, target.e.ConfirmGuard(principal, g.Gen, g.Attempt, at+1))
	other.publish(fact(object.KindStatus, other.fp(), "node.summary", map[string]string{"state": "up", "Platform": "linux/amd64"}), false)
	other.publish(fact(object.KindStatus, other.fp(), "rollout.web."+r.Object.Metadata.UID,
		object.StatusBody{State: store.RolloutFailed, Subject: d1.Digest.String()}), false)
	testwait.For(t, "the failure of the other node rolls this one back", func() bool {
		return reconcile(t, target, "web").State == receive.DistRolledBack
	})
}

func linkRequest(target *testNode, name string) object.Object {
	return object.Object{APIVersion: object.GroupPlugin, Kind: object.KindLink,
		Metadata: object.Metadata{Scope: target.fp(), Name: name}, Spec: json.RawMessage(`{"program":"xp"}`)}
}

// A peer granted one guarded kind cannot keep the node held and block an
// admin's revoke by stockpiling guarded requests and never confirming: the
// revoke commits at the first guard close.
func TestStockpiledGuardedRequestsAllowRevoke(t *testing.T) {
	h, op, target := guardFixture(t)
	b := h.node("b", false, store.Options{})
	b.join(op)
	adminRule := accessKeys("admin", []string{object.GrantAll}, []string{op.fp()})
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{adminRule,
		accessKeys("links", []string{object.KindLink}, []string{b.fp()})}, true), false)
	target.connect(b)
	arrived := func(v *object.Version) {
		t.Helper()
		testwait.For(t, "the request reaches the target", func() bool { _, err := target.db.Blob(v.Digest.String()); return err == nil })
	}
	none := receive.RequestBase{Digest: object.BaseNone}
	b1, err := b.e.SubmitRequest(linkRequest(target, "l1"), false, none)
	must(t, err)
	outcome(t, b, target, b1, store.OutcomeCommitted)
	openGuard(t, target)
	b2, err := b.e.SubmitRequest(linkRequest(target, "l2"), false, none)
	must(t, err)
	arrived(b2)
	b3, err := b.e.SubmitRequest(linkRequest(target, "l3"), false, none)
	must(t, err)
	arrived(b3)
	current := committed(t, target, policyKey(target))
	revoke, err := op.e.SubmitRequest(nodePolicy(target.fp(), []object.AcceptRule{adminRule}, true), false, observedBase(current))
	must(t, err)
	arrived(revoke)
	outcome(t, op, target, revoke, store.OutcomeHeld)
	// B never confirms; its guard rolls back and the revoke goes next.
	target.clock.elapsed.Add(int64(61 * time.Second))
	must(t, target.e.CheckGuards())
	outcome(t, op, target, revoke, store.OutcomeCommitted)
}

// The published Rollout Status follows the attempt the Rollout names, not
// the wall clock: a backward step must not republish an older healthy
// attempt over a failure.
func TestRolloutStatusSurvivesBackwardClockStep(t *testing.T) {
	_, op, target := guardFixture(t)
	rolloutOf := func(digest string) string {
		spec, _ := json.Marshal(map[string]any{"distribution": digest, "waves": [][]string{{target.fp()}}, "onFailure": "halt"})
		v := op.publish(object.Object{APIVersion: object.GroupWarren, Kind: object.KindRollout,
			Metadata: object.Metadata{Scope: op.fp(), Name: "web"}, Spec: spec}, false)
		return v.Object.Metadata.UID
	}
	confirm := func() {
		t.Helper()
		g := openGuard(t, target)
		principal, at, err := target.e.GuardReady(g.Attempt)
		must(t, err)
		must(t, target.e.ConfirmGuard(principal, g.Gen, g.Attempt, at+1))
	}
	d1 := op.publish(linkDist(op, target, "web", 1, true, nil), false)
	r := rolloutOf(d1.Digest.String())
	reconcileUntil(t, target, "web", receive.DistApplied)
	confirm()
	must(t, target.e.DecideRollout(r, d1.Digest.String(), store.RolloutHealthy, ""))
	d2 := op.publish(linkDist(op, target, "web", 2, true, nil), false)
	rolloutOf(d2.Digest.String())
	reconcileUntil(t, target, "web", receive.DistApplied)
	confirm()
	target.clock.wall.Add(int64(-30 * time.Second))
	must(t, target.e.DecideRollout(r, d2.Digest.String(), store.RolloutFailed, "test"))
	row, err := target.db.Version((object.Identity{Kind: object.KindStatus, Scope: target.fp(), Name: "rollout.web." + r}).Key(), target.fp())
	must(t, err)
	v, err := target.db.Blob(row.Digest)
	must(t, err)
	var body object.StatusBody
	must(t, json.Unmarshal(v.Object.Body, &body))
	if body.State != store.RolloutFailed || body.Subject != d2.Digest.String() {
		t.Fatalf("status after a backward step: %+v", body)
	}
	// The Rollout then names a version this node has no record for: the
	// record journaled last (the failure) stays, not the one with the latest
	// wall time.
	d3 := op.publish(linkDist(op, target, "web", 3, true, nil), false)
	r3 := rolloutOf(d3.Digest.String())
	testwait.For(t, "the Rollout reaches the target", func() bool { _, err := target.db.Blob(d3.Digest.String()); return err == nil })
	target.clock.wall.Add(int64(-30 * time.Second))
	must(t, target.e.PublishRollouts())
	row, err = target.db.Version((object.Identity{Kind: object.KindStatus, Scope: target.fp(), Name: "rollout.web." + r3}).Key(), target.fp())
	must(t, err)
	v, err = target.db.Blob(row.Digest)
	must(t, err)
	must(t, json.Unmarshal(v.Object.Body, &body))
	if body.State != store.RolloutFailed || body.Subject != d2.Digest.String() {
		t.Fatalf("status without a record for the named version: %+v", body)
	}
}

// A non-admin peer's request goes before the next request of the principal
// whose guard just rolled back.
func TestPenalizedPrincipalGoesBehindOthers(t *testing.T) {
	h, op, target := guardFixture(t)
	b := h.node("b", false, store.Options{})
	c := h.node("c", false, store.Options{})
	b.join(op)
	c.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
		accessKeys("links", []string{object.KindLink}, []string{b.fp(), c.fp()})}, true), false)
	target.connect(b)
	target.connect(c)
	arrived := func(v *object.Version) {
		t.Helper()
		testwait.For(t, "the request reaches the target", func() bool { _, err := target.db.Blob(v.Digest.String()); return err == nil })
	}
	none := receive.RequestBase{Digest: object.BaseNone}
	b1, err := b.e.SubmitRequest(linkRequest(target, "l1"), false, none)
	must(t, err)
	outcome(t, b, target, b1, store.OutcomeCommitted)
	openGuard(t, target)
	b2, err := b.e.SubmitRequest(linkRequest(target, "l2"), false, none)
	must(t, err)
	arrived(b2)
	c1, err := c.e.SubmitRequest(linkRequest(target, "l3"), false, none)
	must(t, err)
	arrived(c1)
	target.clock.elapsed.Add(int64(61 * time.Second))
	must(t, target.e.CheckGuards())
	outcome(t, c, target, c1, store.OutcomeCommitted)
	outcome(t, b, target, b2, store.OutcomeHeld)
}

// A failure whose detail is over the Status bound is published cut on a
// character boundary, so the Status passes its check, and the same detail is
// not published again on later passes.
func TestLongRolloutFailureDetailIsPublishedOnce(t *testing.T) {
	_, op, target := guardFixture(t)
	d1 := op.publish(linkDist(op, target, "web", 1, true, nil), false)
	spec, _ := json.Marshal(map[string]any{"distribution": d1.Digest.String(), "waves": [][]string{{target.fp()}}, "onFailure": "halt"})
	r := op.publish(object.Object{APIVersion: object.GroupWarren, Kind: object.KindRollout,
		Metadata: object.Metadata{Scope: op.fp(), Name: "web"}, Spec: spec}, false).Object.Metadata.UID
	reconcileUntil(t, target, "web", receive.DistApplied)
	g := openGuard(t, target)
	principal, at, err := target.e.GuardReady(g.Attempt)
	must(t, err)
	must(t, target.e.ConfirmGuard(principal, g.Gen, g.Attempt, at+1))
	// The two-byte character straddles byte 4096.
	long := strings.Repeat("a", 4095) + "\u00e9" + strings.Repeat("b", 100)
	must(t, target.e.DecideRollout(r, d1.Digest.String(), store.RolloutFailed, long))
	key := (object.Identity{Kind: object.KindStatus, Scope: target.fp(), Name: "rollout.web." + r}).Key()
	row, err := target.db.Version(key, target.fp())
	must(t, err)
	v, err := target.db.Blob(row.Digest)
	must(t, err)
	var body object.StatusBody
	must(t, json.Unmarshal(v.Object.Body, &body))
	if body.State != store.RolloutFailed || len(body.Detail) > object.MaxStatusDetail || !utf8.ValidString(body.Detail) || !strings.HasPrefix(long, body.Detail) {
		t.Fatalf("status %d bytes, state %q, valid %v", len(body.Detail), body.State, utf8.ValidString(body.Detail))
	}
	first := row.Digest
	for range 3 {
		must(t, target.e.PublishRollouts())
	}
	row, err = target.db.Version(key, target.fp())
	must(t, err)
	if row.Digest != first {
		t.Fatal("the same over-long detail was published again")
	}
}
