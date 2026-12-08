package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func nodePolicy(scope string, rules []object.AcceptRule, dialOnly bool) object.Object {
	raw, _ := json.Marshal(struct {
		Accept []object.AcceptRule `json:"accept"`
		Listen bool                `json:"listen"`
	}{rules, !dialOnly})
	return object.Object{APIVersion: object.GroupWarren, Kind: object.KindNodePolicy,
		Metadata: object.Metadata{Scope: scope, Name: object.FixedName}, Spec: raw}
}

func accessKeys(name string, kinds, keys []string) object.AcceptRule {
	raw, _ := json.Marshal(map[string][]string{"keys": keys})
	return object.AcceptRule{Name: name, Kinds: kinds, From: raw}
}

func outcome(t *testing.T, operator, target *testNode, v *object.Version, want string) RequestResult {
	t.Helper()
	var got RequestResult
	var lastErr error
	defer func() {
		if t.Failed() {
			t.Logf("request %s: last outcome %q, last error %v", v.Object.Metadata.Name, got.Outcome, lastErr)
		}
	}()
	testwait.For(t, fmt.Sprintf("request %s: %s", v.Object.Metadata.Name, want), func() bool {
		// Each attempt has its own bound. One bound for all of them meant a
		// single slow attempt (a pipe that was not up yet) expired it for
		// good, and every later attempt failed at once for the rest of the wait.
		ctx, cancel := context.WithTimeout(operator.ctx, 5*time.Second)
		defer cancel()
		result, err := operator.n.RequestOutcome(ctx, target.fp(), v.Digest.String())
		got, lastErr = result, err
		return err == nil && got.Outcome == want
	})
	return got
}

func committed(t *testing.T, target *testNode, id object.Identity) *object.Version {
	t.Helper()
	row, err := target.db.Committed(id.Key())
	must(t, err)
	v, err := target.db.Blob(row.Digest)
	must(t, err)
	return v
}

func TestCrossedRequestsOverReversePipes(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	target := h.node("target", true, store.Options{})
	other := h.node("other", false, store.Options{})
	must(t, root.e.Genesis(root.name))
	target.join(root)
	other.join(root)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("deployers", []string{object.KindProgram}, []string{root.fp(), other.fp()}),
	}, true), false)
	target.connect(root)
	target.connect(other)
	must(t, target.e.SetRequestHold("guard"))

	none := receive.RequestBase{Digest: object.BaseNone}
	first, err := other.e.SubmitRequest(program(target.fp(), "crossed", "/first", 0), false, none)
	must(t, err)
	outcome(t, other, target, first, store.OutcomeHeld)
	advance(root, time.Second)
	second, err := root.e.SubmitRequest(program(target.fp(), "crossed", "/second", 0), false, none)
	must(t, err)
	outcome(t, root, target, second, store.OutcomeHeld)
	_, err = root.n.RequestOutcome(root.ctx, target.fp(), first.Digest.String())
	if !upgrade.IsCode(err, "no-request") {
		t.Fatalf("another caller's outcome: %v", err)
	}

	must(t, target.e.SetRequestHold(""))
	won := outcome(t, other, target, first, store.OutcomeCommitted)
	lost := outcome(t, root, target, second, store.OutcomeStaleBase)
	current := committed(t, target, first.Identity())
	if current.Signer != target.fp() || current.Object.Metadata.UID == first.Object.Metadata.UID ||
		current.Object.Metadata.Annotations[object.AnnBy] != other.fp() ||
		current.Object.Metadata.Annotations[object.AnnRequest] != first.Digest.String() {
		t.Fatalf("wrong committed attribution: %+v", current.Object.Metadata)
	}
	g, err := target.db.Generation(won.Gen)
	must(t, err)
	if len(g.Changes) != 1 || g.Changes[0].Before != "" || g.Changes[0].After != current.Digest.String() {
		t.Fatalf("wrong generation: %+v", g)
	}

	target.stop()
	target.open()
	target.connect(root)
	target.connect(other)
	for _, pair := range []struct {
		operator *testNode
		request  *object.Version
		want     RequestResult
	}{{other, first, won}, {root, second, lost}} {
		must(t, target.n.Refetch(target.ctx, pair.operator.fp(), pair.request.Key(), pair.operator.fp()))
		if got := outcome(t, pair.operator, target, pair.request, pair.want.Outcome); got != pair.want {
			t.Fatalf("restart/replay changed %+v to %+v", pair.want, got)
		}
	}

	another, err := other.e.SubmitRequest(program(target.fp(), "another", "/another", 0), false, none)
	must(t, err)
	outcome(t, other, target, another, store.OutcomeCommitted)
	secondCommitted := committed(t, target, another.Identity())
	unrelated := target.publish(program(target.fp(), "local", "/local", 0), false)

	must(t, target.e.SetRequestHold("self-update"))
	pending, err := other.e.SubmitRequest(program(target.fp(), "pending", "/pending", 0), false, none)
	must(t, err)
	outcome(t, other, target, pending, store.OutcomeHeld)
	root.publish(memberFact(root.fp(), other.fp(), other.name), true)
	testwait.For(t, "target sees revocation", func() bool { return !target.e.State().Members.Active(other.fp()) })
	testwait.For(t, "pending request is void", func() bool {
		r, err := target.db.Request(pending.Digest.String())
		return err == nil && r.Outcome == store.OutcomeNotAccepted
	})
	stale, err := target.e.StaleBy()
	must(t, err)
	if len(stale) != 2 || stale[0].By != other.fp() || stale[1].By != other.fp() ||
		stale[0].Digest != secondCommitted.Digest.String() || stale[1].Digest != current.Digest.String() {
		t.Fatalf("stale deployments: %+v", stale)
	}
	root.publish(memberFact(root.fp(), other.fp(), other.name), false)
	testwait.For(t, "target sees readmission", func() bool { return target.e.State().Members.Active(other.fp()) })
	must(t, target.e.SetRequestHold(""))
	if _, err := target.db.Committed(pending.Key()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("readmission applied void request: %v", err)
	}
	if got := committed(t, target, first.Identity()); got.Digest != current.Digest {
		t.Fatal("revocation changed committed state")
	}
	gen, err := target.e.DeleteBy(other.fp())
	must(t, err)
	change, err := target.db.Generation(gen)
	must(t, err)
	if len(change.Changes) != 2 || change.Reason != "delete-by" {
		t.Fatalf("local delete-by was not one generation: %+v", change)
	}
	for _, old := range []*object.Version{current, secondCommitted} {
		got := committed(t, target, old.Identity())
		if !got.Deleted || got.Object.Metadata.UID != old.Object.Metadata.UID {
			t.Fatalf("local delete-by lost %s or its UID", old.Key())
		}
	}
	if got := committed(t, target, unrelated.Identity()); got.Digest != unrelated.Digest {
		t.Fatal("local delete-by touched an unrelated deployment")
	}

}

func TestRequestsExpireSupersedeAndRetire(t *testing.T) {
	h := newHarness(t)
	op := h.node("operator", false, store.Options{})
	target := h.node("target", true, store.Options{})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("operator", []string{object.KindProgram}, []string{op.fp()}),
	}, true), false)
	target.connect(op)
	send := func(name string, seq uint64, wall time.Time) *object.Version {
		o := program(target.fp(), name, "/work", 0)
		o.Metadata.Annotations = map[string]string{object.AnnBase: object.BaseNone}
		v := signed(t, op, o, seq, hlc.Time{Wall: wall.UnixNano()}, false)
		_, err := op.db.Commit(&store.Mutation{Versions: []store.Put{{Envelope: v.Envelope}}})
		must(t, err)
		must(t, target.n.Refetch(target.ctx, op.fp(), v.Key(), op.fp()))
		return v
	}
	expired := send("expired", 5001, h.now.Add(-25*time.Hour))
	outcome(t, op, target, expired, store.OutcomeExpired)
	must(t, target.e.SetRequestHold("guard"))
	previous := send("replace", 5002, h.now)
	outcome(t, op, target, previous, store.OutcomeHeld)
	replacement := send("replace", 5003, h.now)
	outcome(t, op, target, previous, store.OutcomeSuperseded)
	must(t, target.e.SetRequestHold(""))
	result := outcome(t, op, target, replacement, store.OutcomeCommitted)

	advance(target, 49*time.Hour)
	must(t, target.e.Sweep())
	if target.has(expired) || !target.has(replacement) {
		t.Fatal("retirement did not preserve the committed request reference")
	}
	for _, v := range []*object.Version{previous, expired} {
		_, err := op.n.RequestOutcome(op.ctx, target.fp(), v.Digest.String())
		if !upgrade.IsCode(err, "no-request") {
			t.Fatalf("retired outcome for %s: %v", v.Key(), err)
		}
	}
	if got := outcome(t, op, target, replacement, store.OutcomeCommitted); got != result {
		t.Fatal("committed outcome was retired")
	}

	advance(target, -49*time.Hour)
	must(t, target.e.ResetClock())
	target.stop()
	target.open()
	target.connect(op)
	must(t, target.n.Refetch(target.ctx, op.fp(), expired.Key(), op.fp()))
	if target.has(expired) {
		t.Fatal("a backward step and restart revived a retired request")
	}
}

func TestRemoteOperatorPathsAndPrunedBase(t *testing.T) {
	h := newHarness(t)
	op := h.node("operator", false, store.Options{})
	target := h.node("target", false, store.Options{})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	target.connect(op)
	// Retire an inbound session through committed policy while the
	// target's previously dialled reverse pipe stays usable.
	inbound := op.connect(target)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
	}, true), false)
	testwait.Closed(t, inbound.Done(), "committed listen:false to retire the inbound session")
	ctx, cancel := context.WithTimeout(op.ctx, 15*time.Second)
	defer cancel()
	p := program("", "runner", "/run", 0)
	service := object.Object{APIVersion: object.GroupWarren, Kind: object.KindService,
		Metadata: object.Metadata{Name: "runner"}, Spec: []byte(`{"program":"runner"}`)}
	// The NodePolicy would lock the principal out of its own management:
	// it commits under a lockout guard, which rolls back at its deadline.
	guard := nodePolicy("", []object.AcceptRule{}, false)
	before := committed(t, target, object.Identity{Kind: object.KindNodePolicy, Scope: target.fp(), Name: object.FixedName})
	go func() {
		for ctx.Err() == nil {
			if open, _ := target.e.OpenGuards(); len(open) > 0 {
				target.clock.elapsed.Add(int64(2 * time.Minute))
				_ = target.e.CheckGuards()
				return
			}
			time.Sleep(20 * time.Millisecond) // testwait:ok poll interval of a helper goroutine that cannot fail the test
		}
	}()
	// The target's name reaches the operator by replication, which can
	// trail the sessions above.
	testwait.For(t, "the operator to know the target's name", func() bool {
		return len(op.e.State().Members.NameHolders(target.name)) == 1
	})
	results, err := op.n.ApplyOn(ctx, target.name, []object.Object{guard, service, p})
	if err == nil || len(results) != 3 || results[0].Identity.Kind != object.KindProgram ||
		results[1].Identity.Kind != object.KindService || results[0].Decision.Outcome != store.OutcomeCommitted ||
		results[1].Decision.Outcome != store.OutcomeCommitted || results[2].Decision.Outcome != store.OutcomeCommitted ||
		results[2].Guard == nil || results[2].Guard.State != store.GuardRolledBack {
		t.Fatalf("ordered partial apply: %+v, %v", results, err)
	}
	if after := committed(t, target, object.Identity{Kind: object.KindNodePolicy, Scope: target.fp(), Name: object.FixedName}); after.Object.Metadata.UID != before.Object.Metadata.UID ||
		string(after.Object.Spec) != string(before.Object.Spec) {
		t.Fatalf("rollback did not restore the policy: %s", after.Object.Spec)
	}
	id := object.Identity{Kind: object.KindProgram, Scope: target.fp(), Name: "runner"}
	original := committed(t, target, id)
	stopped, err := op.n.StopOn(ctx, target.name, id.Name)
	must(t, err)
	_, err = op.n.StartOn(ctx, target.fp(), id.Name)
	must(t, err)
	started := committed(t, target, id)
	if started.Object.Metadata.UID != original.Object.Metadata.UID ||
		started.Object.Metadata.Annotations[object.AnnBy] != op.fp() || stopped.Decision.Gen == 0 {
		t.Fatal("enabled-only requests lost name, uid or deployment principal")
	}
	results, err = op.n.DeleteByOn(ctx, target.fp(), op.fp())
	must(t, err)
	if len(results) != 2 || results[0].Identity.Kind != object.KindService ||
		results[1].Identity.Kind != object.KindProgram || !committed(t, target, id).Deleted {
		t.Fatalf("delete-by order/results: %+v", results)
	}
	advance(target, 31*24*time.Hour)
	advance(op, 31*24*time.Hour)
	must(t, target.e.Sweep())
	if _, err := target.db.Pruned(id.Key()); err != nil {
		t.Fatal("target did not prune the tombstone", err)
	}
	results, err = op.n.ApplyOn(ctx, target.fp(), []object.Object{p})
	must(t, err)
	if v := committed(t, target, id); len(results) != 1 || v.Deleted || v.Object.Metadata.UID == original.Object.Metadata.UID {
		t.Fatal("recreation from the pruned base failed to allocate a fresh uid")
	}
	results, err = op.n.DeleteOn(ctx, target.fp(), []object.Identity{id})
	must(t, err)
	if len(results) != 1 || !committed(t, target, id).Deleted {
		t.Fatal("delete --node did not commit a tombstone")
	}
}

func TestNamedPolicyAuthorization(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	target := h.node("target", true, store.Options{})
	op := h.node("operator", false, store.Options{})
	must(t, root.e.Genesis(root.name))
	target.join(root)
	op.join(root)
	rules := []object.AcceptRule{
		{Name: "deploy", Kinds: []string{object.KindProgram, object.KindExternalProgram}, From: []byte(`{"endorsed":"label:deploy=*"}`)},
		accessKeys("reviewers", []string{object.GrantLogs, object.GrantStatus}, []string{op.fp()}),
		accessKeys("admin", []string{object.GrantAll}, []string{root.fp()}),
	}
	target.publish(nodePolicy(target.fp(), rules, true), false)
	target.connect(root)
	target.connect(op)
	none := receive.RequestBase{Digest: object.BaseNone}
	denied, err := op.e.SubmitRequest(program(target.fp(), "denied", "/work", 0), false, none)
	must(t, err)
	outcome(t, op, target, denied, store.OutcomeNotAccepted)
	if _, err := target.db.Committed(denied.Key()); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("ungranted member changed committed state", err)
	}
	refusedKey := func(name string) string {
		return (object.Identity{Kind: object.KindStatus, Scope: target.fp(), Name: "refused.program-" + name}).Key()
	}
	if _, err := target.db.Version(refusedKey("denied"), target.fp()); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("ungranted member's refusal was published", err)
	}
	label := func(signer, subject, claim string) object.Object {
		return fact(object.KindEndorsement, signer, object.EndorsementName(subject, claim),
			object.EndorsementBody{Subject: subject, Claim: claim})
	}
	// The narrower grant can use a target-endorsed label, while the named
	// rule authorizes label endorsements regardless of its granted kinds.
	target.publish(label(target.fp(), op.fp(), "label:deploy=yes"), false)
	review := op.publish(label(op.fp(), root.fp(), "label:reviewed=yes"), false)
	testwait.For(t, "review label reaches target", func() bool { return target.has(review) })
	for _, kind := range []string{object.GrantLogs, object.GrantStatus, object.KindProgram} {
		ok, err := target.e.Accepted(op.fp(), kind)
		must(t, err)
		if !ok {
			t.Fatalf("%s grant did not match", kind)
		}
	}
	sel := selector.NodeSelector{Endorsed: "label:reviewed=yes", By: "rule:reviewers"}
	ok, err := target.e.MatchesNode(sel, root.fp())
	must(t, err)
	if !ok {
		t.Fatal("named rule did not match an authorized endorser")
	}
	advance(op, time.Second)
	advance(target, time.Second)
	for i, tc := range []struct {
		name, want string
		mutate     func(*object.Object)
	}{
		{"unknown", store.OutcomeUnknownField, func(o *object.Object) { o.Spec = []byte(`{"path":"/work","newField":true}`) }},
		{"bad-uid", store.OutcomeUIDMismatch, func(o *object.Object) { o.Metadata.Created = hlc.Time{Wall: h.now.Add(-time.Second).UnixNano()} }},
		{"forged-by", store.OutcomeNotAccepted, func(o *object.Object) { o.Metadata.Annotations[object.AnnBy] = root.fp() }},
	} {
		o := program(target.fp(), tc.name, "/work", 0)
		o.Metadata.Annotations = map[string]string{object.AnnBase: object.BaseNone}
		tc.mutate(&o)
		v := signed(t, op, o, 6000+uint64(i), hlc.Time{Wall: op.clock.now().UnixNano()}, false)
		_, err := op.db.Commit(&store.Mutation{Versions: []store.Put{{Envelope: v.Envelope}}})
		must(t, err)
		must(t, target.n.Refetch(target.ctx, op.fp(), v.Key(), op.fp()))
		outcome(t, op, target, v, tc.want)
		status, err := target.db.Version(refusedKey(tc.name), target.fp())
		must(t, err)
		stat, err := target.db.Blob(status.Digest)
		must(t, err)
		var body object.StatusBody
		must(t, json.Unmarshal(stat.Object.Body, &body))
		if body.Subject != v.Digest.String() || body.State != tc.want {
			t.Fatalf("wrong refusal status: %+v", body)
		}
	}
	external := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram,
		Metadata: object.Metadata{Scope: target.fp(), Name: "provider"}, Spec: []byte(`{}`)}
	provider := target.publish(external, false)
	link := object.Object{APIVersion: object.GroupPlugin, Kind: object.KindLink,
		Metadata: object.Metadata{Scope: target.fp(), Name: "link"}, Spec: []byte(`{"program":"provider"}`)}
	target.publish(link, false)
	request, err := op.e.SubmitRequest(external, false, observedBase(provider))
	must(t, err)
	if r := outcome(t, op, target, request, store.OutcomeNotAccepted); r.Reason != "plugin-role" {
		t.Fatalf("provider edited without a role grant: %+v", r)
	}
	request, err = root.e.SubmitRequest(external, false, observedBase(provider))
	must(t, err)
	outcome(t, root, target, request, store.OutcomeCommitted)
	// Nobody marks the guard ready here: it rolls back at its deadline and
	// restores the provider's committed version.
	target.clock.elapsed.Add(int64(2 * time.Minute))
	must(t, target.e.CheckGuards())
	if v := committed(t, target, external.Identity()); v.Object.Metadata.Annotations[object.AnnBy] != "" ||
		v.Object.Metadata.UID != provider.Object.Metadata.UID {
		t.Fatalf("guard rollback did not restore the provider: %+v", v.Object.Metadata)
	}

	owned := program(target.fp(), "owned", "/owned", 0)
	stamp := hlc.Time{Wall: h.now.UnixNano()}
	owner := object.Owner{Kind: object.KindDistribution, Scope: root.fp(), Name: "tools",
		UID: object.UID(object.KindDistribution, root.fp(), "tools", stamp)}
	owned.Metadata.Owners = []object.Owner{owner}
	owned.Metadata.Annotations = map[string]string{object.AnnBy: root.fp(), object.AnnBundle: object.DigestOf([]byte("bundle")).String()}
	seq, err := target.db.NextSeq()
	must(t, err)
	installed := signed(t, target, owned, seq, stamp, false)
	_, err = target.db.Commit(&store.Mutation{Principal: root.fp(), Reason: "fixture",
		Versions: []store.Put{{Envelope: installed.Envelope}},
		Changes:  []store.Change{{Key: installed.Key(), After: installed.Digest.String()}}})
	must(t, err)
	ctx, cancel := context.WithTimeout(op.ctx, 5*time.Second)
	defer cancel()
	stopped, err := op.n.StopOn(ctx, target.fp(), owned.Metadata.Name)
	must(t, err)
	md := committed(t, target, owned.Identity()).Object.Metadata
	if len(md.Owners) != 1 || md.Owners[0] != owner || md.UID != installed.Object.Metadata.UID ||
		md.Annotations[object.AnnBy] != root.fp() || md.Annotations[object.AnnRequest] != stopped.Digest ||
		md.Annotations[object.AnnBundle] != owned.Metadata.Annotations[object.AnnBundle] {
		t.Fatalf("enabled-only edit changed ownership or attribution: %+v", md)
	}

	target.publish(nodePolicy(target.fp(), rules[2:], true), false)
	ok, err = target.e.MatchesNode(sel, root.fp())
	must(t, err)
	if ok {
		t.Fatal("deleted rule continues to authorize an endorser")
	}
	if status, err := target.db.Version(refusedKey("unknown"), target.fp()); err != nil || !status.Tomb {
		t.Fatalf("refusal stayed published after loss of grant: %v, %v", status, err)
	}

	guest := h.node("guest", false, store.Options{})
	o := program(target.fp(), "outsider", "/work", 0)
	o.Metadata.Annotations = map[string]string{object.AnnBase: object.BaseNone}
	stamp = hlc.Time{Wall: h.now.UnixNano()}
	o.Metadata.Created = stamp
	o.Metadata.UID = object.UID(o.Kind, target.fp(), o.Metadata.Name, stamp)
	v, err := object.Sign(guest.key, object.Payload{Object: o, Mesh: root.e.State().Mesh, Seq: 1, HLC: stamp})
	must(t, err)
	_, err = root.db.Commit(&store.Mutation{Versions: []store.Put{{Envelope: v.Envelope}}})
	must(t, err)
	must(t, target.n.Refetch(target.ctx, root.fp(), v.Key(), guest.fp()))
	if !target.parked(v) {
		t.Fatal("unknown signer request was not parked")
	}
	if _, err := target.db.Committed(v.Key()); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("unknown signer changed committed state", err)
	}
}

func TestRequestEvaluationRateAcrossRestart(t *testing.T) {
	h := newHarness(t)
	op := h.node("operator", false, store.Options{})
	target := h.node("target", true, store.Options{})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("operator", []string{object.KindProgram}, []string{op.fp()}),
	}, true), false)
	target.connect(op)
	var requests []*object.Version
	for i := range 11 {
		o := program(target.fp(), fmt.Sprintf("rate-%02d", i), "/rate", 0)
		v, err := op.e.SubmitRequest(o, false, receive.RequestBase{Digest: object.BaseNone})
		must(t, err)
		must(t, target.n.Refetch(target.ctx, op.fp(), v.Key(), op.fp()))
		requests = append(requests, v)
	}
	outcome(t, op, target, requests[9], store.OutcomeCommitted)
	queued := requests[10]
	assertPending := func() {
		t.Helper()
		_, err := op.n.RequestOutcome(op.ctx, target.fp(), queued.Digest.String())
		if !upgrade.IsCode(err, "no-request") || !target.has(queued) {
			t.Fatalf("rate-limited request did not stay queued: %v", err)
		}
	}
	assertPending()
	target.stop()
	target.open()
	target.connect(op)
	assertPending()
	advance(target, time.Minute+time.Second)
	must(t, target.e.Sweep())
	// The sweep evaluates what its clock released before it returns, so the
	// decision is in the target's store now. Check it there first: a failure
	// is then the engine's, not a pipe's, and no wait hides it.
	row, err := target.db.Request(queued.Digest.String())
	must(t, err)
	if row.Outcome != store.OutcomeCommitted {
		t.Fatalf("the queued request is %q after the budget window passed and the sweep ran", row.Outcome)
	}
	// One direct call, no retry: assertPending just made a round trip over
	// this session, so a failure here is a real transport fault.
	ctx, cancel := context.WithTimeout(op.ctx, 5*time.Second)
	defer cancel()
	got, err := op.n.RequestOutcome(ctx, target.fp(), queued.Digest.String())
	if err != nil || got.Outcome != store.OutcomeCommitted {
		t.Fatalf("the committed decision over the session: %q, %v", got.Outcome, err)
	}
}

func TestPreRevocationRequestRefusedAfterReadmission(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	target := h.node("target", true, store.Options{})
	signer := h.node("signer", false, store.Options{})
	must(t, root.e.Genesis(root.name))
	target.join(root)
	signer.join(root)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("signer", []string{object.KindProgram}, []string{signer.fp()}),
	}, true), false)
	_ = target.connect(root)
	signerLink := signer.connect(root)
	testwait.For(t, "members know each other", func() bool {
		return target.e.State().Members.Active(signer.fp()) && signer.e.State().Members.Active(target.fp())
	})
	signerLink.Close()
	testwait.For(t, "root retires the signer pipe", func() bool { return root.n.PeerClient(signer.fp()) == nil })

	// The signer signs while the target has no pipe to it, is revoked and
	// then readmitted, both seen by the target before the request arrives.
	v, err := signer.e.SubmitRequest(program(target.fp(), "late", "/late", 0), false,
		receive.RequestBase{Digest: object.BaseNone})
	must(t, err)
	for _, n := range []*testNode{root, target, signer} {
		advance(n, time.Second)
	}
	root.publish(memberFact(root.fp(), signer.fp(), signer.name), true)
	testwait.For(t, "target sees the revocation", func() bool { return !target.e.State().Members.Active(signer.fp()) })
	for _, n := range []*testNode{root, target, signer} {
		advance(n, time.Second)
	}
	_, err = root.e.Sponsor(signer.fp(), signer.name, "invite")
	must(t, err)
	testwait.For(t, "target sees the readmission", func() bool { return target.e.State().Members.Active(signer.fp()) })
	signer.connect(root)
	testwait.For(t, "signer sees the readmission", func() bool { return signer.e.State().Members.Active(signer.fp()) })
	target.connect(signer)
	must(t, target.n.Refetch(target.ctx, signer.fp(), v.Key(), signer.fp()))
	row := func() *store.Request {
		r, err := target.db.Request(v.Digest.String())
		must(t, err)
		return r
	}
	testwait.For(t, "request decided", func() bool {
		r, err := target.db.Request(v.Digest.String())
		return err == nil && store.FinalOutcome(r.Outcome)
	})
	if r := row(); r.Outcome != store.OutcomeNotAccepted || r.Reason != "membership" {
		t.Fatalf("request signed before revocation: %s %s", r.Outcome, r.Reason)
	}
}

func TestHeldRequestSurvivesTargetInactivity(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	sponsor := h.node("sponsor", false, store.Options{})
	target := h.node("target", true, store.Options{})
	must(t, root.e.Genesis(root.name))
	sponsor.join(root)
	target.join(sponsor)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("root", []string{object.KindProgram}, []string{root.fp()}),
	}, true), false)
	link := target.connect(root)
	testwait.For(t, "root knows the target", func() bool { return root.e.State().Members.Active(target.fp()) })
	must(t, target.e.SetRequestHold("guard"))
	v, err := root.e.SubmitRequest(program(target.fp(), "waits", "/waits", 0), false,
		receive.RequestBase{Digest: object.BaseNone})
	must(t, err)
	must(t, target.n.Refetch(target.ctx, root.fp(), v.Key(), root.fp()))
	outcome(t, root, target, v, store.OutcomeHeld)

	// The target's sponsor is revoked, so the target is briefly inactive.
	advance(root, time.Second)
	revocation := root.publish(memberFact(root.fp(), sponsor.fp(), sponsor.name), true)
	target.receive(revocation, receive.Stored)
	testwait.For(t, "target is inactive", func() bool { return !target.e.State().Members.Active(target.fp()) })
	link.Close()
	advance(root, time.Second)
	_, err = root.e.Sponsor(sponsor.fp(), sponsor.name, "invite")
	must(t, err)
	member := memberFact(root.fp(), sponsor.fp(), sponsor.name)
	id := member.Identity()
	row, err := root.db.Version(id.Key(), root.fp())
	must(t, err)
	readmission, err := root.db.Blob(row.Digest)
	must(t, err)
	target.receive(readmission, receive.Stored)
	testwait.For(t, "target is active again", func() bool { return target.e.State().Members.Active(target.fp()) })
	if r, err := target.db.Request(v.Digest.String()); err != nil || r.Outcome != store.OutcomeHeld {
		t.Fatalf("inactivity changed the waiting request: %+v, %v", r, err)
	}
	target.connect(root)
	must(t, target.e.SetRequestHold(""))
	outcome(t, root, target, v, store.OutcomeCommitted)
}

func TestRequestCrashRecoversOneResult(t *testing.T) {
	h := newHarness(t)
	op := h.node("operator", false, store.Options{})
	var armed, fired atomic.Bool
	target := h.node("target", true, store.Options{Faults: &store.Faults{At: func(point string) error {
		if armed.Load() && point == store.PointDBBeforeCommit {
			t.Log("fault point", point)
			fired.Store(true)
			armed.Store(false)
			return errors.New("crash")
		}
		return nil
	}}})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("operator", []string{object.KindProgram}, []string{op.fp()}),
	}, true), false)
	target.connect(op)
	must(t, target.e.SetRequestHold("guard"))
	v, err := op.e.SubmitRequest(program(target.fp(), "crashy", "/crashy", 0), false, receive.RequestBase{Digest: object.BaseNone})
	must(t, err)
	must(t, target.n.Refetch(target.ctx, op.fp(), v.Key(), op.fp()))
	outcome(t, op, target, v, store.OutcomeHeld)

	armed.Store(true)
	if err := target.e.SetRequestHold(""); err == nil || !fired.Load() {
		t.Fatalf("the commit did not crash: %v", err)
	}
	target.stop()
	target.opts.Faults = nil
	target.open()
	target.connect(op)
	crashy := program(target.fp(), "crashy", "/crashy", 0)
	id := crashy.Identity()
	row, err := target.db.Committed(id.Key())
	must(t, err)
	got := outcome(t, op, target, v, store.OutcomeCommitted)
	if got.Gen != row.Gen {
		t.Fatalf("outcome generation %d does not match the committed version's %d", got.Gen, row.Gen)
	}
	must(t, target.e.Sweep())
	after, err := target.db.Committed(id.Key())
	must(t, err)
	if after.Digest != row.Digest || after.Gen != row.Gen {
		t.Fatal("recovery committed the request twice")
	}
	if rows, err := target.db.RequestsFor(id.Key()); err != nil || len(rows) != 1 {
		t.Fatalf("expected one decision row: %v %v", rows, err)
	}
}

func TestReservedProgramRequestRefused(t *testing.T) {
	h := newHarness(t)
	op := h.node("operator", false, store.Options{})
	target := h.node("target", true, store.Options{})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("operator", []string{object.GrantAll}, []string{op.fp()}),
	}, true), false)
	target.connect(op)
	o := program(target.fp(), "warren", "/warren", 0)
	o.Metadata.Annotations = map[string]string{object.AnnBase: object.BaseNone}
	v := signed(t, op, o, 7001, hlc.Time{Wall: h.now.UnixNano()}, false)
	_, err := op.db.Commit(&store.Mutation{Versions: []store.Put{{Envelope: v.Envelope}}})
	must(t, err)
	must(t, target.n.Refetch(target.ctx, op.fp(), v.Key(), op.fp()))
	got := outcome(t, op, target, v, store.OutcomeNotAccepted)
	if got.Reason != "self" {
		t.Fatalf("reserved program refused for %q, want self", got.Reason)
	}
	if _, err := target.db.Committed(v.Key()); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a reserved program was committed: %v", err)
	}
}

func TestRetiredRequestNotReapplied(t *testing.T) {
	h := newHarness(t)
	op := h.node("operator", false, store.Options{})
	target := h.node("target", true, store.Options{})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("operator", []string{object.KindProgram}, []string{op.fp()}),
	}, true), false)
	target.connect(op)
	v, err := op.e.SubmitRequest(program(target.fp(), "named", "/named", 0), false, receive.RequestBase{Digest: object.BaseNone})
	must(t, err)
	must(t, target.n.Refetch(target.ctx, op.fp(), v.Key(), op.fp()))
	first := outcome(t, op, target, v, store.OutcomeCommitted)
	id := v.Object.Identity()
	row, err := target.db.Committed(id.Key())
	must(t, err)

	advance(target, 49*time.Hour)
	must(t, target.e.Sweep())
	target.stop()
	target.open()
	target.connect(op)
	if !target.has(v) {
		t.Fatal("the request named by the committed version was retired")
	}
	must(t, target.n.Refetch(target.ctx, op.fp(), v.Key(), op.fp()))
	must(t, target.e.Sweep())
	after, err := target.db.Committed(id.Key())
	must(t, err)
	if after.Digest != row.Digest || after.Gen != row.Gen {
		t.Fatalf("a retired request was applied again: %+v -> %+v", row, after)
	}
	if got := outcome(t, op, target, v, store.OutcomeCommitted); got != first {
		t.Fatalf("outcome changed: %+v -> %+v", first, got)
	}
}

// admissionFixture is a root, a target that dials out and a signer admitted
// by the given sponsor (the root when sponsor is nil). Both ends know each
// other and have no pipe to one another.
type admissionFixture struct {
	h                    *harness
	root, target, signer *testNode
	sponsor              *testNode
	rootLink             *Session
}

func newAdmissionFixture(t *testing.T, viaSponsor bool) *admissionFixture {
	h := newHarness(t)
	f := &admissionFixture{h: h, root: h.node("root", false, store.Options{}),
		target: h.node("target", true, store.Options{}), signer: h.node("signer", false, store.Options{})}
	must(t, f.root.e.Genesis(f.root.name))
	f.target.join(f.root)
	if viaSponsor {
		f.sponsor = h.node("sponsor", false, store.Options{})
		f.sponsor.join(f.root)
		f.signer.join(f.sponsor)
	} else {
		f.signer.join(f.root)
	}
	f.target.publish(nodePolicy(f.target.fp(), []object.AcceptRule{
		accessKeys("signer", []string{object.KindProgram}, []string{f.signer.fp()}),
	}, true), false)
	f.rootLink = f.target.connect(f.root)
	var links []*Session
	if viaSponsor {
		links = append(links, f.sponsor.connect(f.root), f.signer.connect(f.sponsor))
	} else {
		links = append(links, f.signer.connect(f.root))
	}
	testwait.For(t, "members know each other", func() bool {
		return f.target.e.State().Members.Active(f.signer.fp()) && f.signer.e.State().Members.Active(f.target.fp())
	})
	for _, l := range links {
		l.Close()
	}
	return f
}

// sameFence is true once the signer's own view of its admission matches the
// target's, which is how both know the readmission arrived.
func (f *admissionFixture) sameFence() bool {
	mine := f.signer.e.State().Members.Fence(f.signer.fp())
	return mine == f.target.e.State().Members.Fence(f.signer.fp()) && f.signer.e.State().Members.Active(f.signer.fp())
}

func (f *admissionFixture) advanceAll(d time.Duration) {
	for _, n := range []*testNode{f.root, f.target, f.signer, f.sponsor} {
		if n != nil {
			advance(n, d)
		}
	}
}

func (f *admissionFixture) request(t *testing.T, name string) *object.Version {
	v, err := f.signer.e.SubmitRequest(program(f.target.fp(), name, "/"+name, 0), false,
		receive.RequestBase{Digest: object.BaseNone})
	must(t, err)
	return v
}

func (f *admissionFixture) pull(t *testing.T, v *object.Version) {
	f.target.connect(f.signer)
	must(t, f.target.n.Refetch(f.target.ctx, f.signer.fp(), v.Key(), f.signer.fp()))
}

func TestReadmittedRequestIgnoresClockSkew(t *testing.T) {
	f := newAdmissionFixture(t, false)
	advance(f.target, 50*time.Second)
	f.advanceAll(time.Second)
	f.root.publish(memberFact(f.root.fp(), f.signer.fp(), f.signer.name), true)
	testwait.For(t, "target sees the revocation", func() bool { return !f.target.e.State().Members.Active(f.signer.fp()) })
	f.advanceAll(time.Second)
	_, err := f.root.e.Sponsor(f.signer.fp(), f.signer.name, "invite")
	must(t, err)
	testwait.For(t, "target sees the readmission", func() bool { return f.target.e.State().Members.Active(f.signer.fp()) })
	f.signer.connect(f.root)
	testwait.For(t, "signer sees the readmission", func() bool { return f.sameFence() })
	v := f.request(t, "after")
	f.pull(t, v)
	outcome(t, f.signer, f.target, v, store.OutcomeCommitted)
}

func TestPreUnseenRevocationRequestRefused(t *testing.T) {
	f := newAdmissionFixture(t, false)
	f.rootLink.Close()
	testwait.For(t, "root retires the target pipe", func() bool { return f.root.n.PeerClient(f.target.fp()) == nil })
	v := f.request(t, "unseen")
	f.advanceAll(time.Second)
	f.root.publish(memberFact(f.root.fp(), f.signer.fp(), f.signer.name), true)
	f.advanceAll(time.Second)
	_, err := f.root.e.Sponsor(f.signer.fp(), f.signer.name, "invite")
	must(t, err)
	// The target only ever receives the later endorsement, never the tombstone.
	id := memberFact(f.root.fp(), f.signer.fp(), f.signer.name)
	key := id.Identity().Key()
	f.target.connect(f.root)
	testwait.For(t, "target holds the re-endorsement", func() bool {
		want, err1 := f.root.db.Version(key, f.root.fp())
		got, err2 := f.target.db.Version(key, f.root.fp())
		return err1 == nil && err2 == nil && !want.Tomb && want.Digest == got.Digest
	})
	f.signer.connect(f.root)
	testwait.For(t, "signer sees the readmission", func() bool { return f.sameFence() })
	f.pull(t, v)
	got := outcome(t, f.signer, f.target, v, store.OutcomeNotAccepted)
	if got.Reason != "membership" {
		t.Fatalf("reason %q, want membership", got.Reason)
	}
}

func TestSponsorReissueFencesOlderRequests(t *testing.T) {
	f := newAdmissionFixture(t, true)
	v := f.request(t, "chain")
	f.advanceAll(time.Second)
	f.root.publish(memberFact(f.root.fp(), f.sponsor.fp(), f.sponsor.name), true)
	testwait.For(t, "target loses the signer", func() bool { return !f.target.e.State().Members.Active(f.signer.fp()) })
	f.advanceAll(time.Second)
	_, err := f.root.e.Sponsor(f.sponsor.fp(), f.sponsor.name, "invite")
	must(t, err)
	testwait.For(t, "target regains the signer", func() bool { return f.target.e.State().Members.Active(f.signer.fp()) })
	f.pull(t, v)
	got := outcome(t, f.signer, f.target, v, store.OutcomeNotAccepted)
	if got.Reason != "membership" {
		t.Fatalf("reason %q, want membership", got.Reason)
	}
}

func TestLiveRenewalKeepsPendingRequests(t *testing.T) {
	f := newAdmissionFixture(t, false)
	v := f.request(t, "renewed")
	f.advanceAll(time.Second)
	renewal := f.root.publish(memberFact(f.root.fp(), f.signer.fp(), f.signer.name), false)
	testwait.For(t, "target holds the renewal", func() bool { return f.target.has(renewal) })
	f.pull(t, v)
	outcome(t, f.signer, f.target, v, store.OutcomeCommitted)
}

func TestSkewedSponsorKeepsFreshRequests(t *testing.T) {
	f := newAdmissionFixture(t, false)
	f.root.publish(memberFact(f.root.fp(), f.signer.fp(), f.signer.name), true)
	testwait.For(t, "target sees the revocation", func() bool { return !f.target.e.State().Members.Active(f.signer.fp()) })
	// The sponsor's clock runs 20s ahead, inside the accepted skew.
	advance(f.root, 20*time.Second)
	_, err := f.root.e.Sponsor(f.signer.fp(), f.signer.name, "invite")
	must(t, err)
	testwait.For(t, "target sees the readmission", func() bool { return f.target.e.State().Members.Active(f.signer.fp()) })
	f.signer.connect(f.root)
	testwait.For(t, "signer sees the readmission", func() bool { return f.sameFence() })
	advance(f.signer, 2*time.Second)
	advance(f.target, 2*time.Second)
	v := f.request(t, "skewed")
	f.pull(t, v)
	outcome(t, f.signer, f.target, v, store.OutcomeCommitted)
}

func TestShorterPathKeepsPendingRequests(t *testing.T) {
	f := newAdmissionFixture(t, true)
	v := f.request(t, "reparent")
	f.advanceAll(time.Second)
	// The root endorses the signer directly: depth 1 instead of 2.
	direct := f.root.publish(memberFact(f.root.fp(), f.signer.fp(), f.signer.name), false)
	testwait.For(t, "target holds the direct endorsement", func() bool { return f.target.has(direct) })
	f.pull(t, v)
	outcome(t, f.signer, f.target, v, store.OutcomeCommitted)
}

func TestRecreatedPathKeepsFence(t *testing.T) {
	f := newAdmissionFixture(t, true)
	direct := f.root.publish(memberFact(f.root.fp(), f.signer.fp(), f.signer.name), false)
	testwait.For(t, "target holds the direct endorsement", func() bool { return f.target.has(direct) })
	f.advanceAll(time.Second)
	v := f.request(t, "twopaths")
	f.advanceAll(time.Second)
	f.root.publish(memberFact(f.root.fp(), f.sponsor.fp(), f.sponsor.name), true)
	testwait.For(t, "target loses the sponsor", func() bool { return !f.target.e.State().Members.Active(f.sponsor.fp()) })
	f.advanceAll(time.Second)
	_, err := f.root.e.Sponsor(f.sponsor.fp(), f.sponsor.name, "invite")
	must(t, err)
	testwait.For(t, "target regains the sponsor", func() bool { return f.target.e.State().Members.Active(f.sponsor.fp()) })
	if !f.target.e.State().Members.Active(f.signer.fp()) {
		t.Fatal("the direct path should keep the signer active throughout")
	}
	f.pull(t, v)
	outcome(t, f.signer, f.target, v, store.OutcomeCommitted)
}

func expiringMember(f *admissionFixture, expires time.Time) object.Object {
	exp := expires.UTC().Format(time.RFC3339)
	return fact(object.KindEndorsement, f.root.fp(), object.EndorsementName(f.signer.fp(), "member"),
		object.EndorsementBody{Subject: f.signer.fp(), Claim: "member", Name: f.signer.name, Expires: &exp})
}

func TestLateRenewalFencesLapse(t *testing.T) {
	f := newAdmissionFixture(t, false)
	first := f.root.publish(expiringMember(f, f.root.clock.now().Add(2*time.Minute)), false)
	testwait.For(t, "target holds the expiring endorsement", func() bool { return f.target.has(first) })
	f.advanceAll(time.Second)
	a := f.request(t, "live")
	f.advanceAll(3 * time.Minute)
	// A request signed inside the lapse.
	bo := program(f.target.fp(), "lapse", "/lapse", 0)
	bo.Metadata.Annotations = map[string]string{object.AnnBase: object.BaseNone}
	b := signed(t, f.signer, bo, 9001, hlc.Time{Wall: f.signer.clock.now().UnixNano()}, false)
	_, err := f.signer.db.Commit(&store.Mutation{Versions: []store.Put{{Envelope: b.Envelope}}})
	must(t, err)
	// Two checks at least ten minutes apart decide the expiry.
	for range 2 {
		f.advanceAll(11 * time.Minute)
		must(t, f.root.e.Sweep())
		must(t, f.target.e.Sweep())
	}
	renewal := f.root.publish(expiringMember(f, f.root.clock.now().Add(time.Hour)), false)
	if renewal.Object.Metadata.Created == first.Object.Metadata.Created || renewal.Object.Metadata.Created.Compare(b.HLC) <= 0 {
		t.Fatalf("renewal kept created %v (first %v, lapse request %v)",
			renewal.Object.Metadata.Created, first.Object.Metadata.Created, b.HLC)
	}
	testwait.For(t, "target holds the renewal", func() bool { return f.target.has(renewal) })
	f.signer.connect(f.root)
	testwait.For(t, "signer holds the renewal", func() bool { return f.signer.has(renewal) && f.signer.e.State().Members.Active(f.signer.fp()) })
	f.target.connect(f.signer)
	must(t, f.target.n.Refetch(f.target.ctx, f.signer.fp(), a.Key(), f.signer.fp()))
	must(t, f.target.n.Refetch(f.target.ctx, f.signer.fp(), b.Key(), f.signer.fp()))
	for _, v := range []*object.Version{a, b} {
		if got := outcome(t, f.signer, f.target, v, store.OutcomeNotAccepted); got.Reason != "membership" {
			t.Fatalf("%s: reason %q", v.Key(), got.Reason)
		}
	}
	c := f.request(t, "renewed")
	must(t, f.target.n.Refetch(f.target.ctx, f.signer.fp(), c.Key(), f.signer.fp()))
	outcome(t, f.signer, f.target, c, store.OutcomeCommitted)

	var before [3]RequestResult
	for i, v := range []*object.Version{a, b, c} {
		r, err := f.signer.n.RequestOutcome(f.signer.ctx, f.target.fp(), v.Digest.String())
		must(t, err)
		before[i] = r
	}
	f.target.stop()
	f.target.open()
	f.target.connect(f.signer)
	for i, v := range []*object.Version{a, b, c} {
		r, err := f.signer.n.RequestOutcome(f.signer.ctx, f.target.fp(), v.Digest.String())
		must(t, err)
		if r != before[i] {
			t.Fatalf("outcome of %s changed across restart: %+v -> %+v", v.Key(), before[i], r)
		}
	}
}

func TestGraceRenewalKeepsCreated(t *testing.T) {
	f := newAdmissionFixture(t, false)
	first := f.root.publish(expiringMember(f, f.root.clock.now().Add(2*time.Minute)), false)
	testwait.For(t, "target holds the expiring endorsement", func() bool { return f.target.has(first) })
	f.advanceAll(time.Second)
	v := f.request(t, "grace")
	f.advanceAll(3 * time.Minute)
	renewal := f.root.publish(expiringMember(f, f.root.clock.now().Add(time.Hour)), false)
	if renewal.Object.Metadata.Created != first.Object.Metadata.Created {
		t.Fatal("a renewal before the expiry was decided changed created")
	}
	testwait.For(t, "target holds the renewal", func() bool { return f.target.has(renewal) })
	f.pull(t, v)
	outcome(t, f.signer, f.target, v, store.OutcomeCommitted)
}
