package peer

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// guardFixture: an operator granted `*` on a dial-only target. The target
// dialled the operator, so the operator reaches it only over reverse pipes.
func guardFixture(t *testing.T) (h *harness, op, target *testNode) {
	h = newHarness(t)
	op = h.node("operator", false, store.Options{})
	target = h.node("target", true, store.Options{})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
	}, true), false)
	target.connect(op)
	testwait.For(t, "operator reaches the target", func() bool { return op.n.PeerClient(target.fp()) != nil })
	return h, op, target
}

func policyKey(target *testNode) object.Identity {
	return object.Identity{Kind: object.KindNodePolicy, Scope: target.fp(), Name: object.FixedName}
}

func openGuard(t *testing.T, target *testNode) *store.Guard {
	t.Helper()
	var g *store.Guard
	testwait.For(t, "an open guard", func() bool {
		open, err := target.e.OpenGuards()
		must(t, err)
		if len(open) == 1 {
			g = open[0]
		}
		return g != nil
	})
	return g
}

func TestGuardConfirmOverReversePipe(t *testing.T) {
	_, op, target := guardFixture(t)
	ctx, cancel := context.WithTimeout(op.ctx, 20*time.Second)
	defer cancel()
	next := nodePolicy("", []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
		accessKeys("viewer", []string{object.GrantStatus}, []string{op.fp()}),
	}, true)
	type applied struct {
		res []ChangeResult
		err error
	}
	done := make(chan applied, 1)
	go func() {
		res, err := op.n.ApplyOn(ctx, target.fp(), []object.Object{next})
		done <- applied{res, err}
	}()
	g := openGuard(t, target)
	if g.Principal != op.fp() || g.SubjectKind != "request" || g.State != store.GuardCommitted {
		t.Fatalf("guard: %+v", g)
	}
	// While the guard is open, other remote commits are held.
	held, err := op.e.SubmitRequest(program(target.fp(), "held", "/work", 0), false, receive.RequestBase{Digest: object.BaseNone})
	must(t, err)
	outcome(t, op, target, held, store.OutcomeHeld)

	// A confirm before ready, and one over a pipe opened before ready,
	// count for nothing.
	if err := op.n.ConfirmGuard(ctx, target.fp(), g.Gen, g.Attempt); !upgrade.IsCode(err, "guard-early") {
		t.Fatalf("confirm before ready: %v", err)
	}
	principal, at, err := target.e.GuardReady(g.Attempt)
	must(t, err)
	if principal != op.fp() {
		t.Fatal("wrong principal")
	}
	if err := op.n.ConfirmGuard(ctx, target.fp(), g.Gen, g.Attempt); !upgrade.IsCode(err, "guard-early") {
		t.Fatalf("confirm over an old pipe: %v", err)
	}
	if err := op.n.ConfirmGuard(ctx, target.fp(), g.Gen, newAttemptLike(g.Attempt)); !upgrade.IsCode(err, "no-guard") {
		t.Fatalf("confirm of another attempt: %v", err)
	}
	if err := op.n.ConfirmGuard(ctx, target.fp(), g.Gen+1, g.Attempt); !upgrade.IsCode(err, "no-guard") {
		t.Fatalf("confirm of another generation: %v", err)
	}
	// Ready closes the principal's older channels; the dial-only target
	// redials and the operator's Warren confirms over the new reverse pipe.
	target.n.CloseSessions(op.fp(), at)
	target.clock.elapsed.Add(int64(time.Millisecond))
	target.connect(op)
	r, _ := testwait.Recv(t, done, "the apply to finish")
	if r.err != nil || len(r.res) != 1 || r.res[0].Guard == nil || r.res[0].Guard.State != store.GuardConfirmed {
		t.Fatalf("apply: %+v %v", r.res, r.err)
	}
	if v := committed(t, target, policyKey(target)); v.Object.Metadata.Annotations[object.AnnRequest] != r.res[0].Digest {
		t.Fatal("the confirmed policy is not committed")
	}
	outcome(t, op, target, held, store.OutcomeCommitted)
	// The confirm is bound to that attempt: repeating it changes nothing,
	// and a deadline passing later does not roll a confirmed guard back.
	target.clock.elapsed.Add(int64(time.Hour))
	must(t, target.e.CheckGuards())
	if v := committed(t, target, policyKey(target)); v.Object.Metadata.Annotations[object.AnnRequest] != r.res[0].Digest {
		t.Fatal("a confirmed guard rolled back")
	}

	// GET /v1/peer/requests lists the operator's outcomes only.
	list, err := op.n.Requests(ctx, target.fp())
	must(t, err)
	if len(list) < 2 {
		t.Fatalf("requests: %+v", list)
	}
}

func newAttemptLike(a string) string {
	if a[0] == 'a' {
		return "b" + a[1:]
	}
	return "a" + a[1:]
}

func TestGuardRollbackAfterClockStep(t *testing.T) {
	_, op, target := guardFixture(t)
	original := committed(t, target, policyKey(target))
	next := nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
		accessKeys("viewer", []string{object.GrantLogs}, []string{op.fp()}),
	}, true)
	request, err := op.e.SubmitRequest(next, false, observedBase(original))
	must(t, err)
	outcome(t, op, target, request, store.OutcomeCommitted)
	g := openGuard(t, target)
	if _, _, err := target.e.GuardReady(g.Attempt); err != nil {
		t.Fatal(err)
	}
	// The wall clock steps back an hour, and the node restarts long before
	// any deadline: a restart with an open guard rolls it back.
	target.clock.wall.Add(int64(-time.Hour))
	target.stop()
	target.open()
	v := committed(t, target, policyKey(target))
	if string(v.Object.Spec) != string(original.Object.Spec) || v.Object.Metadata.UID != original.Object.Metadata.UID {
		t.Fatalf("restart did not roll the guard back: %s", v.Object.Spec)
	}
	rows, err := target.db.Guards()
	must(t, err)
	if len(rows) != 1 || rows[0].State != store.GuardRolledBack {
		t.Fatalf("guard rows: %+v", rows)
	}
	status, err := target.db.Version((object.Identity{Kind: object.KindStatus, Scope: target.fp(), Name: receive.GuardStatusName}).Key(), target.fp())
	must(t, err)
	sv, err := target.db.Blob(status.Digest)
	must(t, err)
	var body object.StatusBody
	must(t, json.Unmarshal(sv.Object.Body, &body))
	if body.State != store.GuardRolledBack || body.Subject != request.Digest.String() {
		t.Fatalf("guard status: %+v", body)
	}
	// A second restart neither re-applies nor rolls back again.
	target.stop()
	target.open()
	if again := committed(t, target, policyKey(target)); again.Digest != v.Digest {
		t.Fatal("a second restart changed the policy")
	}
	// The request keeps its committed outcome; its guard says rolled back.
	target.connect(op)
	gs, err := op.n.Guards(op.ctx, target.fp(), request.Digest.String())
	must(t, err)
	if len(gs) != 1 || gs[0].State != store.GuardRolledBack {
		t.Fatalf("guards: %+v", gs)
	}
}

func TestGuardWaitsForSignerAndReadyDeadline(t *testing.T) {
	h := newHarness(t)
	op := h.node("operator", false, store.Options{})
	target := h.node("target", false, store.Options{})
	relay := h.node("relay", false, store.Options{})
	must(t, op.e.Genesis(op.name))
	target.join(op)
	relay.join(op)
	target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
	}, false), false)
	original := committed(t, target, policyKey(target))
	// The request reaches the target through the relay only: without a
	// direct channel to its signer it waits.
	request, err := op.e.SubmitRequest(nodePolicy(target.fp(), []object.AcceptRule{}, false), false, observedBase(original))
	must(t, err)
	relay.connect(op)
	testwait.For(t, "relay holds the request", func() bool {
		_, err := relay.db.Blob(request.Digest.String())
		return err == nil
	})
	target.connect(relay)
	testwait.For(t, "target holds the request", func() bool {
		_, err := target.db.Blob(request.Digest.String())
		return err == nil
	})
	testwait.For(t, "waiting-for-signer", func() bool {
		row, err := target.db.Request(request.Digest.String())
		return err == nil && row.Outcome == store.OutcomeWaitingForSigner
	})
	// A direct channel lets it commit; the guard never becomes ready and
	// rolls back at the ready deadline.
	target.connect(op)
	outcome(t, op, target, request, store.OutcomeCommitted)
	openGuard(t, target)
	target.clock.elapsed.Add(int64(61 * time.Second))
	must(t, target.e.CheckGuards())
	if v := committed(t, target, policyKey(target)); string(v.Object.Spec) != string(original.Object.Spec) {
		t.Fatal("ready deadline did not roll back")
	}
}

// A local change made while a guard is open is left out of its rollback.
func TestGuardRollbackLeavesLocalChanges(t *testing.T) {
	_, op, target := guardFixture(t)
	original := committed(t, target, policyKey(target))
	request, err := op.e.SubmitRequest(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
		accessKeys("viewer", []string{object.GrantLogs}, []string{op.fp()}),
	}, true), false, observedBase(original))
	must(t, err)
	outcome(t, op, target, request, store.OutcomeCommitted)
	openGuard(t, target)
	local := target.publish(nodePolicy(target.fp(), []object.AcceptRule{
		accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
		accessKeys("local", []string{object.GrantStatus}, []string{op.fp()}),
	}, true), false)
	target.clock.elapsed.Add(int64(2 * time.Minute))
	must(t, target.e.CheckGuards())
	if v := committed(t, target, policyKey(target)); v.Digest != local.Digest {
		t.Fatalf("the rollback replaced a local change: %s", v.Object.Spec)
	}
	rows, err := target.db.Guards()
	must(t, err)
	if len(rows) != 1 || rows[0].State != store.GuardRolledBack {
		t.Fatalf("guards: %+v", rows)
	}
}

// A guard that misses its ready deadline names what the host says it was
// waiting for, whichever path enforces the deadline: the host's own guard
// check or the engine's periodic sweep.
func TestGuardReadyDeadlineReasonNamesWhatWasWaited(t *testing.T) {
	for name, enforce := range map[string]func(*testNode) error{
		"check": func(n *testNode) error { return n.e.CheckGuards() },
		"sweep": func(n *testNode) error { return n.e.Sweep() },
	} {
		t.Run(name, func(t *testing.T) {
			_, op, target := guardFixture(t)
			var asked atomic.Int32
			target.e.SetGuardExplainer(func(g *store.Guard) string { asked.Add(1); return "plug still stopping" })
			original := committed(t, target, policyKey(target))
			request, err := op.e.SubmitRequest(nodePolicy(target.fp(), []object.AcceptRule{
				accessKeys("admin", []string{object.GrantAll}, []string{op.fp()}),
				accessKeys("viewer", []string{object.GrantLogs}, []string{op.fp()}),
			}, true), false, observedBase(original))
			must(t, err)
			outcome(t, op, target, request, store.OutcomeCommitted)
			openGuard(t, target)
			target.clock.elapsed.Add(int64(61 * time.Second))
			must(t, enforce(target))
			rows, err := target.db.Guards()
			must(t, err)
			if len(rows) != 1 {
				t.Fatalf("guards: %d, asked %d", len(rows), asked.Load())
			}
			if rows[0].State != store.GuardRolledBack || rows[0].Reason != "ready deadline passed: plug still stopping" || asked.Load() != 1 {
				t.Fatalf("guard state %q reason %q, asked %d", rows[0].State, rows[0].Reason, asked.Load())
			}
		})
	}
}
