package peer

import (
	"bytes"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestCursorWaitsForJournalRecovery(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	var crash atomic.Bool
	c := h.node("charlie", true, store.Options{Faults: &store.Faults{At: func(p string) error {
		if p == store.PointDBBeforeCommit && crash.CompareAndSwap(true, false) {
			return errors.New("stop before SQLite commit")
		}
		return nil
	}}})
	must(t, a.e.Genesis(a.name))
	c.join(a)
	cs := c.connect(a)
	testwait.For(t, "initial full pass", func() bool {
		at, err := c.db.LastFullSync(a.fp())
		revision, _ := a.db.Revision()
		progress, _ := c.db.SyncProgress(a.fp())
		return err == nil && !at.IsZero() && a.e.State().Members.Name(c.fp()) == c.name && progress.Cursor >= revision
	})
	prior, err := c.db.SyncProgress(a.fp())
	must(t, err)
	crash.Store(true)
	v := a.publish(program(a.fp(), "after-crash", "/program", 0), false)
	target, err := a.db.Version(v.Key(), a.fp())
	must(t, err)
	testwait.For(t, "peer retirement after injected crash", func() bool {
		select {
		case <-cs.Done():
			return errors.Is(c.e.State().Err, store.ErrBroken)
		default:
			return false
		}
	})
	stalled, err := c.db.SyncProgress(a.fp())
	must(t, err)
	if stalled.Epoch != prior.Epoch || stalled.Cursor >= target.Rev || c.has(v) {
		t.Fatalf("cursor covered revision %d before apply: %+v -> %+v", target.Rev, prior, stalled)
	}
	c.stop()
	c.open()
	if !c.has(v) {
		t.Fatal("restart did not replay the signed version")
	}
	_ = c.connect(a)
	testwait.For(t, "cursor advances after replay", func() bool {
		p, _ := c.db.SyncProgress(a.fp())
		return p.Epoch == prior.Epoch && p.Cursor >= target.Rev
	})
}

func TestDailyFullSyncRepairsPastRevision(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	c.join(a)
	v := a.publish(program(a.fp(), "old-revision", "/old", 0), false)
	_ = c.connect(a)
	testwait.For(t, "initial full sync", func() bool {
		last, err := c.db.LastFullSync(a.fp())
		return err == nil && !last.IsZero() && c.has(v)
	})
	// Model an ordinary version missing after its cursor was checkpointed.
	// The session is live, so the removal must not land inside an export
	// charlie is serving to alpha: that export would read v's row and then
	// miss its blob, and the engine stops on such a store fault.
	removeLocked(t, c, store.Removal{Key: v.Key(), Signer: v.Signer})
	c.clock.elapsed.Add(int64(fullInterval))
	next := a.publish(program(a.fp(), "new-revision", "/new", 0), false)
	testwait.For(t, "daily full pass restores older revision", func() bool { return c.has(next) && c.has(v) })
}

func TestFullReserveSuspendsRevocationAcrossRestart(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	lim := store.DefaultLimits()
	lim.StoreBytes, lim.ReserveBytes = 7000, 1000
	c := h.node("charlie", true, store.Options{Limits: &lim})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(a)
	mesh, chain, err := b.e.Proof(b.fp())
	must(t, err)
	must(t, c.e.Authorize(b.fp(), mesh, chain))
	old, err := object.ParseVersion(chain[len(chain)-1])
	must(t, err)
	o := old.Object
	o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 8000)}
	revoked := signed(t, a, o, old.Seq+40, old.HLC, true)
	raw, err := object.MarshalEnvelope(revoked.Envelope)
	must(t, err)
	if _, err := c.e.Receive(raw); !errors.Is(err, receive.ErrSuspended) {
		t.Fatalf("revocation at hard limit: %v", err)
	}
	if c.e.State().Members.Active(b.fp()) || !c.has(old) {
		t.Fatal("quota failure did not suspend the old grant")
	}
	c.stop()
	c.open()
	if c.e.State().Members.Active(b.fp()) {
		t.Fatal("restart re-enabled a suspended grant")
	}
	c.receive(old, receive.Stale)
	o.Metadata.Annotations = nil
	smaller := signed(t, a, o, revoked.Seq+1, old.HLC, true)
	c.receive(smaller, receive.Stored)
	if !c.has(smaller) || c.e.State().Members.Active(b.fp()) {
		t.Fatal("newer compact revocation did not replace the blocked grant")
	}
}

func TestExpiryUsesDistinctMonotonicChecks(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	fp := key(t).Fingerprint()
	expires := a.clock.now().Add(time.Minute).Format(time.RFC3339)
	o := fact(object.KindEndorsement, a.fp(), object.EndorsementName(fp, "member"),
		object.EndorsementBody{Subject: fp, Claim: "member", Name: "guest", Expires: &expires})
	claim := a.publish(o, false)
	a.clock.wall.Add(int64(2 * time.Hour))
	must(t, a.e.Sweep())
	if !a.e.State().Members.Active(fp) || a.e.State().Resync == 0 {
		t.Fatal("one forward step removed the grant or missed resync")
	}
	a.clock.elapsed.Add(int64(9 * time.Minute))
	must(t, a.e.Sweep())
	if !a.e.State().Members.Active(fp) {
		t.Fatal("expiry accepted before the monotonic interval")
	}
	a.stop()
	a.open()
	a.clock.elapsed.Add(int64(time.Minute))
	must(t, a.e.Sweep())
	if !a.e.State().Members.Active(fp) {
		t.Fatal("expiry witness was carried over restart")
	}
	a.clock.elapsed.Add(int64(9 * time.Minute))
	must(t, a.e.Sweep())
	decided, err := a.db.ExpiryDecided(claim.Digest.String())
	must(t, err)
	if !decided || a.e.State().Members.Active(fp) {
		t.Fatal("expiry was not committed after the second check")
	}
	a.clock.wall.Store(0)
	must(t, a.e.Sweep())
	if a.e.State().Members.Active(fp) {
		t.Fatal("backward wall step revived a decided expiry")
	}
}

func TestOwnStateRegressionAndPruning(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	local := a.publish(program(a.fp(), "existing", "/local", 0), false)
	newer := signed(t, a, program(a.fp(), "existing", "/peer", 0), local.Seq+50, local.HLC, false)
	a.receive(newer, receive.Stored)
	cur, err := a.db.Version(local.Key(), a.fp())
	must(t, err)
	reasserted, err := a.db.Blob(cur.Digest)
	must(t, err)
	if cur.Seq <= newer.Seq || !bytes.Equal(reasserted.Object.Spec, local.Object.Spec) {
		t.Fatal("regression replaced the committed spec or failed to raise the sequence")
	}
	unknown := signed(t, a, program(a.fp(), "unknown", "/peer", 0), cur.Seq+50, local.HLC, false)
	a.receive(unknown, receive.Stored)
	tomb, err := a.db.Version(unknown.Key(), a.fp())
	must(t, err)
	if !tomb.Tomb || tomb.Seq <= unknown.Seq {
		t.Fatal("unknown committed identity was not re-tombstoned")
	}
	wish := signed(t, a, serviceName(a.fp(), "recovered-name"), tomb.Seq+50, local.HLC, false)
	a.receive(wish, receive.Stored)
	if !a.has(wish) || a.e.State().StateRegressed != 3 {
		t.Fatal("mesh-scoped version not adopted or state-regressed counter is wrong")
	}

	status := a.publish(fact(object.KindStatus, a.fp(), "node.summary", object.StatusBody{State: "ready"}), false)
	remote := signed(t, b, fact(object.KindStatus, b.fp(), "node.summary", object.StatusBody{State: "ready"}), 500,
		hlc.Time{Wall: a.clock.now().UnixNano()}, false)
	a.receive(remote, receive.Stored)
	a.clock.wall.Add(int64(16 * 24 * time.Hour))
	a.clock.elapsed.Add(int64(16 * 24 * time.Hour))
	must(t, a.e.Sweep())
	currentStatus, err := a.db.Version(status.Key(), a.fp())
	must(t, err)
	if currentStatus.Seq <= status.Seq || !a.has(remote) {
		t.Fatal("live own Status was not refreshed or remote Status expired early")
	}
	a.clock.wall.Add(int64(15 * 24 * time.Hour))
	a.clock.elapsed.Add(int64(15 * 24 * time.Hour))
	must(t, a.e.Sweep())
	if a.has(remote) {
		t.Fatal("expired remote Status was kept")
	}
	pruned, err := a.db.Pruned(unknown.Key())
	must(t, err)
	if pruned.Digest != tomb.Digest {
		t.Fatal("own tombstone was not recorded at prune")
	}
	a.receive(unknown, receive.Stale)

	a.clock.wall.Add(int64(-3 * time.Minute))
	if _, err := a.e.Publish(program(a.fp(), "behind", "/x", 0), false); !errors.Is(err, receive.ErrClockAhead) {
		t.Fatalf("signing across a backward step returned %v", err)
	}
	a.clock.wall.Add(int64(2 * time.Minute))
	if !a.e.State().ClockAhead {
		t.Fatal("clock-ahead cleared before the floor was reached")
	}
	must(t, a.e.ResetClock())
	a.publish(program(a.fp(), "recovered", "/local", 0), false)
	unexpected := signed(t, a, fact(object.KindLeave, a.fp(), "node", object.LeaveBody{Inventory: []string{}}), 1, local.HLC, false)
	a.receive(unexpected, receive.Stored)
	if _, err := a.e.PrepareLeave(); !errors.Is(err, receive.ErrLeft) {
		t.Fatalf("unexpected own Leave was eligible for automatic wipe: %v", err)
	}
	a.stop()
	a.open()
	if !a.e.State().Departing || a.e.State().StateRegressed != 4 {
		t.Fatal("regression and unexpected own Leave were not durable")
	}
}
