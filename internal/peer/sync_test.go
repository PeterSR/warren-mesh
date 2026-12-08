package peer

import (
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestFilteredPageAtScanLimitReportsMore(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(a)
	m := &store.Mutation{}
	for i := 0; i < 256; i++ {
		v := signed(t, b, program(b.fp(), fmt.Sprintf("hidden-%d", i), "/test", 0), uint64(100+i),
			hlc.Time{Wall: h.now.UnixNano()}, false)
		m.Versions = append(m.Versions, store.Put{Envelope: v.Envelope})
	}
	before, err := a.db.Revision()
	must(t, err)
	_, err = a.db.Commit(m)
	must(t, err)
	must(t, a.n.SetPolicy(true, false))
	cs := c.connect(a)
	p, err := c.n.fetch(c.ctx, cs.Client(), url.Values{}, "")
	must(t, err)
	p, err = c.n.fetch(c.ctx, cs.Client(), url.Values{"since": {fmt.Sprint(before)}, "epoch": {p.Epoch}}, "")
	must(t, err)
	if len(p.Objects) != 0 || !p.More || p.Next != before+256 {
		t.Fatalf("exact scan-limit page lost its continuation: %+v", p)
	}
}

func TestRefreshReusesDecodedEndorsements(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	m := &store.Mutation{}
	for i := 0; i < 80; i++ {
		v := signed(t, a, memberFact(a.fp(), key(t).Fingerprint(), "guest"), uint64(10+i),
			hlc.Time{Wall: h.now.UnixNano()}, false)
		m.Versions = append(m.Versions, store.Put{Envelope: v.Envelope})
	}
	_, err := a.db.Commit(m)
	must(t, err)
	must(t, a.e.Sweep())
	rows, err := a.db.ByKind(object.KindEndorsement)
	must(t, err)
	load := testing.AllocsPerRun(3, func() {
		for _, row := range rows {
			_, err := a.db.Blob(row.Digest)
			must(t, err)
		}
	})
	refresh := testing.AllocsPerRun(3, func() { must(t, a.e.Sweep()) })
	if refresh >= load {
		t.Fatalf("steady-state sweep allocates as much as reparsing every blob: %.0f vs %.0f", refresh, load)
	}
}

func TestFrozenOwnListedVersionParks(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	v := a.publish(serviceName(a.fp(), "listed"), false)
	_, err := a.e.PrepareLeave()
	must(t, err)
	// Model an exact listed object missing from a restored node.
	_, err = a.db.Commit(&store.Mutation{Removals: []store.Removal{{Key: v.Key(), Signer: v.Signer}}})
	must(t, err)
	a.receive(v, receive.Parked)
	if !a.parked(v) || a.has(v) {
		t.Fatal("frozen node did not retain the deferred recovery")
	}
}

func TestParkedTimestampSurvivesMembershipChanges(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	a.publish(memberFact(a.fp(), b.fp(), b.name), true)
	v := signed(t, b, program(b.fp(), "future", "/test", 0), 100,
		hlc.Time{Wall: h.now.Add(time.Hour).UnixNano()}, false)
	a.receive(v, receive.Parked)
	rows, err := a.db.Parked()
	must(t, err)
	if len(rows) != 1 || rows[0].Reason != "no-claim" {
		t.Fatalf("unexpected parked rows: %+v", rows)
	}
	at := rows[0].At
	a.clock.wall.Add(int64(time.Second))
	_, err = a.e.Sponsor(b.fp(), b.name, "invite")
	must(t, err)
	must(t, a.e.Sweep())
	rows, err = a.db.Parked()
	must(t, err)
	if len(rows) != 1 || rows[0].Reason != "clock-ahead" || rows[0].At != at {
		t.Fatalf("rejudging the version changed its original parking time: %+v", rows)
	}
	a.stop()
	a.open()
	if !a.parked(v) {
		t.Fatal("restart lost a still-parked version")
	}
}

func TestServingRestartKeepsSyncCursor(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	must(t, root.e.Genesis(root.name))
	b.join(root)
	// Exercise an incarnation and relay generation above their defaults.
	root.publish(memberFact(root.fp(), b.fp(), b.name), true)
	_, err := root.e.Sponsor(b.fp(), b.name, "invite")
	must(t, err)
	must(t, root.n.SetPolicy(true, false))
	must(t, root.n.SetPolicy(true, true))
	must(t, root.n.SetPolicy(true, false))
	root.config.NoRelay = true
	old := root.publish(program(root.fp(), "old", "/test", 0), false)
	cs := b.connect(root)
	testwait.For(t, "initial full sync", func() bool {
		at, _ := b.db.LastFullSync(root.fp())
		return !at.IsZero() && b.caughtUp(root) && b.has(old)
	})
	before, err := b.db.SyncProgress(root.fp())
	must(t, err)
	root.stop()
	testwait.Closed(t, cs.Done(), "the serving restart to retire the old pipe")
	root.open()
	_, err = b.db.Commit(&store.Mutation{Removals: []store.Removal{{Key: old.Key(), Signer: old.Signer}}})
	must(t, err)
	next := root.publish(program(root.fp(), "new", "/test", 0), false)
	_ = b.connect(root)
	testwait.For(t, "new revision arrives after serving restart", func() bool { return b.has(next) && b.caughtUp(root) })
	after, err := b.db.SyncProgress(root.fp())
	must(t, err)
	if before.Epoch != after.Epoch || b.has(old) {
		t.Fatal("serving restart forced a full scan")
	}
}
