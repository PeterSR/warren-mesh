package peer

import (
	"bufio"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"modernc.org/sqlite"
)

func advance(p *testNode, d time.Duration) {
	p.clock.wall.Add(int64(d))
	p.clock.elapsed.Add(int64(d))
}

func allowLeaveRetry(receiver, sender *testNode) {
	testwait.For(receiver.h.t, "Leave upload releases its slot", func() bool {
		receiver.n.mu.Lock()
		defer receiver.n.mu.Unlock()
		return !receiver.n.leaveUploads[sender.fp()].inFlight
	})
	advance(receiver, leaveRetryInterval)
}

func TestLeaveFirstSurvivesUnknownRetention(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(b)
	_, chain, err := c.e.Proof(c.fp())
	must(t, err)
	admission, err := object.ParseVersion(chain[len(chain)-1])
	must(t, err)
	exchange, err := c.e.PrepareLeave()
	must(t, err)
	leave, err := object.ParseVersion(exchange.Leave)
	must(t, err)
	a.receive(leave, receive.Stored)
	advance(a, 25*time.Hour)
	must(t, a.e.Sweep())
	a.stop()
	a.open()
	a.receive(admission, receive.Stored)
	view := a.e.State().Members
	if !view.Reachable(c.fp()) || !view.Left(c.fp()) || view.Active(c.fp()) || !a.has(leave) {
		t.Fatal("late membership evidence reactivated a departed key")
	}
}

func TestUnknownLeaveProofsHaveSeparateQuota(t *testing.T) {
	for _, byBytes := range []bool{false, true} {
		t.Run(fmt.Sprintf("bytes=%v", byBytes), func(t *testing.T) {
			h := newHarness(t)
			lim := store.DefaultLimits()
			lim.ParkedUnknownAll = 1
			if byBytes {
				lim.UnknownLeaveBytes = 2_000
			} else {
				lim.UnknownLeaveProofs = 2
			}
			a := h.node("alpha", false, store.Options{Limits: &lim})
			b := h.node("beta", false, store.Options{})
			c := h.node("charlie", true, store.Options{})
			d := h.node("delta", true, store.Options{})
			must(t, a.e.Genesis(a.name))
			b.join(a)
			c.join(b)
			d.join(b)

			stamp := hlc.Time{Wall: h.now.UnixNano()}
			unknownClaim := d.publish(memberFact(d.fp(), key(t).Fingerprint(), "guest"), false)
			a.receive(unknownClaim, receive.Stored)
			o := fact(object.KindLeave, c.fp(), "node", object.LeaveBody{Inventory: []string{}})
			o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 420)}
			first := signed(t, c, o, 1, stamp, false)
			second := signed(t, c, o, 1, hlc.Time{Wall: stamp.Wall - 1}, false)
			a.receive(first, receive.Stored)
			a.receive(second, receive.Stored)

			o = fact(object.KindLeave, d.fp(), "node", object.LeaveBody{Inventory: []string{}})
			o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 420)}
			over := signed(t, d, o, 1, stamp, false)
			a.receive(over, receive.Stored)
			if a.e.State().Resync != 0 || a.has(first) {
				t.Fatal("a full unknown Leave cap should evict the oldest proof without a full scan")
			}
			if _, err := a.db.Equivocation(c.fp()); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("eviction kept the evicted signer's equivocation: %v", err)
			}
			advance(a, 25*time.Hour)
			must(t, a.e.Sweep())
			a.stop()
			a.open()
			removal := store.Removal{Key: over.Key(), Signer: over.Signer}
			if _, err := a.db.Commit(&store.Mutation{Removals: []store.Removal{removal}}); !errors.Is(err, store.ErrBadMutation) {
				t.Fatalf("store allowed a new Leave removal: %v", err)
			}
			if !a.has(over) || a.has(unknownClaim) {
				t.Fatal("retention should preserve the Leave proof and expire ordinary unknown evidence")
			}
			prior := a.e.State().Resync
			_, chain, err := c.e.Proof(c.fp())
			must(t, err)
			admission, err := object.ParseVersion(chain[len(chain)-1])
			must(t, err)
			a.receive(admission, receive.Stored)
			if a.e.State().Resync != prior+1 {
				t.Fatal("first reachability of an evicted signer did not schedule a refill")
			}
		})
	}
}

// A Leave refused at the unknown-Leave cap or at the store quota must leave
// the refill flag set, so first reachability of its signer requests a scan.
func TestRefusedUnknownLeaveRequestsRefill(t *testing.T) {
	for _, quota := range []bool{false, true} {
		t.Run(fmt.Sprintf("storeQuota=%v", quota), func(t *testing.T) {
			h := newHarness(t)
			lim := store.DefaultLimits()
			if quota {
				lim.StoreBytes, lim.ReserveBytes = 5_000, 2_000
			} else {
				lim.UnknownLeaveBytes = 500
			}
			a := h.node("alpha", false, store.Options{Limits: &lim})
			b := h.node("beta", false, store.Options{})
			c := h.node("charlie", true, store.Options{})
			must(t, a.e.Genesis(a.name))
			b.join(a)
			c.join(b)
			o := fact(object.KindLeave, c.fp(), "node", object.LeaveBody{Inventory: []string{}})
			o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 6_000)}
			big := signed(t, c, o, 1, hlc.Time{Wall: h.now.UnixNano()}, false)
			a.receive(big, receive.Refused)
			_, chain, err := c.e.Proof(c.fp())
			must(t, err)
			admission, err := object.ParseVersion(chain[len(chain)-1])
			must(t, err)
			prior := a.e.State().Resync
			a.receive(admission, receive.Stored)
			if a.e.State().Resync != prior+1 {
				t.Fatal("refused unknown Leave did not schedule a refill on first reachability")
			}
		})
	}
}

// Throwaway signers cannot fill the unknown Leave cap for good.
func TestUnknownLeaveCapEvictsOldestFirst(t *testing.T) {
	h := newHarness(t)
	lim := store.DefaultLimits()
	lim.UnknownLeaveProofs = 2
	a := h.node("alpha", false, store.Options{Limits: &lim})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	var leaves []*object.Version
	var nodes []*testNode
	for _, name := range []string{"c1", "c2", "c3"} {
		n := h.node(name, true, store.Options{})
		n.join(b)
		nodes = append(nodes, n)
		o := fact(object.KindLeave, n.fp(), "node", object.LeaveBody{Inventory: []string{}})
		leaves = append(leaves, signed(t, n, o, 1, hlc.Time{Wall: h.now.UnixNano()}, false))
		a.receive(leaves[len(leaves)-1], receive.Stored)
	}
	if a.has(leaves[0]) || !a.has(leaves[1]) || !a.has(leaves[2]) {
		t.Fatal("the oldest unknown Leave was not the one evicted")
	}
	_, chain, err := nodes[0].e.Proof(nodes[0].fp())
	must(t, err)
	admission, err := object.ParseVersion(chain[len(chain)-1])
	must(t, err)
	prior := a.e.State().Resync
	a.receive(admission, receive.Stored)
	if a.e.State().Resync != prior+1 {
		t.Fatal("eviction did not schedule a refill for first reachability")
	}
	b.setRelayVersions(nil, []*object.Version{leaves[0]})
	_ = b.connect(a)
	testwait.For(t, "refill restores the evicted Leave", func() bool {
		_, generation, err := a.db.FullSyncProgress(b.fp())
		_, pending, flagErr := a.db.Meta("unknown-evidence-refill")
		return err == nil && flagErr == nil && !pending && generation == prior+1 && a.has(leaves[0])
	})
	if view := a.e.State().Members; view.Active(nodes[0].fp()) || !view.Left(nodes[0].fp()) {
		t.Fatal("the leaver is still Active after the refill")
	}
}

// Endorsement tombstones of unknown signers have their own cap and do not
// consume the parked unknown-evidence budget.
func TestUnknownTombstonesDoNotBlockEvidence(t *testing.T) {
	h := newHarness(t)
	lim := store.DefaultLimits()
	lim.ParkedUnknownAll = 2
	a := h.node("alpha", false, store.Options{Limits: &lim})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(b)
	for i := range 2 {
		n := h.node(fmt.Sprintf("throwaway%d", i), true, store.Options{})
		n.join(b)
		a.receive(n.publish(memberFact(n.fp(), key(t).Fingerprint(), "guest"), true), receive.Stored)
		advance(a, 25*time.Hour)
		must(t, a.e.Sweep())
	}
	for i := range 2 {
		a.receive(c.publish(memberFact(c.fp(), key(t).Fingerprint(), fmt.Sprintf("real%d", i)), false), receive.Stored)
	}
}

func TestUnknownTombstoneCapEvictsOldestFirst(t *testing.T) {
	h := newHarness(t)
	lim := store.DefaultLimits()
	lim.UnknownTombstones = 2
	a := h.node("alpha", false, store.Options{Limits: &lim})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	var tombs []*object.Version
	var nodes []*testNode
	for _, name := range []string{"t1", "t2", "t3"} {
		n := h.node(name, true, store.Options{})
		n.join(b)
		nodes = append(nodes, n)
		tombs = append(tombs, n.publish(memberFact(n.fp(), key(t).Fingerprint(), "guest"), true))
		a.receive(tombs[len(tombs)-1], receive.Stored)
	}
	if a.has(tombs[0]) || !a.has(tombs[1]) || !a.has(tombs[2]) {
		t.Fatal("the oldest unknown tombstone was not the one evicted")
	}
	if _, err := a.db.EvictedRecord(tombs[0].Key(), nodes[0].fp()); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("eviction left a watermark for a never-reachable signer")
	}
	_, chain, err := nodes[0].e.Proof(nodes[0].fp())
	must(t, err)
	admission, err := object.ParseVersion(chain[len(chain)-1])
	must(t, err)
	prior := a.e.State().Resync
	a.receive(admission, receive.Stored)
	if a.e.State().Resync != prior+1 {
		t.Fatal("eviction did not schedule a refill for first reachability")
	}
	b.setRelayVersions(nil, []*object.Version{tombs[0]})
	_ = b.connect(a)
	testwait.For(t, "refill restores the evicted tombstone", func() bool {
		_, generation, err := a.db.FullSyncProgress(b.fp())
		_, pending, flagErr := a.db.Meta("unknown-evidence-refill")
		return err == nil && flagErr == nil && !pending && generation == prior+1 && a.has(tombs[0])
	})
}

func TestFirstReachabilityRequestsRefill(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	d := h.node("delta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	d.join(a)
	b.join(d)
	c.join(b)
	_, chain, err := b.e.Proof(b.fp())
	must(t, err)
	admission, err := object.ParseVersion(chain[len(chain)-1])
	must(t, err)
	_, chain, err = c.e.Proof(c.fp())
	must(t, err)
	otherAdmission, err := object.ParseVersion(chain[len(chain)-1])
	must(t, err)
	v := b.publish(program(b.fp(), "parked", "/test", 0), false)
	a.receive(v, receive.Parked)
	claim := b.publish(memberFact(b.fp(), key(t).Fingerprint(), "guest"), false)
	a.receive(claim, receive.Stored)
	advance(a, 25*time.Hour)
	must(t, a.e.Sweep())
	if a.has(claim) || a.parked(v) {
		t.Fatal("unknown evidence did not expire")
	}
	a.stop()
	a.open()
	prior := a.e.State().Resync
	a.receive(admission, receive.Stored)
	if a.e.State().Resync != prior+1 {
		t.Fatal("first reachability did not schedule recovery of dropped evidence")
	}
	a.stop()
	a.open()
	if a.e.State().Resync != prior+1 {
		t.Fatal("restart lost the pending refill generation")
	}
	d.setRelayVersions(nil, []*object.Version{claim, v})
	_ = d.connect(a)
	testwait.For(t, "refill completes over the paired pipes", func() bool {
		_, generation, err := a.db.FullSyncProgress(d.fp())
		_, pending, flagErr := a.db.Meta("unknown-evidence-refill")
		return err == nil && flagErr == nil && !pending && generation == prior+1 && a.has(claim) && a.has(v)
	})
	a.receive(otherAdmission, receive.Stored)
	if a.e.State().Resync != prior+1 {
		t.Fatal("one recorded drop scheduled multiple refills")
	}
}

func TestStoreQuotaRefusalWaitsForDailySync(t *testing.T) {
	h := newHarness(t)
	lim := store.DefaultLimits()
	lim.StoreBytes, lim.ReserveBytes = 10_000, 2_000
	a := h.node("alpha", false, store.Options{Limits: &lim})
	b := h.node("beta", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	o := serviceName(b.fp(), "large")
	o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 10_000)}
	v := b.publish(o, false)
	exchange, err := b.e.PrepareLeave()
	must(t, err)
	leave, err := object.ParseVersion(exchange.Leave)
	must(t, err)
	a.receive(leave, receive.Stored)
	prior := a.e.State().Resync
	for range 3 {
		a.receive(v, receive.Refused)
		advance(a, 11*time.Minute)
	}
	if a.e.State().Resync != prior {
		t.Fatal("store quota refusals requested repeated full scans")
	}
}

func TestQuotaRefusedUnknownRevocationIsRemembered(t *testing.T) {
	h := newHarness(t)
	lim := store.DefaultLimits()
	lim.StoreBytes, lim.ReserveBytes = 8_000, 2_000
	a := h.node("alpha", false, store.Options{Limits: &lim})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(b)
	o := memberFact(c.fp(), key(t).Fingerprint(), "guest")
	live := c.publish(o, false)
	a.receive(live, receive.Stored)
	o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 9_000)}
	tomb := signed(t, c, o, live.Seq+1, live.HLC, true)
	a.receive(tomb, receive.Refused)
	a.stop()
	a.open()
	w, err := a.db.EvictedRecord(tomb.Key(), c.fp())
	must(t, err)
	if w.Digest != tomb.Digest.String() {
		t.Fatal("quota-refused revocation did not leave its exact watermark")
	}
	_, chain, err := c.e.Proof(c.fp())
	must(t, err)
	admission, err := object.ParseVersion(chain[len(chain)-1])
	must(t, err)
	a.receive(admission, receive.Stored)
	body, err := live.EndorsementBody()
	must(t, err)
	if a.e.State().Members.Reachable(body.Subject) {
		t.Fatal("stored grant became effective after its signer was admitted")
	}
}

func TestParkingAreaCapacityStillThrottlesResync(t *testing.T) {
	h := newHarness(t)
	lim := store.DefaultLimits()
	lim.ParkedPerSigner = 1
	lim.StoreBytes, lim.ReserveBytes = 8_000, 2_000
	a := h.node("alpha", false, store.Options{Limits: &lim})
	b := h.node("beta", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	stamp := hlc.Time{Wall: h.now.Add(time.Hour).UnixNano()}
	tooLarge := signed(t, b, program(b.fp(), "store-full", "/test", 8_000), 100, stamp, false)
	a.receive(tooLarge, receive.Refused)
	if a.e.State().Resync != 0 {
		t.Fatal("store quota encountered before parking requested a full scan")
	}
	first := signed(t, b, program(b.fp(), "parked", "/test", 0), 101, stamp, false)
	second := signed(t, b, program(b.fp(), "overflow", "/test", 0), 102, stamp, false)
	a.receive(first, receive.Parked)
	a.receive(second, receive.Refused)
	a.receive(second, receive.Refused)
	if a.e.State().Resync != 1 {
		t.Fatal("full parking area did not request one throttled resync")
	}
	advance(a, 11*time.Minute)
	a.receive(second, receive.Refused)
	if a.e.State().Resync != 2 {
		t.Fatal("parking resync did not resume after the throttle interval")
	}
}

func TestStatusOnlyEvictionRefills(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	v := b.publish(fact(object.KindStatus, b.fp(), "node.summary", object.StatusBody{State: "ready"}), false)
	a.receive(v, receive.Stored)
	a.publish(memberFact(a.fp(), b.fp(), b.name), true)
	advance(a, 25*time.Hour)
	must(t, a.e.Sweep())
	if a.has(v) {
		t.Fatal("unreachable Status still stored")
	}
	a.stop()
	a.open()
	prior := a.e.State().Resync
	_, err := a.e.Sponsor(b.fp(), b.name, "invite")
	must(t, err)
	if a.e.State().Resync != prior+1 {
		t.Fatal("Status-only eviction did not schedule a refill")
	}
}

var evictionProbeID atomic.Uint64

func TestRevocationOnlySignerNotRescanned(t *testing.T) {
	fn := fmt.Sprintf("eviction_read_%d", evictionProbeID.Add(1))
	var scans int
	must(t, sqlite.RegisterScalarFunction(fn, 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		scans++
		return args[0], nil
	}))
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	guest := key(t).Fingerprint()
	tomb := b.publish(memberFact(b.fp(), guest, "guest"), true)
	a.receive(tomb, receive.Stored)
	v := b.publish(serviceName(b.fp(), "old"), false)
	a.receive(v, receive.Stored)
	a.publish(memberFact(a.fp(), b.fp(), b.name), true)
	advance(a, 25*time.Hour)
	must(t, a.e.Sweep())
	if a.has(v) || !a.has(tomb) {
		t.Fatal("fixture did not leave only durable revocations")
	}
	another := b.publish(memberFact(b.fp(), key(t).Fingerprint(), "new-evidence"), false)
	a.receive(another, receive.Stored)
	must(t, a.e.Sweep())
	if a.has(another) {
		t.Fatal("new data was skipped because the signer had already been evicted")
	}
	writer, err := sql.Open("sqlite", filepath.Join(a.db.Dir(), "warren.db"))
	must(t, err)
	defer writer.Close()
	_, err = writer.Exec("ALTER TABLE versions RENAME TO original_versions")
	must(t, err)
	// BySigner loads hlc even for retained tombstones. Membership derives
	// rank through the watermark join, so mask out this scan's join use.
	_, err = writer.Exec(fmt.Sprintf(`CREATE VIEW versions AS SELECT key,signer,digest,seq,
		CASE WHEN signer='%s' AND tomb=1 THEN %s(hlc) ELSE hlc END AS hlc,rev,kind,tomb
		FROM original_versions`, b.fp(), fn))
	must(t, err)
	must(t, a.e.Sweep())
	if scans != 0 {
		t.Fatalf("eviction reread %d retained tombstones without new arrivals", scans)
	}
}

func leaveHeaders(t *testing.T, sender, receiver *testNode, size int) *http.Response {
	t.Helper()
	c, err := dial(sender.ctx, sender.h, receiver.name, receiver.fp(), sender.key)
	must(t, err)
	t.Cleanup(func() { _ = c.Close() })
	must(t, c.SetDeadline(time.Now().Add(testwait.Timeout()))) // testwait:ok deadline passed to product code, scaled
	_, err = fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: warren\r\nContent-Length: %d\r\n\r\n", leavePath, size)
	must(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	must(t, err)
	return resp
}

func TestLeaveRetryRejectsUnknownEvidence(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(b)
	exchange, err := c.e.PrepareLeave()
	must(t, err)
	leave, err := object.ParseVersion(exchange.Leave)
	must(t, err)
	a.receive(leave, receive.Stored)
	resp := leaveHeaders(t, c, a, leaveBytes)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unknown TLS key could upload from stored evidence: %d", resp.StatusCode)
	}
	exchange, err = b.e.PrepareLeave()
	must(t, err)
	leave, err = object.ParseVersion(exchange.Leave)
	must(t, err)
	a.receive(leave, receive.Stored)
	a.publish(memberFact(a.fp(), b.fp(), b.name), true)
	resp = leaveHeaders(t, b, a, leaveBytes)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("receipt-only retry could upload a full inventory: %d", resp.StatusCode)
	}
	must(t, postLeave(b, a, leave))
	err = postLeave(b, a, leave)
	var refusal *upgrade.Error
	if !errors.As(err, &refusal) || refusal.Status != http.StatusTooManyRequests {
		t.Fatalf("rapid repeated retry returned %v", err)
	}
	allowLeaveRetry(a, b)
	must(t, postLeave(b, a, leave))
}

func TestStoreRefusesUnsafeLeaveForget(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	other := b.publish(serviceName(b.fp(), "x"), false)
	exchange, err := b.e.PrepareLeave()
	must(t, err)
	leave, err := object.ParseVersion(exchange.Leave)
	must(t, err)
	a.receive(leave, receive.Stored)
	refill := map[string]string{"unknown-evidence-refill": "pending"}
	for name, m := range map[string]*store.Mutation{
		"known member": {Removals: []store.Removal{{Key: leave.Key(), Signer: b.fp(), Forget: true}}, Meta: refill},
		"self":         {Removals: []store.Removal{{Key: leave.Key(), Signer: a.fp(), Forget: true}}, Meta: refill},
		"not a Leave":  {Removals: []store.Removal{{Key: other.Key(), Signer: b.fp(), Forget: true}}, Meta: refill},
	} {
		if _, err := a.db.Commit(m); !errors.Is(err, store.ErrBadMutation) {
			t.Fatalf("%s: store accepted an unsafe forget: %v", name, err)
		}
	}
	if !a.has(leave) {
		t.Fatal("a refused forget removed the Leave")
	}
}
