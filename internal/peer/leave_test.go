package peer

import (
	"bufio"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func postLeave(sender, receiver *testNode, v *object.Version, items ...*object.Version) error {
	c, err := dial(sender.ctx, sender.h, receiver.name, receiver.fp(), sender.key)
	if err != nil {
		return err
	}
	defer c.Close()
	envs := make([]envelope, 0, len(items))
	for _, item := range items {
		envs = append(envs, envelope{item.Envelope})
	}
	_, err = request(c, leavePath, wireLeave{envelope{v.Envelope}, envs}, false)
	return err
}

func TestLeaveUploadRequiresMembership(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", false, store.Options{})
	d := h.node("delta", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(a)
	d.join(b)
	a.publish(memberFact(a.fp(), b.fp(), b.name), true)
	for _, p := range []*testNode{d, b, c} {
		t.Run(p.name, func(t *testing.T) {
			stamp := hlc.Time{Wall: p.clock.now().UnixNano()}
			v := signed(t, p, serviceName(p.fp(), "inventory"), 100, stamp, false)
			leave := signed(t, p, fact(object.KindLeave, p.fp(), "node", object.LeaveBody{Inventory: []string{v.Digest.String()}}), 1, stamp, false)
			items := []*object.Version{v}
			if p == c {
				must(t, postLeave(p, a, leave, v))
				allowLeaveRetry(a, p)
				a.publish(memberFact(a.fp(), p.fp(), p.name), true)
				must(t, postLeave(p, a, leave, v))
				allowLeaveRetry(a, p)
				leave = signed(t, p, fact(object.KindLeave, p.fp(), "node", object.LeaveBody{Inventory: []string{}}), 1, stamp, false)
				items = nil
			}
			err := postLeave(p, a, leave, items...)
			var reply *upgrade.Error
			if !errors.As(err, &reply) || reply.Status != http.StatusForbidden || a.has(leave) || (p != c && a.has(v)) {
				t.Fatalf("unauthorized Leave changed state or returned wrong status: %v", err)
			}
			if _, err := a.db.Equivocation(p.fp()); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("upload created an equivocation: %v", err)
			}
		})
	}
}

func TestLeaveInventoryBoundedCommits(t *testing.T) {
	h := newHarness(t)
	commits := make(chan struct{}, 100)
	a := h.node("alpha", false, store.Options{Faults: &store.Faults{At: func(p string) error {
		if p == store.PointJournalAfterSync {
			commits <- struct{}{}
		}
		return nil
	}}})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	for i := 0; i < 12; i++ {
		b.publish(serviceName(b.fp(), fmt.Sprintf("kept-%d", i)), false)
	}
	for len(commits) > 0 {
		<-commits
	}
	must(t, b.n.SendLeave(b.ctx, h, a.name, a.fp()))
	if got := len(commits); got > 4 {
		t.Fatalf("one upload used %d journal commits", got)
	}
}

func TestLeaveUploadCompletesAtSignerLimit(t *testing.T) {
	h := newHarness(t)
	lim := store.DefaultLimits()
	lim.SignerVersions = 3
	a := h.node("alpha", false, store.Options{Limits: &lim})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	v := b.publish(serviceName(b.fp(), "third-version"), false)
	must(t, b.n.SendLeave(b.ctx, h, a.name, a.fp()))
	if !a.has(v) {
		t.Fatal("Leave consumed the last slot needed by its own inventory")
	}
}

func TestRefillSurvivesReadmissionCrash(t *testing.T) {
	h := newHarness(t)
	crash := false
	a := h.node("alpha", false, store.Options{Faults: &store.Faults{At: func(p string) error {
		if crash && p == store.PointDBAfterCommit {
			crash = false
			return errors.New("stop after commit")
		}
		return nil
	}}})
	b := h.node("beta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	payload := b.publish(serviceName(b.fp(), "evicted"), false)
	a.receive(payload, receive.Stored)
	a.publish(memberFact(a.fp(), b.fp(), b.name), true)
	a.clock.wall.Add(int64(25 * time.Hour))
	a.clock.elapsed.Add(int64(25 * time.Hour))
	must(t, a.e.Sweep())
	if a.has(payload) || a.e.State().Resync != 0 {
		t.Fatal("expected an actual eviction without a refill request")
	}
	crash = true
	if _, err := a.e.Sponsor(b.fp(), b.name, "invite"); err == nil || crash {
		t.Fatalf("expected crash after durable re-admission: %v", err)
	}
	for i := 0; i < 2; i++ {
		a.stop()
		a.open()
		if !a.e.State().Members.Active(b.fp()) || a.e.State().Resync == 0 {
			t.Fatalf("restart %d lost re-admission or its refill request", i+1)
		}
	}
}

func TestBlockedLeaveClearReexportsOlderRows(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(a)
	kept := b.publish(serviceName(b.fp(), "hidden"), false)
	a.receive(kept, receive.Stored)
	exchange, err := b.e.PrepareLeave()
	must(t, err)
	leave, err := object.ParseVersion(exchange.Leave)
	must(t, err)
	_, err = a.db.Commit(&store.Mutation{Meta: map[string]string{"leave-blocked:" + b.fp(): leave.Digest.String()}})
	must(t, err)
	must(t, a.e.Sweep())
	cs := c.connect(a)
	testwait.For(t, "cursor passes the blocked row", func() bool {
		p, _ := c.db.SyncProgress(a.fp())
		r, _ := a.db.Revision()
		return p.Epoch != "" && p.Cursor >= r && !c.has(kept)
	})
	before, err := c.db.SyncProgress(a.fp())
	must(t, err)
	a.receive(leave, receive.Stored)
	testwait.For(t, "old listed row is exported in the new epoch", func() bool {
		p, _ := c.db.SyncProgress(a.fp())
		return cs.Client() != nil && p.Epoch != before.Epoch && c.has(kept)
	})
}

func TestListedQuotaRefusalKeepsRevocation(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	leaver := h.node("leaver", true, store.Options{})
	lim := store.DefaultLimits()
	lim.StoreBytes, lim.ReserveBytes = 14_000, 5_000
	receiver := h.node("receiver", true, store.Options{Limits: &lim})
	must(t, root.e.Genesis(root.name))
	receiver.join(root)
	leaver.join(root)
	guest := key(t).Fingerprint()
	root.publish(memberFact(root.fp(), guest, "guest"), false)
	filler := root.publish(program(root.fp(), "fill", "/test", 4700), false)
	cs := receiver.connect(root)
	testwait.For(t, "initial pipe fills the ordinary quota", func() bool {
		at, _ := receiver.db.LastFullSync(root.fp())
		return !at.IsZero() && receiver.caughtUp(root) && receiver.has(filler) && receiver.e.State().Members.Active(guest)
	})
	o := serviceName(leaver.fp(), "listed")
	o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 5_000)}
	listed := leaver.publish(o, false)
	exchange, err := leaver.e.PrepareLeave()
	must(t, err)
	leave, err := object.ParseVersion(exchange.Leave)
	must(t, err)
	must(t, leaver.n.SendLeave(leaver.ctx, h, root.name, root.fp()))
	testwait.For(t, "receiver durably stores the Leave", func() bool { return receiver.has(leave) })
	revoked := root.publish(memberFact(root.fp(), guest, "guest"), true)
	testwait.For(t, "sync checkpoints the later revocation despite the listed refusal", func() bool {
		return receiver.caughtUp(root) && receiver.has(revoked) && !receiver.e.State().Members.Active(guest)
	})
	if receiver.has(listed) || receiver.e.State().Resync != 0 || cs.Client() == nil {
		t.Fatal("quota-full receiver stored the listed wish, requested a repeated resync, or retired the session")
	}
}

func TestLeaveRejectsRevokedKey(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	must(t, root.e.Genesis(root.name))
	b.join(root)
	root.publish(memberFact(root.fp(), b.fp(), b.name), true)
	c, err := dial(b.ctx, h, root.name, root.fp(), b.key)
	must(t, err)
	defer c.Close()
	must(t, c.SetDeadline(time.Now().Add(testwait.Timeout()))) // testwait:ok deadline passed to product code, scaled
	_, err = fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: warren\r\nContent-Length: %d\r\n\r\n", leavePath, leaveBytes)
	must(t, err)
	// Send only the headers. Reading the body before authorization deadlocks
	// this exchange until its deadline.
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	must(t, err)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want forbidden", resp.StatusCode)
	}
}

func TestRevokedLeaverRetryAcks(t *testing.T) {
	h := newHarness(t)
	root := h.node("root", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	must(t, root.e.Genesis(root.name))
	b.join(root)
	var inventory []*object.Version
	for i := range 3 {
		o := serviceName(b.fp(), fmt.Sprintf("kept-%d", i))
		o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("x", 150_000)}
		inventory = append(inventory, b.publish(o, false))
	}
	exchange, err := b.e.PrepareLeave()
	must(t, err)
	leave, err := object.ParseVersion(exchange.Leave)
	must(t, err)
	root.receive(leave, receive.Stored)
	root.publish(memberFact(root.fp(), b.fp(), b.name), true)
	must(t, postLeave(b, root, leave))
	allowLeaveRetry(root, b)
	must(t, b.n.SendLeave(b.ctx, h, root.name, root.fp()))
	ack, err := b.e.LeaveAcknowledged()
	must(t, err)
	if !ack || !root.has(leave) {
		t.Fatal("receipt-only retry did not acknowledge the stored Leave")
	}
	for _, v := range inventory {
		if root.has(v) {
			t.Fatal("receipt-only retry stored inventory")
		}
	}
}
