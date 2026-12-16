package peer

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

type clock struct {
	origin        time.Time
	wall, elapsed atomic.Int64
}

func (c *clock) now() time.Time      { return c.origin.Add(time.Duration(c.wall.Load())) }
func (c *clock) mono() time.Duration { return time.Duration(c.elapsed.Load()) }

type harness struct {
	t     *testing.T
	ctx   context.Context
	mu    sync.Mutex
	nodes map[string]*testNode
	now   time.Time
	// pipe makes the two ends of a channel: net.Pipe, or real sockets.
	pipe func() (net.Conn, net.Conn)
}

type testNode struct {
	h         *harness
	name, dir string
	key       *nodekey.Key
	clock     clock
	opts      store.Options
	config    Options
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	db *store.Store
	e  *receive.Engine
	n  *Node
}

func key(t *testing.T) *nodekey.Key {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(nil)
	must(t, err)
	k, err := nodekey.New(priv)
	must(t, err)
	return k
}

func newHarness(t *testing.T) *harness {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &harness{t: t, ctx: ctx, nodes: map[string]*testNode{}, now: time.Now().Round(0)}
}

func (h *harness) node(name string, dialOnly bool, opts store.Options) *testNode {
	h.t.Helper()
	p := &testNode{h: h, name: name, dir: h.t.TempDir(), key: key(h.t), opts: opts}
	p.clock.origin = h.now
	p.opts.Now, p.opts.Self = p.clock.now, p.fp()
	p.config = Options{DialOnly: dialOnly, Admit: func(_ context.Context, req JoinRequest) (string, error) {
		if req.Secret != "admission-test" || req.Key == "" {
			return "", errors.New("bad invitation")
		}
		return "invite", nil
	}}
	p.open()
	h.t.Cleanup(p.stop)
	return p
}

func (p *testNode) open() {
	p.h.t.Helper()
	p.ctx, p.cancel = context.WithCancel(p.h.ctx)
	db, err := store.Open(p.dir, p.opts)
	must(p.h.t, err)
	e, err := receive.Open(db, p.key, receive.Options{Now: p.clock.now, Elapsed: p.clock.mono})
	must(p.h.t, err)
	n, err := New(e, p.key, p.config)
	must(p.h.t, err)
	p.db, p.e, p.n = db, e, n
	p.h.mu.Lock()
	p.h.nodes[p.name] = p
	p.h.mu.Unlock()
}

func (p *testNode) stop() {
	p.h.mu.Lock()
	if p.h.nodes[p.name] != p {
		p.h.mu.Unlock()
		return
	}
	delete(p.h.nodes, p.name)
	p.cancel()
	p.h.mu.Unlock()
	p.wg.Wait()
	must(p.h.t, p.db.Close())
}

func (p *testNode) fp() string { return p.key.Fingerprint() }

func (h *harness) Dial(ctx context.Context, address string) (*own.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	p := h.nodes[address]
	if p == nil {
		h.mu.Unlock()
		return nil, net.ErrClosed
	}
	pipe := h.pipe
	if pipe == nil {
		pipe = net.Pipe
	}
	client, server := pipe()
	p.wg.Add(1)
	h.mu.Unlock()
	go func() {
		defer p.wg.Done()
		p.n.Incoming(WithVia(p.ctx, viaOf(ctx)), own.Wrap(server), "test-route", nil)
	}()
	return own.Wrap(client), nil
}

func (p *testNode) join(sponsor *testNode) {
	p.h.t.Helper()
	must(p.h.t, p.n.Join(p.ctx, p.h, sponsor.name, sponsor.fp(), sponsor.e.State().Mesh, p.name, "admission-test", ""))
}

func (p *testNode) connect(other *testNode) *Session {
	p.h.t.Helper()
	// A restarted node's old pipes close with it, but the far node drops its
	// inbound session for this key only when it notices; Connect would be
	// refused as already up until then.
	testwait.For(p.h.t, "far node drops the stale inbound session", func() bool { return !other.hasSession(p.fp(), true) })
	s, err := p.n.Connect(p.ctx, p.h, other.name, other.fp())
	must(p.h.t, err)
	p.h.t.Cleanup(s.Close)
	return s
}

// hasSession reports whether the node holds a session for key.
func (p *testNode) hasSession(key string, inbound bool) bool {
	p.n.mu.Lock()
	defer p.n.mu.Unlock()
	return p.n.sessions[sessionKey{key, inbound}] != nil
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func program(scope, name, path string, pad int) object.Object {
	spec, _ := json.Marshal(map[string]any{"path": path, "args": []string{strings.Repeat("x", pad)}})
	return object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram,
		Metadata: object.Metadata{Scope: scope, Name: name}, Spec: spec}
}

func fact(kind, scope, name string, body any) object.Object {
	raw, _ := json.Marshal(body)
	return object.Object{APIVersion: object.GroupWarren, Kind: kind, Metadata: object.Metadata{Scope: scope, Name: name}, Body: raw}
}

func memberFact(signer, subject, name string) object.Object {
	return fact(object.KindEndorsement, signer, object.EndorsementName(subject, "member"),
		object.EndorsementBody{Subject: subject, Claim: "member", Name: name})
}

func serviceName(signer, name string) object.Object {
	return object.Object{APIVersion: object.GroupWarren, Kind: object.KindServiceName,
		Metadata: object.Metadata{Scope: signer, Name: name}, Spec: json.RawMessage("{}")}
}

func (p *testNode) publish(o object.Object, deleted bool) *object.Version {
	p.h.t.Helper()
	v, err := p.e.Publish(o, deleted)
	must(p.h.t, err)
	return v
}

func signed(t *testing.T, p *testNode, o object.Object, seq uint64, h hlc.Time, deleted bool) *object.Version {
	t.Helper()
	if o.Metadata.Created.IsZero() {
		o.Metadata.Created = h
	}
	o.Metadata.UID = object.UID(o.Kind, o.Metadata.Scope, o.Metadata.Name, o.Metadata.Created)
	if deleted {
		o.Body, o.Spec = nil, nil
	}
	v, err := object.Sign(p.key, object.Payload{Object: o, Seq: seq, HLC: h, Mesh: p.e.State().Mesh, Deleted: deleted})
	must(t, err)
	return v
}

func (p *testNode) receive(v *object.Version, want receive.Outcome) {
	p.h.t.Helper()
	raw, err := object.MarshalEnvelope(v.Envelope)
	must(p.h.t, err)
	out, err := p.e.Receive(raw)
	if out != want || err != nil {
		p.h.t.Fatalf("%s received %s, want %s: %v", p.name, out, want, err)
	}
}

// removeLocked removes versions from p's store behind its engine's back,
// with the engine's store lock held, as a test that models a missing
// version must while p serves a session: an export reading between the
// row and its blob would otherwise see the store contradict itself.
func removeLocked(t *testing.T, p *testNode, removals ...store.Removal) {
	t.Helper()
	must(t, p.e.WithStoreLocked(func(db *store.Store) error {
		_, err := db.Commit(&store.Mutation{Removals: removals})
		return err
	}))
}

func (p *testNode) has(v *object.Version) bool {
	row, err := p.db.Version(v.Key(), v.Signer)
	return err == nil && row.Digest == v.Digest.String()
}

func (p *testNode) parked(v *object.Version) bool {
	rows, err := p.db.Parked()
	if err != nil {
		return false
	}
	for _, row := range rows {
		if row.Digest == v.Digest.String() {
			return true
		}
	}
	return false
}

func TestThreeNodesOverPairedPipes(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(b)
	ab := a.connect(b)
	cb := c.connect(b)
	testwait.For(t, "three names over both pipes", func() bool {
		return a.e.State().Members.Name(c.fp()) == c.name && c.e.State().Members.Name(a.fp()) == a.name
	})
	pa := a.publish(program(a.fp(), "alpha-program", "/a", 0), false)
	pc := c.publish(program(c.fp(), "charlie-program", "/c", 0), false)
	testwait.For(t, "objects synced through dial-only node's reverse pipe", func() bool { return a.has(pc) && c.has(pa) })
	if sess, err := b.n.Connect(b.ctx, h, c.name, c.fp()); err == nil {
		sess.Close()
		t.Fatal("dial-only node accepted an inbound parent")
	}

	b.n.mu.Lock()
	parent := b.n.sessions[sessionKey{c.fp(), true}]
	nonce := parent.nonce
	b.n.mu.Unlock()
	raw, err := dial(c.ctx, h, b.name, b.fp(), c.key)
	must(t, err)
	_, err = request(raw, reversePath, reverseRequest{c.e.State().Mesh, c.fp(), b.fp(), nonce}, true)
	_ = raw.Close()
	if !upgrade.IsCode(err, "reverse-refused") {
		t.Fatalf("replayed reverse nonce: %v", err)
	}

	// The receiver parks the future version and advances the remote cursor
	// only after the parked row is durable.
	b.clock.wall.Add(int64(2 * time.Minute))
	pb := b.publish(program(b.fp(), "clock-skew", "/b", 0), false)
	row, err := b.db.Version(pb.Key(), b.fp())
	must(t, err)
	testwait.For(t, "future object parked with its cursor", func() bool {
		progress, _ := c.db.SyncProgress(b.fp())
		return c.parked(pb) && !c.has(pb) && progress.Cursor >= row.Rev
	})
	must(t, c.n.Refetch(c.ctx, b.fp(), pb.Key(), b.fp()))
	offset, err := c.db.PeerClock(b.fp())
	must(t, err)
	if offset.Offset < 110*time.Second {
		t.Fatalf("offset = %v", offset.Offset)
	}
	c.clock.wall.Add(int64(2 * time.Minute))
	must(t, c.e.Sweep())
	if !c.has(pb) || c.parked(pb) {
		t.Fatal("clock catch-up did not unpark the object")
	}
	c.clock.wall.Store(0)

	// A second path keeps Charlie reachable when Beta loses its sponsor.
	a.publish(memberFact(a.fp(), c.fp(), c.name), false)
	bad := a.publish(memberFact(a.fp(), b.fp(), b.name), true)
	ca := c.connect(a)
	testwait.For(t, "revocation closes both pipes of the revoked sponsor", func() bool {
		select {
		case <-cb.Done():
			return c.has(bad) && !c.e.State().Members.Active(b.fp())
		default:
			return false
		}
	})
	testwait.Closed(t, ab.Done(), "the original parent to be dropped after revocation")
	if ca.Client() == nil || !c.e.State().Members.Active(c.fp()) {
		t.Fatal("alternate sponsor path was lost")
	}
	if _, err := b.n.Connect(b.ctx, h, a.name, a.fp()); err == nil {
		t.Fatal("revoked sponsor reopened with old membership proof")
	}
}

// setRelayVersions models what a remote relay has seen so the tests can
// choose the delivery order without writing anything into the receiver.
func (p *testNode) setRelayVersions(remove, add []*object.Version) {
	p.h.t.Helper()
	m := &store.Mutation{}
	for _, v := range remove {
		m.Removals = append(m.Removals, store.Removal{Key: v.Key(), Signer: v.Signer})
	}
	for _, v := range add {
		m.Versions = append(m.Versions, store.Put{Envelope: v.Envelope})
	}
	_, err := p.db.Commit(m)
	must(p.h.t, err)
	must(p.h.t, p.e.Sweep())
	p.publish(program(p.fp(), "relay-update", "/update", 0), false)
}

func (p *testNode) caughtUp(sender *testNode) bool {
	revision, err := sender.db.Revision()
	got, syncErr := p.db.SyncProgress(sender.fp())
	return err == nil && syncErr == nil && got.Epoch != "" && got.Cursor >= revision
}

func TestLeaveOrdersDroppedAcknowledgementAndEquivocation(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", true, store.Options{})
	c := h.node("charlie", false, store.Options{})
	d := h.node("delta", false, store.Options{})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(a)
	d.join(a)
	ba := b.connect(a)
	kept := b.publish(serviceName(b.fp(), "kept"), false)
	testwait.For(t, "inventory before Leave at Alpha", func() bool { return a.has(kept) })
	ba.Close()

	// A relay saw a newer version the leaver did not keep.
	unlisted := signed(t, b, kept.Object, kept.Seq+40, kept.HLC, false)
	d.setRelayVersions(nil, []*object.Version{unlisted})
	da := d.connect(a)
	testwait.For(t, "newer unlisted version before Leave at Alpha", func() bool { return a.has(unlisted) })
	da.Close()

	late := b.publish(serviceName(b.fp(), "late"), false)
	leave, err := b.e.PrepareLeave()
	must(t, err)
	parsed, err := object.ParseVersion(leave.Leave)
	must(t, err)

	// Drop the acknowledgement after the upload is durable.
	conn, err := dial(b.ctx, h, a.name, a.fp(), b.key)
	must(t, err)
	payload, err := json.Marshal(wireLeave{envelope{leave.Leave}, wrapEnvelopes(leave.Inventory)})
	must(t, err)
	req, err := http.NewRequest(http.MethodPost, "http://warren"+leavePath, bytes.NewReader(payload))
	must(t, err)
	must(t, req.Write(conn))
	testwait.For(t, "durable Leave and exact lower-seq inventory", func() bool { return a.has(parsed) && a.has(kept) && a.has(late) })
	_ = conn.Close()
	if ack, err := b.e.LeaveAcknowledged(); err != nil || ack {
		t.Fatalf("unread acknowledgement recorded: %v %v", ack, err)
	}

	// Withhold one listed object at Alpha until the retry replenishes it.
	a.setRelayVersions([]*object.Version{late}, nil)
	cs := c.connect(a)
	testwait.For(t, "Leave arrives before withheld inventory at Charlie", func() bool {
		return c.caughtUp(a) && c.has(parsed) && !c.has(late) && c.e.State().Members.Reachable(b.fp())
	})
	b.stop()
	b.open()
	retry, err := b.e.PrepareLeave()
	must(t, err)
	if retry.Leave != leave.Leave {
		t.Fatal("restart changed signed Leave")
	}
	allowLeaveRetry(a, b)
	must(t, b.n.SendLeave(b.ctx, h, a.name, a.fp()))
	testwait.For(t, "listed inventory follows Leave over the live pipe", func() bool {
		return c.has(late) && c.e.State().Members.Allows(late) && !c.e.State().Members.Active(b.fp())
	})
	b.stop()
	b.open()
	if ack, err := b.e.LeaveAcknowledged(); err != nil || !ack {
		t.Fatalf("retry was not durable: %v %v", ack, err)
	}

	// Delta can actually deliver the unlisted version: Charlie's outgoing
	// filter keeps it from reporting Beta's Leave to that relay first.
	must(t, c.n.SetPolicy(true, false))
	dc := c.connect(d)
	testwait.For(t, "old relay's page with the unlisted version", func() bool { return c.caughtUp(d) })
	if !c.has(kept) || c.has(unlisted) {
		t.Fatal("sync let an unlisted version displace a listed one")
	}

	// A losing second Leave still gets a revision that other peers can pull.
	second := signed(t, b, fact(object.KindLeave, b.fp(), "node", object.LeaveBody{Inventory: []string{}}), 1,
		hlc.Time{Wall: parsed.HLC.Wall - 1}, false)
	d.setRelayVersions(nil, []*object.Version{second})
	testwait.For(t, "both Leaves replicate as an equivocation", func() bool {
		q, err := c.db.Equivocation(b.fp())
		return err == nil && q.A == parsed.Digest.String() && q.B == second.Digest.String()
	})
	if c.e.State().Members.Allows(kept) || c.e.State().Members.Reachable(b.fp()) || cs.Client() == nil || dc.Client() == nil {
		t.Fatal("equivocation retained authority or closed an unrelated session")
	}
	for _, v := range []*object.Version{parsed, second} {
		_, err := c.db.Blob(v.Digest.String())
		must(t, err)
	}
}

func wish(kind, scope, target string) object.Object {
	var spec any
	switch kind {
	case object.KindDistribution:
		spec = map[string]any{"nodes": []any{map[string]any{"keys": []string{target}}},
			"bundles": map[string]any{"linux/amd64": map[string]any{"sha256": strings.Repeat("ab", 32)}}}
	case object.KindRollout:
		spec = map[string]any{"distribution": "sha256:" + strings.Repeat("ab", 32), "waves": [][]string{{target}}}
	case object.KindSecret:
		spec = map[string]any{"nodes": []any{map[string]any{"keys": []string{target}}}, "epoch": "AAAAAAAAAAAAAAAAAAAAAA",
			"recipients": []map[string]string{{"key": scope, "sealed": "hpke1:abc"}}, "data": map[string]string{"token": "aesgcm1:abc"}}
	}
	raw, _ := json.Marshal(spec)
	return object.Object{APIVersion: object.GroupWarren, Kind: kind, Metadata: object.Metadata{Scope: scope, Name: "wish"}, Spec: raw}
}

func TestRevocationEvictionRestartReadmissionReplay(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	c := h.node("charlie", true, store.Options{})
	d := h.node("delta", false, store.Options{})
	must(t, d.e.Genesis(d.name))
	a.join(d)
	b.join(d)
	c.join(b)
	a.config.NoRelay = true
	must(t, a.n.SetPolicy(true, false))
	_ = a.connect(d)
	_, proof, err := c.e.Proof(c.fp())
	must(t, err)
	bc := c.connect(b)
	ba := b.connect(a)
	old, err := object.ParseVersion(proof[len(proof)-1])
	must(t, err)
	live := b.publish(memberFact(b.fp(), c.fp(), c.name), false)
	other := key(t).Fingerprint()
	grant := b.publish(memberFact(b.fp(), other, "spare"), false)
	revocation := b.publish(memberFact(b.fp(), other, "spare"), true)
	stale, current := []*object.Version{old, grant}, []*object.Version{live}
	for _, kind := range []string{object.KindDistribution, object.KindRollout, object.KindSecret} {
		o := wish(kind, b.fp(), a.fp())
		stale = append(stale, b.publish(o, false))
		current = append(current, b.publish(o, false))
	}
	ordinary := b.publish(program(b.fp(), "ordinary", "/old", 0), false)
	testwait.For(t, "live versions and revocation synced and checkpointed", func() bool {
		at, _ := a.db.LastFullSync(b.fp())
		return !at.IsZero() && a.caughtUp(b) && a.has(live) && a.has(revocation) && a.has(ordinary)
	})
	before, err := a.db.SyncProgress(b.fp())
	must(t, err)
	bc.Close()

	// Revocation retires the paired pipes before eviction.
	parentRevocation := d.publish(memberFact(d.fp(), b.fp(), b.name), true)
	testwait.For(t, "synced revocation closes Beta's channel", func() bool {
		select {
		case <-ba.Done():
			return a.has(parentRevocation) && !a.e.State().Members.Reachable(c.fp())
		default:
			return false
		}
	})
	a.clock.wall.Add(int64(25 * time.Hour))
	a.clock.elapsed.Add(int64(25 * time.Hour))
	must(t, a.e.Sweep())
	for _, v := range current {
		marker, err := a.db.EvictedRecord(v.Key(), b.fp())
		must(t, err)
		if a.has(v) || marker.Digest != v.Digest.String() || marker.Seq != v.Seq || marker.HLC != v.HLC.String() {
			t.Fatalf("wrong authorization watermark after eviction: %+v", marker)
		}
	}
	if !a.has(revocation) || a.has(ordinary) {
		t.Fatal("eviction retained an ordinary payload or forgot the signed revocation")
	}

	// Restore wall time so that a daily full sync cannot repair the gap.
	a.stop()
	a.clock.wall.Store(0)
	a.open()
	if !a.has(parentRevocation) || a.e.State().Members.Reachable(b.fp()) {
		t.Fatal("restart lost the sponsor's revocation")
	}
	testwait.For(t, "root retires Alpha's old pipe", func() bool { return d.n.PeerClient(a.fp()) == nil })
	ad := a.connect(d)
	_, err = d.e.Sponsor(b.fp(), b.name, "invite")
	must(t, err)
	testwait.For(t, "re-admission arrives over the root pipe", func() bool {
		state := a.e.State()
		return state.Members.Active(b.fp()) && state.Resync != 0
	})
	d.setRelayVersions(nil, stale)
	testwait.For(t, "signed replays pass over the relay pipe", func() bool { return a.caughtUp(d) })
	ad.Close()
	for _, v := range stale {
		if a.has(v) {
			t.Fatalf("replayed version was stored: %s", v.Key())
		}
	}
	if a.e.State().Members.Reachable(c.fp()) || a.e.State().Members.Reachable(other) {
		t.Fatal("replayed grant revived authority after re-admission")
	}

	// Beta's relay epoch and the old revisions are unchanged. Only the
	// full pass requested by re-admission can refill these payloads.
	a.clock.wall.Add(int64(time.Second))
	ba = b.connect(a)
	testwait.For(t, "re-admission triggers refill from Beta", func() bool {
		at, resync, err := a.db.FullSyncProgress(b.fp())
		state := a.e.State()
		if err != nil || !at.Equal(a.clock.now()) || resync != state.Resync ||
			!a.has(ordinary) || !a.has(revocation) || !state.Members.Reachable(c.fp()) {
			return false
		}
		for _, v := range current {
			if !a.has(v) {
				return false
			}
		}
		return true
	})
	after, err := a.db.SyncProgress(b.fp())
	must(t, err)
	if before.Epoch != after.Epoch {
		t.Fatalf("refill unexpectedly relied on the sender changing its epoch: %+v -> %+v", before, after)
	}
	// Reconnecting again resumes incrementally, even with watermark rows.
	ba.Close()
	testwait.For(t, "previous pull retires", func() bool { return a.n.PeerClient(b.fp()) == nil })
	removeLocked(t, a, store.Removal{Key: ordinary.Key(), Signer: b.fp()})
	next := b.publish(program(b.fp(), "after-reconnect", "/new", 0), false)
	_ = b.connect(a)
	testwait.For(t, "incremental reconnect reaches Beta's new revision", func() bool { return a.has(next) })
	if a.has(ordinary) {
		t.Fatal("eviction watermarks triggered another full pass")
	}
	must(t, a.n.Refetch(a.ctx, b.fp(), ordinary.Key(), b.fp()))
	if !a.has(ordinary) {
		t.Fatal("refetch failed to supply the missing payload")
	}
}

func TestWithheldAndReorderedObjects(t *testing.T) {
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
	first := c.publish(program(c.fp(), "switch", "/old", 0), false)
	last := c.publish(program(c.fp(), "switch", "/new", 0), false)

	b.setRelayVersions([]*object.Version{admission}, []*object.Version{last})
	_ = b.connect(a)
	testwait.For(t, "newer version parks while its signer is unknown", func() bool { return a.parked(last) })
	b.setRelayVersions([]*object.Version{last}, nil)
	b.setRelayVersions(nil, []*object.Version{first})
	testwait.For(t, "older version parks after the newer one", func() bool { return a.parked(first) })
	if a.has(first) || a.has(last) {
		t.Fatal("accepted a payload without the withheld membership path")
	}
	b.setRelayVersions(nil, []*object.Version{admission})
	testwait.For(t, "withheld membership arrives on the live pipe", func() bool { return a.e.State().Members.Active(c.fp()) })
	must(t, a.e.Sweep())
	if !a.has(last) || a.has(first) || a.parked(first) || a.parked(last) {
		t.Fatal("out-of-order versions did not resolve to the highest rank")
	}
	_ = c.connect(a)
	testwait.For(t, "Charlie's real export is fully consumed", func() bool { return a.caughtUp(c) })
	removeLocked(t, a, store.Removal{Key: last.Key(), Signer: c.fp()})
	must(t, a.n.Refetch(a.ctx, c.fp(), last.Key(), c.fp()))
	if !a.has(last) {
		t.Fatal("refetch did not restore the winning version")
	}
}

func TestQuotaFullRevocationAndExportEpoch(t *testing.T) {
	h := newHarness(t)
	a := h.node("alpha", false, store.Options{})
	b := h.node("beta", false, store.Options{})
	lim := store.DefaultLimits()
	lim.StoreBytes, lim.ReserveBytes = 18_000, 4_000
	c := h.node("charlie", true, store.Options{Limits: &lim})
	must(t, a.e.Genesis(a.name))
	b.join(a)
	c.join(a)
	ca := c.connect(a)
	_ = b.connect(a)
	relayed := b.publish(program(b.fp(), "relay", "/b", 0), false)
	testwait.For(t, "relayed object before policy change", func() bool { return c.has(relayed) })
	before, err := c.db.SyncProgress(a.fp())
	must(t, err)
	must(t, a.n.SetPolicy(true, false))
	testwait.For(t, "relay change bumps caller epoch", func() bool {
		p, _ := c.db.SyncProgress(a.fp())
		return p.Epoch != "" && p.Epoch != before.Epoch
	})
	p, err := c.n.fetch(c.ctx, ca.Client(), url.Values{"key": {relayed.Key()}, "signer": {b.fp()}}, "")
	must(t, err)
	if len(p.Objects) != 0 || p.Visibility != "local-and-caller" {
		t.Fatalf("relay filter leaked object: %+v", p)
	}

	var refused *object.Version
	for i := 0; i < 10; i++ {
		v := a.publish(program(a.fp(), fmt.Sprintf("fill-%d", i), "/a", 1900), false)
		row, err := a.db.Version(v.Key(), a.fp())
		must(t, err)
		testwait.For(t, "cursor advances over ordinary quota outcome", func() bool {
			saved, _ := c.db.SyncProgress(a.fp())
			return saved.Cursor >= row.Rev
		})
		if !c.has(v) {
			refused = v
			break
		}
	}
	if refused == nil {
		t.Fatal("ordinary space did not fill")
	}
	o := memberFact(a.fp(), b.fp(), b.name)
	o.Metadata.Annotations = map[string]string{"padding": strings.Repeat("r", 2200)}
	revoked := a.publish(o, true)
	testwait.For(t, "revocation admitted in the reserve", func() bool {
		return c.has(revoked) && !c.e.State().Members.Active(b.fp())
	})
	st, err := c.db.Stats()
	must(t, err)
	if st.BlobBytes <= lim.StoreBytes-lim.ReserveBytes || st.BlobBytes > lim.StoreBytes {
		t.Fatalf("revocation did not use the bounded reserve: %d bytes", st.BlobBytes)
	}
	// The same caller's saved sequential position survives targeted reads.
	was, err := c.db.SyncProgress(a.fp())
	must(t, err)
	must(t, c.n.Refetch(c.ctx, a.fp(), revoked.Key(), a.fp()))
	now, err := c.db.SyncProgress(a.fp())
	must(t, err)
	if now.Epoch != was.Epoch || now.Cursor < was.Cursor {
		t.Fatalf("refetch changed the sequential position: %+v -> %+v", was, now)
	}
}
