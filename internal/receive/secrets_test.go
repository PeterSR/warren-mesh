package receive

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// gateFixture is a recipient node (the genesis) and a creator it sponsored.
type gateFixture struct {
	t         *testing.T
	node, cre *Engine
	mesh      string
	seq       uint64
	now       time.Time
}

func newGate(t *testing.T) *gateFixture {
	now := time.Now()
	g := &gateFixture{t: t, node: newEngine(t, now), cre: newEngine(t, now), seq: 10, now: now}
	must(t, g.node.Genesis("node"))
	if _, err := g.node.Sponsor(g.cre.Self(), "creator", "invite"); err != nil {
		t.Fatal(err)
	}
	g.mesh = g.node.State().Mesh
	return g
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// commit commits a node-scoped object on the recipient, deployed by
// principal.
func (g *gateFixture) commit(kind, name, principal string, spec any) {
	g.t.Helper()
	raw, _ := json.Marshal(spec)
	o := object.Object{APIVersion: object.GroupWarren, Kind: kind, Metadata: object.Metadata{Scope: g.node.Self(), Name: name}, Spec: raw}
	g.node.mu.Lock()
	_, err := g.node.publishAs(o, false, principal)
	g.node.mu.Unlock()
	must(g.t, err)
}

// secret signs a version of the creator's Secret db.
func (g *gateFixture) secret(nodes []string, programs []string, recipients ...string) *object.Version {
	g.t.Helper()
	g.seq++
	spec := map[string]any{"nodes": []any{map[string]any{"keys": nodes}}, "programs": programs,
		"epoch": base64.RawURLEncoding.EncodeToString(make([]byte, 16)), "data": map[string]string{"v": "aesgcm1:AAAA"}}
	var rs []any
	for _, r := range append([]string{g.cre.Self()}, recipients...) {
		rs = append(rs, map[string]string{"key": r, "sealed": "hpke1:AAAA"})
	}
	spec["recipients"] = rs
	raw, _ := json.Marshal(spec)
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindSecret, Metadata: object.Metadata{Scope: g.cre.Self(), Name: "db",
		Created: hlc.Time{Wall: g.now.UnixNano()}}, Spec: raw}
	v, err := g.cre.sign(o, false, g.seq, hlc.Time{Wall: g.now.UnixNano() + int64(g.seq)}, g.mesh)
	must(g.t, err)
	return v
}

func (g *gateFixture) receive(v *object.Version) (Outcome, error) {
	wire, err := object.MarshalEnvelope(v.Envelope)
	must(g.t, err)
	return g.node.Receive(wire)
}

func (g *gateFixture) deliveries(entries ...SecretEntry) []SecretDelivery {
	g.t.Helper()
	out, err := g.node.SecretDeliveries(entries)
	must(g.t, err)
	return out
}

func (g *gateFixture) policy(kinds ...string) {
	g.commit(object.KindNodePolicy, object.FixedName, g.node.Self(), map[string]any{"accept": []any{
		map[string]any{"kinds": kinds, "from": map[string]any{"keys": []string{g.cre.Self()}}}}})
}

func TestSecretGate(t *testing.T) {
	g := newGate(t)
	self, creator := g.node.Self(), g.cre.Self()
	app := SecretEntry{Program: "app", Name: "db", From: creator}
	local := SecretEntry{Program: "local", Name: "db", From: creator}
	other := SecretEntry{Program: "other", Name: "db", From: creator}
	g.commit(object.KindProgram, "app", creator, map[string]any{"path": "/bin/true"})
	g.commit(object.KindProgram, "local", self, map[string]any{"path": "/bin/true"})
	g.commit(object.KindProgram, "other", creator, map[string]any{"path": "/bin/true"})

	v1 := g.secret([]string{self}, []string{"app", "local"}, self)
	if _, err := g.receive(v1); err != nil {
		t.Fatal(err)
	}
	// Without a NodePolicy accepting the creator for Secret: nothing.
	d := g.deliveries(app)
	if d[0].State != SecretUnavailable || !strings.Contains(d[0].Reason, "NodePolicy") {
		t.Fatalf("no policy: %+v", d[0])
	}
	g.policy("Secret")
	d = g.deliveries(app, local, other)
	if d[0].State != SecretDelivered || d[0].Version.Digest != v1.Digest {
		t.Fatalf("app: %+v", d[0])
	}
	if d[1].State != SecretUnavailable || !strings.Contains(d[1].Reason, "not deployed by") {
		t.Fatalf("a program the creator did not deploy: %+v", d[1])
	}
	if d[2].State != SecretUnavailable || !strings.Contains(d[2].Reason, "does not list") {
		t.Fatalf("a program the Secret does not list: %+v", d[2])
	}
	// The wrong creator in the entry names another identity: nothing.
	if d := g.deliveries(SecretEntry{Program: "app", Name: "db", From: self}); d[0].State != SecretUnavailable {
		t.Fatalf("entry from another key: %+v", d[0])
	}
	_ = g.deliveries(app)
	if n, _ := g.node.db.BlobRefs(v1.Digest.String()); n != 2 {
		t.Fatalf("delivered version refs+retains %d, want 2", n)
	}

	// A version that no longer seals to this node, or no longer selects
	// it, stops the delivery.
	v2 := g.secret([]string{self}, []string{"app"})
	if _, err := g.receive(v2); err != nil {
		t.Fatal(err)
	}
	if d := g.deliveries(app); d[0].State != SecretUnavailable || !strings.Contains(d[0].Reason, "not sealed") {
		t.Fatalf("not a recipient: %+v", d[0])
	}
	if n, _ := g.node.db.BlobRefs(v1.Digest.String()); n != 0 {
		t.Fatalf("a stopped delivery kept its blob (%d)", n)
	}
	v3 := g.secret([]string{creator}, []string{"app"}, self)
	if _, err := g.receive(v3); err != nil {
		t.Fatal(err)
	}
	if d := g.deliveries(app); d[0].State != SecretUnavailable || !strings.Contains(d[0].Reason, "does not select") {
		t.Fatalf("not selected: %+v", d[0])
	}
	// Replaying an older version does not bring it back.
	if out, _ := g.receive(v1); out == Stored {
		t.Fatal("an older version was stored over a newer one")
	}
	if d := g.deliveries(app); d[0].State != SecretUnavailable {
		t.Fatalf("after a replay: %+v", d[0])
	}

	v4 := g.secret([]string{self}, []string{"app"}, self)
	if _, err := g.receive(v4); err != nil {
		t.Fatal(err)
	}
	if d := g.deliveries(app); d[0].State != SecretDelivered || d[0].Version.Digest != v4.Digest {
		t.Fatalf("v4: %+v", d[0])
	}

	// The creator loses acceptance: the program keeps v4.
	g.policy("Program")
	if d := g.deliveries(app); d[0].State != SecretKept || d[0].Version.Digest != v4.Digest {
		t.Fatalf("acceptance lost: %+v", d[0])
	}
	g.policy("Secret")

	// The creator loses membership: newer versions are refused, the
	// program keeps v4, also once the creator's versions are evicted.
	revoke := endorsement(self, object.EndorsementBody{Subject: creator, Claim: "member", Name: "creator", Via: "invite"})
	if _, err := g.node.Publish(revoke, true); err != nil {
		t.Fatal(err)
	}
	v5 := g.secret([]string{self}, []string{"app"}, self)
	if out, err := g.receive(v5); out == Stored && err == nil {
		t.Fatal("a revoked creator's version was stored")
	}
	if d := g.deliveries(app); d[0].State != SecretKept || d[0].Version.Digest != v4.Digest {
		t.Fatalf("membership lost: %+v", d[0])
	}
	id := object.Identity{Kind: object.KindSecret, Scope: creator, Name: "db"}
	if _, err := g.node.db.Commit(&store.Mutation{Removals: []store.Removal{{Key: id.Key(), Signer: creator}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.node.db.Version(id.Key(), creator); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the creator's version was not evicted: %v", err)
	}
	d = g.deliveries(app)
	if d[0].State != SecretKept || d[0].Version == nil || d[0].Version.Digest != v4.Digest {
		t.Fatalf("after eviction: %+v", d[0])
	}

	// The entry goes: so does the record and the retained blob.
	if d := g.deliveries(); len(d) != 0 {
		t.Fatal(d)
	}
	if n, _ := g.node.db.BlobRefs(v4.Digest.String()); n != 0 {
		t.Fatalf("a dropped record kept its blob (%d)", n)
	}
	if recs, _ := g.node.db.MetaByPrefix(secretDeliveryPrefix); len(recs) != 0 {
		t.Fatalf("records: %v", recs)
	}
}

// delete --by drops the deliveries of that key's Secrets.
func TestDeleteByDropsSecretDeliveries(t *testing.T) {
	g := newGate(t)
	self, creator := g.node.Self(), g.cre.Self()
	app := SecretEntry{Program: "app", Name: "db", From: creator}
	g.commit(object.KindProgram, "app", creator, map[string]any{"path": "/bin/true"})
	g.policy("Secret")
	v := g.secret([]string{self}, []string{"app"}, self)
	if _, err := g.receive(v); err != nil {
		t.Fatal(err)
	}
	if d := g.deliveries(app); d[0].State != SecretDelivered {
		t.Fatalf("%+v", d[0])
	}
	g.policy("Program")
	if d := g.deliveries(app); d[0].State != SecretKept {
		t.Fatalf("%+v", d[0])
	}
	if _, err := g.node.DeleteBy(creator); err != nil {
		t.Fatal(err)
	}
	if recs, _ := g.node.db.MetaByPrefix(secretDeliveryPrefix); len(recs) != 0 {
		t.Fatalf("records after delete --by: %v", recs)
	}
	// The Program was the creator's too and is gone; a gate run finds
	// nothing to deliver.
	if d := g.deliveries(app); d[0].State != SecretUnavailable {
		t.Fatalf("after delete --by: %+v", d[0])
	}
}

// A refused entry keeps its delivery record (no delivery meanwhile), so the
// kept epoch survives until the entry or Program goes.
func TestRefusedEntryKeepsDeliveryRecord(t *testing.T) {
	g := newGate(t)
	self, creator := g.node.Self(), g.cre.Self()
	app := SecretEntry{Program: "app", Name: "db", From: creator}
	g.commit(object.KindProgram, "app", creator, map[string]any{"path": "/bin/true"})
	g.policy("Secret")
	v := g.secret([]string{self}, []string{"app"}, self)
	if _, err := g.receive(v); err != nil {
		t.Fatal(err)
	}
	if d := g.deliveries(app); d[0].State != SecretDelivered {
		t.Fatalf("%+v", d[0])
	}
	refused := app
	refused.Refused = true
	if d := g.deliveries(refused); d[0].Version != nil {
		t.Fatalf("a refused entry was delivered: %+v", d[0])
	}
	if recs, _ := g.node.db.MetaByPrefix(secretDeliveryPrefix); len(recs) != 1 {
		t.Fatalf("the record did not survive a refused entry: %v", recs)
	}
	if n, _ := g.node.db.BlobRefs(v.Digest.String()); n != 2 {
		t.Fatalf("the blob was released (%d)", n)
	}
	// The creator loses acceptance while the entry is fine again: kept.
	g.policy("Program")
	if d := g.deliveries(app); d[0].State != SecretKept || d[0].Version.Digest != v.Digest {
		t.Fatalf("after the refusal ended: %+v", d[0])
	}
}

// A kept delivery of a creator that equivocated (two Leaves) stops.
func TestKeptDeliveryStopsOnEquivocation(t *testing.T) {
	g := newGate(t)
	self, creator := g.node.Self(), g.cre.Self()
	app := SecretEntry{Program: "app", Name: "db", From: creator}
	g.commit(object.KindProgram, "app", creator, map[string]any{"path": "/bin/true"})
	g.policy("Secret")
	v := g.secret([]string{self}, []string{"app"}, self)
	if _, err := g.receive(v); err != nil {
		t.Fatal(err)
	}
	if d := g.deliveries(app); d[0].State != SecretDelivered {
		t.Fatalf("%+v", d[0])
	}
	stamp := hlc.Time{Wall: g.now.UnixNano()}
	for i, inv := range [][]string{{}, {v.Digest.String()}} {
		leave, err := g.cre.sign(manifest(object.KindLeave, creator, "node", object.LeaveBody{Inventory: inv}), false, 1,
			hlc.Time{Wall: stamp.Wall + int64(i)}, g.mesh)
		must(t, err)
		g.receive(leave)
	}
	if _, err := g.node.db.Equivocation(creator); err != nil {
		t.Fatalf("no equivocation recorded: %v", err)
	}
	d := g.deliveries(app)
	if d[0].State == SecretKept || d[0].Version != nil {
		t.Fatalf("an equivocating creator's epoch is still delivered: %+v", d[0])
	}
	if recs, _ := g.node.db.MetaByPrefix(secretDeliveryPrefix); len(recs) != 0 {
		t.Fatalf("records: %v", recs)
	}
}

// A blocked Leave (a fail-closed stand-in for an equivocation) only pauses
// a kept delivery; the record survives and delivery resumes.
func TestBlockedLeavePausesKeptDelivery(t *testing.T) {
	g := newGate(t)
	self, creator := g.node.Self(), g.cre.Self()
	app := SecretEntry{Program: "app", Name: "db", From: creator}
	g.commit(object.KindProgram, "app", creator, map[string]any{"path": "/bin/true"})
	g.policy("Secret")
	v := g.secret([]string{self}, []string{"app"}, self)
	if _, err := g.receive(v); err != nil {
		t.Fatal(err)
	}
	if d := g.deliveries(app); d[0].State != SecretDelivered {
		t.Fatalf("%+v", d[0])
	}
	g.policy("Program")
	g.node.mu.Lock()
	g.node.blockedLeaves = map[string]string{creator: "sha256:x"}
	g.node.mu.Unlock()
	if d := g.deliveries(app); d[0].Version != nil {
		t.Fatalf("delivered while the Leave is blocked: %+v", d[0])
	}
	if recs, _ := g.node.db.MetaByPrefix(secretDeliveryPrefix); len(recs) != 1 {
		t.Fatalf("a blocked Leave dropped the record: %v", recs)
	}
	g.node.mu.Lock()
	g.node.blockedLeaves = nil
	g.node.mu.Unlock()
	if d := g.deliveries(app); d[0].State != SecretKept || d[0].Version.Digest != v.Digest {
		t.Fatalf("after the block ended: %+v", d[0])
	}
}
