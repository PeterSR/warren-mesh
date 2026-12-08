//go:build unix

package daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/go/version"
)

// Refusals of Distributions: each must leave the node's committed state as
// it was.

func inlineDist(name string, nodes []any, objs ...map[string]any) Manifest {
	list := make([]any, 0, len(objs))
	for _, o := range objs {
		list = append(list, o)
	}
	return man(object.KindDistribution, name, map[string]any{"nodes": nodes, "objects": list})
}

func dobj(kind, name string, spec map[string]any) map[string]any {
	g, _ := object.Group(kind)
	return map[string]any{"apiVersion": g, "kind": kind, "metadata": map[string]any{"name": name}, "spec": spec}
}

func keys(ns ...*enode) []any {
	var ks []string
	for _, n := range ns {
		ks = append(ks, n.key())
	}
	return []any{map[string]any{"keys": ks}}
}

func (n *enode) lastGen() uint64 {
	g, _ := n.d.Node().Store().LastGen()
	return g
}

func TestDistributionRefusals(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]

	// No grant: the Distribution is not accepted and nothing changes.
	gen := b.lastGen()
	apply(t, a.d, inlineDist("nogrant", keys(b), dobj(object.KindExternalProgram, "x", map[string]any{})))
	b.wantQuietRefusal(t, a.distUID(t, "nogrant"))
	if b.lastGen() != gen || b.committedProgram("x") != nil {
		t.Fatal("a refused Distribution changed committed state")
	}

	// A creator granted Distribution but not the kinds it carries.
	apply(t, b.d, man(object.KindNodePolicy, object.FixedName, map[string]any{"accept": []any{
		map[string]any{"kinds": []string{"Distribution", "ExternalProgram"}, "from": map[string]any{"keys": []string{a.key()}}}}}))
	// The grant lets the first one in.
	b.wantDist(t, "nogrant", a.distUID(t, "nogrant"), "", receive.DistApplied)
	gen = b.lastGen()
	apply(t, a.d, inlineDist("kinds", keys(b), dobj(object.KindExternalProgram, "y", map[string]any{}),
		dobj(object.KindService, "y", map[string]any{"program": "y"})))
	b.wantDist(t, "kinds", a.distUID(t, "kinds"), "", receive.DistNotAccepted)
	if b.lastGen() != gen {
		t.Fatal("a partly accepted Distribution committed something")
	}

	// Guarded kinds commit under the lockout guard. A Link whose plugin
	// never shows up never becomes ready: the guard rolls it back and
	// fences the version.
	apply(t, b.d, man(object.KindNodePolicy, object.FixedName, map[string]any{"accept": []any{
		map[string]any{"kinds": []string{"*"}, "from": map[string]any{"keys": []string{a.key()}}}}}))
	b.wantDist(t, "kinds", a.distUID(t, "kinds"), "", receive.DistApplied)
	apply(t, a.d, inlineDist("guarded", keys(b), dobj(object.KindExternalProgram, "tcp2", map[string]any{}),
		dobj(object.KindLink, "tcp2", map[string]any{"program": "tcp2"})))
	b.wantDist(t, "guarded", a.distUID(t, "guarded"), "", receive.DistRolledBack)
	if v, err := b.d.committed(object.KindLink, "tcp2"); err == nil && !v.Deleted {
		t.Fatalf("the rolled back Link stays: %v %v", v, err)
	}
	gen = b.lastGen()
	apply(t, a.d, inlineDist("guarded2", keys(b), dobj(object.KindExternalProgram, "tcp", map[string]any{})))
	// The ExternalProgram tcp is b's own: a conflict, whatever the guard.
	b.wantDist(t, "guarded2", a.distUID(t, "guarded2"), "", receive.DistConflict)
	apply(t, a.d, inlineDist("warren", keys(b), dobj(object.KindProgram, "warren", map[string]any{"path": "/bin/true"})))
	b.wantDist(t, "warren", a.distUID(t, "warren"), "", receive.DistNotAccepted)
	if b.lastGen() != gen {
		t.Fatal("a refused Distribution committed something")
	}

	// An object that exists but is not the Distribution's is a conflict,
	// unless adopt names its exact committed digest.
	apply(t, b.d, man(object.KindExternalProgram, "mine", map[string]any{}))
	base, err := b.d.committedDigest(object.KindExternalProgram, "mine")
	if err != nil {
		t.Fatal(err)
	}
	apply(t, a.d, inlineDist("adopt", keys(b), dobj(object.KindExternalProgram, "mine", map[string]any{})))
	uid := a.distUID(t, "adopt")
	b.wantDist(t, "adopt", uid, "", receive.DistConflict)
	adopt := inlineDist("adopt", keys(b), dobj(object.KindExternalProgram, "mine", map[string]any{}))
	var spec map[string]any
	_ = json.Unmarshal(adopt.Spec, &spec)
	spec["adopt"] = []any{map[string]any{"kind": "ExternalProgram", "name": "mine", "base": "sha256:" + strings.Repeat("0", 64)},
		map[string]any{"kind": "ExternalProgram", "name": "mine", "base": base}}
	adopt.Spec, _ = json.Marshal(spec)
	apply(t, a.d, adopt)
	b.wantDist(t, "adopt", uid, a.distDigest(t, "adopt"), receive.DistApplied)
	if v, _ := b.d.committed(object.KindExternalProgram, "mine"); v == nil || len(v.Object.Metadata.Owners) != 1 || v.Object.Metadata.Owners[0].UID != uid {
		t.Fatal("adopt did not take ownership")
	}

	// Rollout required waits until a rollout opens the gate.
	r := inlineDist("rollout", keys(b), dobj(object.KindExternalProgram, "r", map[string]any{}))
	_ = json.Unmarshal(r.Spec, &spec)
	spec["rollout"] = "required"
	r.Spec, _ = json.Marshal(spec)
	apply(t, a.d, r)
	b.wantDist(t, "rollout", a.distUID(t, "rollout"), "", receive.DistWaitingRollout)
}

// A version ordered below the applied one is never applied (a restored or
// replayed store), and re-applying the applied digest is a no-op.
func TestDistributionStaleVersionIsNotApplied(t *testing.T) {
	a := meshOf(t, "laptop")[0]
	apply(t, a.d, inlineDist("self", keys(a), dobj(object.KindExternalProgram, "one", map[string]any{})))
	uid := a.distUID(t, "self")
	key := (object.Identity{Kind: object.KindDistribution, Scope: a.key(), Name: "self"}).Key()
	row, err := a.d.Node().Store().Version(key, a.key())
	if err != nil {
		t.Fatal(err)
	}
	old, err := a.d.Node().Store().Blob(row.Digest)
	if err != nil {
		t.Fatal(err)
	}
	a.wantDist(t, "self", uid, old.Digest.String(), receive.DistApplied)
	apply(t, a.d, inlineDist("self", keys(a), dobj(object.KindExternalProgram, "two", map[string]any{})))
	newer := a.distDigest(t, "self")
	a.wantDist(t, "self", uid, newer, receive.DistApplied)
	gen := a.lastGen()
	// The store loses the newer version and holds the old one again.
	// The swap is one step as far as the engine can observe: a loop pass
	// between the two commits would read a Distribution row whose blob is
	// gone, which the engine rightly treats as a fatal store fault.
	err = a.d.Node().Engine().WithStoreLocked(func(st *store.Store) error {
		if _, err := st.Commit(&store.Mutation{Removals: []store.Removal{{Key: key, Signer: a.key()}}}); err != nil {
			return err
		}
		_, err := st.Commit(&store.Mutation{Versions: []store.Put{{Envelope: old.Envelope}}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	a.d.Node().Engine().ServiceFactsChanged()
	a.wantDist(t, "self", uid, old.Digest.String(), receive.DistStale)
	if a.lastGen() != gen {
		t.Fatal("a stale version was applied")
	}
	if _, err := a.d.committed(object.KindExternalProgram, "two"); err != nil {
		t.Fatal("the newer version's object went away")
	}
}

func putArtifact(t *testing.T, n *enode, role receive.StoreRole, h string, body []byte) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("PUT", "http://warren/v1/store/artifacts/sha256:"+h, bytes.NewReader(body))
	res, err := unixHTTP(n.rt + "/programs/" + role.Program + "/store.sock").Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	return res
}

// Corrupt and stale bundles are refused without side effects, an upload
// whose bytes do not match is refused, and so is one nobody wants.
func TestBundlesAndUploadsAreRefused(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	b.acceptFrom(t, a.key())
	role := storeFixture(t, b.d, "Distribution", "Program")
	// The fixture role has no apply grant; give it one.
	apply(t, b.d, man(object.KindStoreAccess, role.Name, map[string]any{"program": role.Program, "read": []string{"Distribution", "Program"}, "apply": true}))
	gen := b.lastGen()
	platform := runtime.GOOS + "/" + runtime.GOARCH

	// A bundle whose manifest names a path outside it.
	evil := fmt.Sprintf("kind: Bundle\nformat: 1\nname: evil\nversion: 1.0.0\nplatform: %s\n---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: evil}\nspec: {path: ../../../bin/sh}\n", platform)
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: []byte(evil)}}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	h := hex.EncodeToString(sum[:])
	apply(t, a.d, distManifest("evil", "1.0.0", keys(b), h))
	uid := a.distUID(t, "evil")
	b.wantDist(t, "evil", uid, "", stateWaitingArtifact)

	// Wrong bytes for the hash: refused, nothing kept.
	if res := putArtifact(t, b, role, h, []byte("not the bundle")); res.StatusCode != 400 || res.Header.Get("X-Warren-Error") != "mismatch" {
		t.Fatalf("wrong bytes: %d %s", res.StatusCode, res.Header.Get("X-Warren-Error"))
	}
	if b.lib().Has(h) {
		t.Fatal("wrong bytes were stored")
	}
	// Bytes nobody asked for.
	other := sha256.Sum256([]byte("other"))
	if res := putArtifact(t, b, role, hex.EncodeToString(other[:]), []byte("other")); res.StatusCode != 409 {
		t.Fatalf("unwanted artifact: %d", res.StatusCode)
	}
	if res := putArtifact(t, b, role, h, buf.Bytes()); res.StatusCode != 200 {
		t.Fatalf("upload: %d", res.StatusCode)
	}
	b.wantDist(t, "evil", uid, "", receive.DistRefused)
	// It is here now and no longer wanted: another upload is refused.
	if res := putArtifact(t, b, role, h, buf.Bytes()); res.StatusCode != 409 {
		t.Fatalf("upload of a present, unwanted artifact: %d", res.StatusCode)
	}
	if b.lastGen() != gen || b.committedProgram("evil") != nil {
		t.Fatal("a refused bundle changed committed state")
	}
	if ents, _ := os.ReadDir(b.d.bundlesRoot()); len(ents) != 0 {
		t.Fatalf("a refused bundle left %d entries", len(ents))
	}

	// A bundle of another version than the Distribution names is stale.
	stale := makeBundle(t, "old", "1.0.0", []string{"x"}, b)
	apply(t, a.d, distManifest("old", "2.0.0", keys(b), stale))
	b.wantDist(t, "old", a.distUID(t, "old"), "", receive.DistRefused)
	if _, _, detail := b.distState("old", a.distUID(t, "old")); !strings.Contains(detail, "version") {
		t.Fatalf("stale bundle detail %q", detail)
	}

	// A core bundle: unsigned is refused, signed below the running
	// version is a downgrade, signed otherwise needs a supervisor that can replace Warren.
	pub, priv, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	tk, _ := bundle.ParseTrustKey(pub)
	apply(t, b.d, man(object.KindNode, object.FixedName, map[string]any{"trust": map[string]any{"keys": []string{tk.String()}}}))
	core := func(name, ver string, signed bool) string {
		m := fmt.Sprintf("kind: Bundle\nformat: 1\nname: %s\nversion: %s\nplatform: %s\ncore: warren\nartifacts: [{name: warren, platform: %s, sha256: %s}]\n",
			name, ver, platform, platform, strings.Repeat("a", 64))
		files := []bundle.File{{Name: "warren.yaml", Data: []byte(m)}}
		if signed {
			sig, err := bundle.Sign(priv, []byte(m), "warren preset")
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, bundle.File{Name: "warren.yaml.minisig", Data: sig})
		}
		var buf bytes.Buffer
		if err := bundle.Write(&buf, files); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(buf.Bytes())
		hx := hex.EncodeToString(sum[:])
		if _, err := b.lib().Put(hx, "bundle.tar.gz", bytes.NewReader(buf.Bytes()), 0); err != nil {
			t.Fatal(err)
		}
		apply(t, a.d, distManifest(name, ver, keys(b), hx))
		return a.distUID(t, name)
	}
	b.wantDist(t, "unsigned", core("unsigned", version.Version, false), "", receive.DistRefused)
	b.wantDist(t, "down", core("down", "0.0.1", true), "", stateDowngrade)
	// A Warren upgrade needs a creator granted `*`, and a supervisor that
	// can replace Warren (this node runs unmanaged).
	b.wantDist(t, "up", core("up", "99.0.0", true), "", receive.DistNotAccepted)
	apply(t, b.d, man(object.KindNodePolicy, object.FixedName, map[string]any{"accept": []any{
		map[string]any{"kinds": []string{"*"}, "from": map[string]any{"keys": []string{a.key()}}}}}))
	b.wantDist(t, "up", a.distUID(t, "up"), "", stateCoreUnavailable)
	if b.lastGen() == gen+100 {
		t.Fatal("unreachable")
	}
}

// The creator endorses the members its Distribution deploys a pinned
// ServiceName to, once they report the exact digest, and revokes on
// deselection.
func TestDistributionServiceNameEndorsements(t *testing.T) {
	ns := meshOf(t, "laptop", "server", "pi")
	a, b, c := ns[0], ns[1], ns[2]
	for _, n := range []*enode{b, c} {
		n.acceptFrom(t, a.key())
	}
	apply(t, a.d, man(object.KindServiceName, "notes", map[string]any{}))
	objs, err := a.d.Objects(object.KindServiceName, "notes", "")
	if err != nil || len(objs) != 1 {
		t.Fatalf("ServiceName: %v %v", objs, err)
	}
	sn := objs[0].Object.Metadata.UID
	notes := []map[string]any{dobj(object.KindExternalProgram, "notesd", map[string]any{}),
		dobj(object.KindService, "notes", map[string]any{"program": "notesd", "serviceName": sn})}
	apply(t, a.d, inlineDist("notes", keys(b), notes...))
	uid := a.distUID(t, "notes")
	b.wantDist(t, "notes", uid, a.distDigest(t, "notes"), receive.DistApplied)
	claim := "ServiceName:" + sn
	endorsed := func(subject *enode) bool {
		id := object.Identity{Kind: object.KindEndorsement, Scope: a.key(), Name: object.EndorsementName(subject.key(), claim)}
		row, err := a.d.Node().Store().Version(id.Key(), a.key())
		return err == nil && !row.Tomb
	}
	testwait.For(t, "server endorsed", func() bool { return endorsed(b) })
	if endorsed(c) {
		t.Fatal("an unselected member was endorsed")
	}
	apply(t, a.d, inlineDist("notes", keys(c), notes...))
	testwait.For(t, "pi endorsed", func() bool { return endorsed(c) })
	testwait.For(t, "server revoked", func() bool { return !endorsed(b) })
	_ = context.Background
}

// A Distribution that stays stale is refetched with a growing delay, and
// the delay starts over once it is not stale (or gone).
func TestRefetchBacksOffWhileStale(t *testing.T) {
	d := &Daemon{}
	t0 := time.Now()
	if !d.refetchDue("k", t0) || d.refetchDue("k", t0.Add(30*time.Second)) {
		t.Fatal("the first refetch goes out, the next within a minute does not")
	}
	if !d.refetchDue("k", t0.Add(time.Minute)) || d.refetchDue("k", t0.Add(2*time.Minute)) {
		t.Fatal("the second delay is two minutes")
	}
	at := t0.Add(time.Minute)
	for i := 0; i < 12; i++ {
		at = at.Add(2 * time.Hour)
		d.refetchDue("k", at)
	}
	if st := d.dists.refetched["k"]; st.wait != time.Hour {
		t.Fatalf("delay %v, want it capped at an hour", st.wait)
	}
	d.refetchDue("gone", at)
	d.pruneRefetched(map[string]bool{"k": true}) // still stale or transient: kept
	if _, ok := d.dists.refetched["gone"]; ok || len(d.dists.refetched) != 1 {
		t.Fatalf("not pruned: %v", d.dists.refetched)
	}
	d.pruneRefetched(nil)
	if !d.refetchDue("k", at) || d.dists.refetched["k"].wait != refetchFirst {
		t.Fatal("the delay did not start over")
	}
}

// wantQuietRefusal waits until the node decided it does not accept a
// Distribution's creator, and checks that it published nothing about it.
func (n *enode) wantQuietRefusal(t *testing.T, uid string) {
	t.Helper()
	testwait.For(t, n.name+": "+uid+" not accepted", func() bool {
		r, ok := n.d.lastResult(uid)
		return ok && r.State == receive.DistNotAccepted
	})
	// A full round after the decision, so a Status it would publish is
	// there.
	n.d.reconcileDistributions()
	for name := range n.ownDistStatuses() {
		if strings.HasSuffix(name, "."+uid) {
			t.Fatalf("%s published %s about a creator it does not accept", n.name, name)
		}
	}
}

// ownDistStatuses lists the node's own live `distribution.*` Statuses by
// name, with their state.
func (n *enode) ownDistStatuses() map[string]string {
	self := n.d.Node().Self()
	rows, err := n.d.Node().Store().BySigner(self)
	if err != nil {
		return nil
	}
	out := map[string]string{}
	for _, row := range rows {
		id, err := object.ParseKey(row.Key)
		if err != nil || row.Tomb || id.Kind != object.KindStatus || !strings.HasPrefix(id.Name, "distribution.") {
			continue
		}
		out[id.Name] = ""
		if v, err := n.d.Node().Store().Blob(row.Digest); err == nil {
			var body object.StatusBody
			if json.Unmarshal(v.Object.Body, &body) == nil {
				out[id.Name] = body.State
			}
		}
	}
	return out
}

// A member with no grant on a node publishes many Distributions selecting
// it. The node must not sign a Status for each: they would count toward its
// own version quota, and once that is full its operator's applies,
// endorsements and Secrets fail. Nor may a Rollout of such a creator make it
// journal and publish evidence.
func TestDistributionsOfUnacceptedCreatorPublishNothing(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	self := b.d.Node().Self()
	live := func() int {
		rows, err := b.d.Node().Store().BySigner(self)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, r := range rows {
			if !r.Tomb {
				n++
			}
		}
		return n
	}
	b.d.reconcileDistributions()
	before := live()

	const n = 40
	var ms []Manifest
	for i := range n {
		ms = append(ms, inlineDist(fmt.Sprintf("flood%d", i), keys(b), dobj(object.KindExternalProgram, "x", map[string]any{})))
	}
	apply(t, a.d, ms...)
	// One of them requires a Rollout that lists the node in its first wave.
	apply(t, a.d, rolloutDist("waved", sleeperExe, nil, keys(b)))
	apply(t, a.d, rollout("waved", a.distDigest(t, "waved"), [][]string{{b.key()}}, "halt"))

	for i := range n {
		b.wantQuietRefusal(t, a.distUID(t, fmt.Sprintf("flood%d", i)))
	}
	b.wantQuietRefusal(t, a.distUID(t, "waved"))
	if got := b.ownDistStatuses(); len(got) != 0 {
		t.Fatalf("Statuses about refused Distributions: %v", got)
	}
	recs, err := b.d.Node().Store().RolloutRecords()
	if err != nil || len(recs) != 0 {
		t.Fatalf("Rollout evidence for a creator the node does not accept: %v %v", recs, err)
	}
	// Other Statuses of the node come and go meanwhile; the refusals must
	// not add anything near one version each.
	if after := live(); after >= before+n {
		t.Fatalf("own live versions went from %d to %d", before, after)
	}
}

// Statuses about Distributions that are gone, replaced or whose creator is
// no longer accepted are tombstoned, so they stop holding the node's quota.
func TestDistributionStatusRetired(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	// a may send Distributions, but none of the kinds they carry: each is
	// refused with a Status, and nothing is ever applied.
	apply(t, b.d, man(object.KindNodePolicy, object.FixedName, map[string]any{"accept": []any{
		map[string]any{"kinds": []string{"Distribution"}, "from": map[string]any{"keys": []string{a.key()}}}}}))
	dist := inlineDist("gone", keys(b), dobj(object.KindExternalProgram, "x", map[string]any{}))
	apply(t, a.d, dist)
	uid1 := a.distUID(t, "gone")
	b.wantDist(t, "gone", uid1, "", receive.DistNotAccepted)

	// Deleted and created again: a new uid, and the old Status goes.
	if _, err := a.d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindDistribution, Name: "gone"}}); err != nil {
		t.Fatal(err)
	}
	apply(t, a.d, dist)
	uid2 := a.distUID(t, "gone")
	if uid2 == uid1 {
		t.Fatal("re-created Distribution kept its uid")
	}
	b.wantDist(t, "gone", uid2, "", receive.DistNotAccepted)
	testwait.For(t, "the old uid's Status retired", func() bool {
		st, _, _ := b.distState("gone", uid1)
		return st == ""
	})

	// The grant goes: the creator is no longer accepted, nothing of it was
	// applied, so its Status goes too.
	apply(t, b.d, man(object.KindNodePolicy, object.FixedName, map[string]any{"accept": []any{}}))
	testwait.For(t, "the Status of a creator no longer accepted retired", func() bool {
		st, _, _ := b.distState("gone", uid2)
		return st == ""
	})
	if got := b.ownDistStatuses(); len(got) != 0 {
		t.Fatalf("Statuses left: %v", got)
	}
}

// The update plugin calls the store API's apply, and every reconcile it
// runs goes over every Distribution, which any member can publish: calls
// in a row with nothing changed between them reuse one reconcile.
func TestStoreApplyReconcilesOnlyOnChange(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	const n = 30
	var ms []Manifest
	for i := range n {
		ms = append(ms, inlineDist(fmt.Sprintf("many%d", i), keys(b), dobj(object.KindExternalProgram, "x", map[string]any{})))
	}
	apply(t, a.d, ms...)
	var digests []string
	for i := range n {
		uid := a.distUID(t, fmt.Sprintf("many%d", i))
		testwait.For(t, "server decided about many", func() bool {
			_, ok := b.d.lastResult(uid)
			return ok
		})
		digests = append(digests, a.distDigest(t, fmt.Sprintf("many%d", i)))
	}
	runs := func() uint64 {
		b.d.dists.mu.Lock()
		defer b.d.dists.mu.Unlock()
		return b.d.dists.runs
	}
	before := runs()
	for _, dg := range digests {
		res, err := b.d.storeApply(dg)
		if err != nil || res.State != receive.DistNotAccepted {
			t.Fatalf("apply %s: %+v %v", dg, res, err)
		}
	}
	// The daemon's loop and incoming Statuses can add a few; one per call
	// is what must not happen.
	if got := runs() - before; got >= n/2 {
		t.Fatalf("%d apply calls ran %d reconciles", n, got)
	}

	// An upload is a change: the next apply reconciles.
	b.d.dists.mu.Lock()
	b.d.dists.uploads++
	b.d.dists.mu.Unlock()
	before = runs()
	if _, err := b.d.storeApply(digests[0]); err != nil {
		t.Fatal(err)
	}
	if runs() == before {
		t.Fatal("apply after an upload did not reconcile")
	}
}

// A Distribution (or a new version of one) that arrives from a peer moves
// the store revision, not its generation. An apply call before the node's
// loop reconciled must not take the old reconcile for current: it would
// answer not-selected for the new Distribution, or superseded by the older
// version for the new one.
func TestStoreApplyReconcilesForDistributionFromPeer(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	apply(t, a.d, inlineDist("one", keys(b), dobj(object.KindExternalProgram, "x", map[string]any{})))
	d1 := a.distDigest(t, "one")
	uid1 := a.distUID(t, "one")
	testwait.For(t, "server decided about one", func() bool {
		r, ok := b.d.lastResult(uid1)
		return ok && r.Target.Digest == d1
	})
	// Settle: the reconcile's own Status writes are done.
	testwait.For(t, "apply reconcile is current", func() bool {
		if _, err := b.d.storeApply(d1); err != nil {
			t.Fatal(err)
		}
		return b.d.distributionsFresh()
	})

	// No reconcile can run on the server while the versions arrive.
	b.d.dists.runMu.Lock()
	locked := true
	unlock := func() {
		if locked {
			locked = false
			b.d.dists.runMu.Unlock()
		}
	}
	defer unlock()
	apply(t, a.d, inlineDist("one", keys(b), dobj(object.KindExternalProgram, "y", map[string]any{})),
		inlineDist("two", keys(b), dobj(object.KindExternalProgram, "z", map[string]any{})))
	d1b, d2 := a.distDigest(t, "one"), a.distDigest(t, "two")
	if d1b == d1 {
		t.Fatal("the new version has the old digest")
	}
	testwait.For(t, "server holds the new versions", func() bool {
		for _, dg := range []string{d1b, d2} {
			if _, ok, err := b.d.node.Engine().DistributionTarget(dg, platformName()); err != nil || !ok {
				return false
			}
		}
		return true
	})
	if b.d.distributionsFresh() {
		t.Fatal("versions arrived from a peer and the last reconcile still counts as current")
	}
	unlock()

	for _, dg := range []string{d1b, d2} {
		res, err := b.d.storeApply(dg)
		if err != nil || res.State != receive.DistNotAccepted {
			t.Fatalf("apply %s: %+v %v", dg, res, err)
		}
	}
}
