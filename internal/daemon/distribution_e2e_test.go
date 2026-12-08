//go:build unix

package daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Distributions end to end: three nodes, the creator on one, the update
// plugin on all three fetching bundles from each other.

func (n *enode) lib() *artifact.Store {
	if n.libDir != "" {
		return &artifact.Store{Dir: n.libDir}
	}
	return &artifact.Store{Dir: filepath.Join(n.root, "s", "lib")}
}

func (n *enode) key() string { return n.d.Node().Self() }

// runUpdater installs the update plugin as a Program run by the supervisor.
func (n *enode) runUpdater(t *testing.T) {
	t.Helper()
	apply(t, n.d,
		prog("update", updateExe, "serve", "--no-urls", "--interval", "1s"),
		service("update", "update", map[string]any{"protocols": []string{"warren-update/2"}, "allow": []string{"update@*"}, "reach": []string{"update@*"}}),
		man(object.KindStoreAccess, "update", map[string]any{"program": "update", "read": []string{"Distribution", "Program"}, "apply": true}))
	n.wantState("update", "running")
}

// acceptFrom lets the creator deploy workloads and Distributions here.
func (n *enode) acceptFrom(t *testing.T, creator string) {
	t.Helper()
	apply(t, n.d, man(object.KindNodePolicy, object.FixedName, map[string]any{"accept": []any{
		map[string]any{"kinds": []string{"Distribution", "Program", "ExternalProgram", "Service"}, "from": map[string]any{"keys": []string{creator}}},
	}}))
}

// makeBundle builds a bundle with the napper as bin/sleeper and adds it to
// the store of the node given (or to none). Not the sleeper: compressing a
// binary of its size here, then hashing and unpacking it on every node,
// took most of a minute under the race detector on a busy machine.
func makeBundle(t *testing.T, name, version string, args []string, to *enode) string {
	t.Helper()
	exe, err := os.ReadFile(napperExe)
	if err != nil {
		t.Fatal(err)
	}
	argsJSON, _ := json.Marshal(args)
	manifest := fmt.Sprintf("kind: Bundle\nformat: 1\nname: %s\nversion: %s\nplatform: %s\n---\napiVersion: warren/v1\nkind: Program\nmetadata: {name: %s}\nspec: {path: bin/sleeper, args: %s}\n",
		name, version, runtime.GOOS+"/"+runtime.GOARCH, name, argsJSON)
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: []byte(manifest)}, {Name: "bin/sleeper", Data: exe, Exec: true}}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	h := hex.EncodeToString(sum[:])
	if to != nil {
		if _, err := to.lib().Put(h, "bundle.tar.gz", bytes.NewReader(buf.Bytes()), 0); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

func distManifest(name, version string, nodes []any, bundleHex string) Manifest {
	return man(object.KindDistribution, name, map[string]any{"nodes": nodes, "version": version,
		"bundles": map[string]any{runtime.GOOS + "/" + runtime.GOARCH: map[string]any{"sha256": bundleHex, "format": 1}}})
}

func (n *enode) distUID(t *testing.T, name string) string {
	t.Helper()
	objs, err := n.d.Objects(object.KindDistribution, name, "")
	if err != nil || len(objs) != 1 {
		t.Fatalf("Distribution %s: %v %v", name, objs, err)
	}
	return objs[0].Object.Metadata.UID
}

func (n *enode) distDigest(t *testing.T, name string) string {
	t.Helper()
	objs, err := n.d.Objects(object.KindDistribution, name, "")
	if err != nil || len(objs) != 1 {
		t.Fatalf("Distribution %s: %v %v", name, objs, err)
	}
	return objs[0].Digest
}

// distState is a node's own Status about a Distribution.
func (n *enode) distState(name, uid string) (state, subject, detail string) {
	body := statusAt(n, n, "distribution."+name+"."+uid)
	if body == nil {
		return "", "", ""
	}
	state, _ = body["state"].(string)
	subject, _ = body["subject"].(string)
	detail, _ = body["detail"].(string)
	return
}

func (n *enode) wantDist(t *testing.T, name, uid, digest, state string) {
	t.Helper()
	var st, sub, detail string
	defer func() {
		if t.Failed() {
			t.Logf("%s: last %s %s %q", n.name, st, sub, detail)
		}
	}()
	testwait.For(t, n.name+": "+name+" "+state, func() bool {
		st, sub, detail = n.distState(name, uid)
		return (st == state || (state == "applied" && st == "healthy")) && (digest == "" || sub == digest)
	})
}

// committedProgram is a node's committed Program, or nil.
func (n *enode) committedProgram(name string) *object.Version {
	v, err := n.d.committed(object.KindProgram, name)
	if err != nil {
		return nil
	}
	return v
}

func programArgs(v *object.Version) string {
	var spec struct {
		Args    []string `json:"args"`
		Enabled *bool    `json:"enabled"`
	}
	_ = json.Unmarshal(v.Object.Spec, &spec)
	return strings.Join(spec.Args, " ")
}

func TestDistributionsEndToEnd(t *testing.T) {
	ns := meshOf(t, "laptop", "server", "pi")
	a, b, c := ns[0], ns[1], ns[2]
	for _, n := range []*enode{b, c} {
		n.acceptFrom(t, a.key())
	}
	for _, n := range ns {
		n.runUpdater(t)
	}

	// Two of three nodes, selected by key. Only the creator has the bundle;
	// the others fetch it from its update plugin.
	b1 := makeBundle(t, "bench", "1.0.0", []string{"v1"}, a)
	apply(t, a.d, distManifest("bench", "1.0.0", []any{map[string]any{"keys": []string{b.key(), c.key()}}}, b1))
	uid := a.distUID(t, "bench")
	d1 := a.distDigest(t, "bench")
	for _, n := range []*enode{b, c} {
		n.wantDist(t, "bench", uid, d1, "applied")
		n.wantState("bench", "running")
		v := n.committedProgram("bench")
		if v == nil || v.Object.Metadata.Annotations[object.AnnBundle] != "sha256:"+b1 || len(v.Object.Metadata.Owners) != 1 ||
			v.Object.Metadata.Annotations[object.AnnBy] != a.key() {
			t.Fatalf("%s: committed %+v", n.name, v)
		}
		var spec struct{ Path, Workdir string }
		_ = json.Unmarshal(v.Object.Spec, &spec)
		dir := filepath.Join(n.root, "s", "bundles", b1)
		if spec.Path != filepath.Join(dir, "bin", "sleeper") || spec.Workdir != dir {
			t.Fatalf("%s: paths %s %s", n.name, spec.Path, spec.Workdir)
		}
	}
	if a.committedProgram("bench") != nil {
		t.Fatal("the creator is not selected but got the Program")
	}

	// A version bump.
	b2 := makeBundle(t, "bench", "1.1.0", []string{"v2"}, a)
	apply(t, a.d, distManifest("bench", "1.1.0", []any{map[string]any{"keys": []string{b.key(), c.key()}}}, b2))
	d2 := a.distDigest(t, "bench")
	for _, n := range []*enode{b, c} {
		n.wantDist(t, "bench", uid, d2, "applied")
		testwait.For(t, n.name+" v2", func() bool { v := n.committedProgram("bench"); return v != nil && programArgs(v) == "v2" })
	}

	// Stop, then a version bump: the stop survives.
	if _, err := b.d.SetEnabled(context.Background(), "", "bench", false); err != nil {
		t.Fatal(err)
	}
	b.wantState("bench", "stopped")
	b3 := makeBundle(t, "bench", "1.2.0", []string{"v3"}, a)
	apply(t, a.d, distManifest("bench", "1.2.0", []any{map[string]any{"keys": []string{b.key(), c.key()}}}, b3))
	d3 := a.distDigest(t, "bench")
	b.wantDist(t, "bench", uid, d3, "applied")
	if v := b.committedProgram("bench"); programArgs(v) != "v3" || !strings.Contains(string(v.Object.Spec), `"enabled":false`) {
		t.Fatalf("stopped program after the bump: %s", v.Object.Spec)
	}
	b.wantState("bench", "stopped")
	c.wantDist(t, "bench", uid, d3, "applied")

	// Deselection by keys: c is no longer listed, so what the Distribution
	// owns there goes.
	b4 := makeBundle(t, "bench", "1.3.0", []string{"v4"}, a)
	apply(t, a.d, distManifest("bench", "1.3.0", []any{map[string]any{"keys": []string{b.key()}}}, b4))
	d4 := a.distDigest(t, "bench")
	c.wantDist(t, "bench", uid, "", "removed")
	testwait.For(t, "pi's bench removed", func() bool { return c.committedProgram("bench") == nil })
	b.wantDist(t, "bench", uid, d4, "applied")

	// A local edit while the next bundle is being fetched is a conflict:
	// the bundle is not anywhere yet, the operator edits, then the bundle
	// shows up.
	b5 := makeBundle(t, "bench", "1.4.0", []string{"v5"}, nil)
	apply(t, a.d, distManifest("bench", "1.4.0", []any{map[string]any{"keys": []string{b.key()}}}, b5))
	d5 := a.distDigest(t, "bench")
	b.wantDist(t, "bench", uid, d5, stateWaitingArtifact)
	apply(t, b.d, prog("bench", sleeperExe, "edited"))
	makeBundle(t, "bench", "1.4.0", []string{"v5"}, a)
	b.wantDist(t, "bench", uid, d5, "conflict")
	if _, _, detail := b.distState("bench", uid); !strings.Contains(detail, "Program/"+b.key()+"/bench") {
		t.Fatalf("conflict detail %q", detail)
	}
	if programArgs(b.committedProgram("bench")) != "edited" {
		t.Fatal("the conflict changed the edited program")
	}

	// Delete: what the Distribution still owns goes; the edited program is
	// the operator's now and stays.
	if _, err := a.d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindDistribution, Name: "bench"}}); err != nil {
		t.Fatal(err)
	}
	b.wantDist(t, "bench", uid, "", "removed")
	if b.committedProgram("bench") == nil {
		t.Fatal("delete removed an object the Distribution no longer owned")
	}
}

func TestDistributionUnmatchedByClaimsKeepsObjects(t *testing.T) {
	ns := meshOf(t, "laptop", "server", "pi")
	a, b, c := ns[0], ns[1], ns[2]
	for _, n := range []*enode{b, c} {
		n.acceptFrom(t, a.key())
		if _, err := a.d.Node().Engine().EndorseServiceClaim(n.key(), "label:role=web", false); err != nil {
			t.Fatal(err)
		}
	}
	web := map[string]any{"apiVersion": "warren/v1", "kind": "Program", "metadata": map[string]any{"name": "web"},
		"spec": map[string]any{"path": sleeperExe, "args": []string{"web"}}}
	apply(t, a.d, man(object.KindDistribution, "web", map[string]any{"nodes": []any{map[string]any{"endorsed": "label:role=web"}},
		"objects": []any{web}}))
	uid := a.distUID(t, "web")
	digest := a.distDigest(t, "web")
	for _, n := range []*enode{b, c} {
		n.wantDist(t, "web", uid, digest, "applied")
		n.wantState("web", "running")
	}
	// c loses the claim: it is unmatched, and nothing it runs changes.
	if _, err := a.d.Node().Engine().EndorseServiceClaim(c.key(), "label:role=web", true); err != nil {
		t.Fatal(err)
	}
	// A new version is what makes c look again.
	web["spec"] = map[string]any{"path": sleeperExe, "args": []string{"web2"}}
	apply(t, a.d, man(object.KindDistribution, "web", map[string]any{"nodes": []any{map[string]any{"endorsed": "label:role=web"}},
		"objects": []any{web}}))
	d2 := a.distDigest(t, "web")
	b.wantDist(t, "web", uid, d2, "applied")
	c.wantDist(t, "web", uid, d2, "unmatched")
	if v := c.committedProgram("web"); v == nil || programArgs(v) != "web" {
		t.Fatal("an unmatched node lost or changed its objects")
	}
	c.wantState("web", "running")
	// Deleting the Distribution removes what it owns, unmatched or not.
	if _, err := a.d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindDistribution, Name: "web"}}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []*enode{b, c} {
		testwait.For(t, n.name+" web removed", func() bool { return n.committedProgram("web") == nil })
	}
}
