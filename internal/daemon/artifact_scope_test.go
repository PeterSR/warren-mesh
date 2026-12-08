//go:build unix

package daemon

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// A node of mesh "a" shares its binary store with a node of mesh "b" on the
// same host. A member of mesh a asks it for artifacts over the update
// Service, as any member's update plugin may: it gets what mesh a names, and
// for what only mesh b names the same answer as for a digest nobody has. The
// node's own store API (GET and HEAD) answers the same way.
func TestArtifactsServedOnlyForOwnMesh(t *testing.T) {
	lib := filepath.Join(tmp(t), "lib")
	b1 := meshOfLib(t, map[string]string{"b1": lib}, "b1")[0]
	ns := meshOfLib(t, map[string]string{"a1": lib}, "a1", "a2")
	a1, a2 := ns[0], ns[1]

	stored := func(n *enode, body string) string {
		t.Helper()
		sum := sha256.Sum256([]byte(body))
		h := hex.EncodeToString(sum[:])
		if _, err := n.lib().Put(h, "file", bytes.NewReader([]byte(body)), 0); err != nil {
			t.Fatal(err)
		}
		return h
	}
	named := func(n *enode, program, h string) {
		t.Helper()
		apply(t, n.d, man(object.KindProgram, program, map[string]any{"artifact": "sha256:" + h, "enabled": false}))
	}
	// Mesh b's private artifact, stored and named by mesh b only.
	private := stored(b1, "mesh b private bytes")
	named(b1, "secret", private)
	// One both meshes name, and one only mesh a names.
	both := stored(b1, "named by both meshes")
	named(b1, "both", both)
	named(a1, "both", both)
	ours := stored(a1, "mesh a bytes")
	named(a1, "ours", ours)
	absentSum := sha256.Sum256([]byte("nobody has these bytes"))
	absent := hex.EncodeToString(absentSum[:])
	if !a1.lib().Has(private) {
		t.Fatal("the shared store does not hold mesh b's artifact")
	}

	a1.runUpdater(t)
	// The asking member runs its own "update" Service, which the serving
	// plugin's allow (update@*) admits.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	apply(t, a2.d, man(object.KindExternalProgram, "probe", map[string]any{}),
		service("update", "probe", map[string]any{"protocols": []string{"warren-update/2"}, "reach": []string{"update@*"}}))
	probe, err := client.New(filepath.Join(a2.rt, "programs", "probe"))
	if err != nil {
		t.Fatal(err)
	}
	go probe.Present(ctx, nil)
	testwait.For(t, "update@a1 in a2's directory", func() bool {
		ss, _, _ := probe.Find(ctx, client.Query{Protocol: "warren-update/2", Node: "a1"})
		return len(ss) == 1 && ss[0].Up
	})
	type answer struct {
		status int
		code   string
		body   string
	}
	ask := func(h string) answer {
		t.Helper()
		conn, err := probe.Dial(ctx, "update@a1", "warren-update/2")
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok safety-net connection deadline, scaled
		req, _ := http.NewRequest("GET", "http://update/v2/artifacts/sha256:"+h, nil)
		if err := req.Write(conn); err != nil {
			t.Fatal(err)
		}
		res, err := http.ReadResponse(bufio.NewReader(conn), req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return answer{res.StatusCode, res.Header.Get("X-Warren-Error"), string(b)}
	}

	for h, body := range map[string]string{ours: "mesh a bytes", both: "named by both meshes"} {
		if got := ask(h); got.status != 200 || got.body != body {
			t.Fatalf("artifact mesh a names: %+v", got)
		}
	}
	none := ask(absent)
	if none.status != 404 || none.code != "no-target" {
		t.Fatalf("absent artifact: %+v", none)
	}
	if got := ask(private); got != none {
		t.Fatalf("mesh b's artifact was answered %+v, an absent one %+v", got, none)
	}

	// The store API of a1 answers the same: what mesh b alone names is not
	// there for mesh a.
	c := unixHTTP(filepath.Join(a1.rt, "programs", "update", "store.sock"))
	defer c.CloseIdleConnections()
	local := func(method, h string) answer {
		t.Helper()
		req, _ := http.NewRequest(method, "http://warren/v1/store/artifacts/sha256:"+h, nil)
		res, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return answer{res.StatusCode, res.Header.Get("X-Warren-Error"), string(b)}
	}
	for _, method := range []string{"GET", "HEAD"} {
		if got := local(method, ours); got.status != 200 {
			t.Fatalf("%s of mesh a's artifact: %+v", method, got)
		}
		if got, want := local(method, private), local(method, absent); got != want || got.status != 404 {
			t.Fatalf("%s of mesh b's artifact: %+v, of an absent one: %+v", method, got, want)
		}
	}

	// Once mesh a names it too, it is served.
	named(a1, "later", private)
	if got := ask(private); got.status != 200 || got.body != "mesh b private bytes" {
		t.Fatalf("artifact mesh a names now: %+v", got)
	}

	// a1 names artifacts it does not run itself: one in a Program it
	// requested on a2, and the bundle of its own Distribution for a2 with
	// what the bundle names. a1 serves them, so a2 can fetch them.
	a2.acceptFrom(t, a1.key())
	requested := stored(a1, "requested on a2")
	if _, err := a1.d.Apply(ctx, "a2", []Manifest{man(object.KindProgram, "req", map[string]any{"artifact": "sha256:" + requested, "enabled": false})}); err != nil {
		t.Fatal(err)
	}
	if _, err := a1.d.committed(object.KindProgram, "req"); err == nil {
		t.Fatal("the request committed on a1")
	}
	tool := stored(a1, "a tool the bundle names")
	platform := runtime.GOOS + "/" + runtime.GOARCH
	manifest := fmt.Sprintf("kind: Bundle\nformat: 1\nname: tools\nversion: 1.0.0\nplatform: %s\nartifacts: [{name: tool, platform: %s, sha256: %s}]\n", platform, platform, tool)
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: []byte(manifest)}}); err != nil {
		t.Fatal(err)
	}
	pkg := stored(a1, buf.String())
	// A selector nobody matches: a1 creates it but applies nothing.
	apply(t, a1.d, distManifest("tools", "1.0.0", []any{map[string]any{"keys": []string{"ed25519:1oKXnZdm46yLPZbIekRVALEnVcbcAjU30jiTI66DmR0"}}}, pkg))
	for what, h := range map[string]string{"requested": requested, "bundle": pkg, "bundle's artifact": tool} {
		if got := ask(h); got.status != 200 {
			t.Fatalf("%s artifact: %+v", what, got)
		}
	}
}

// What a node keeps for a rollback and for a self-update is named too: the
// artifacts of the pinned predecessor's Programs, which no committed object
// names any more, and the binaries of an open supervisor switch, old and
// new, for exactly as long as the record is there.
func TestArtifactsNamedForRollbackAndSwitch(t *testing.T) {
	n := meshOf(t, "solo")[0]
	stored := func(body string) string {
		t.Helper()
		sum := sha256.Sum256([]byte(body))
		h := hex.EncodeToString(sum[:])
		if _, err := n.lib().Put(h, "file", bytes.NewReader([]byte(body)), 0); err != nil {
			t.Fatal(err)
		}
		return h
	}
	served := func(h string) bool {
		set, err := n.d.named()
		if err != nil {
			t.Fatal(err)
		}
		return set[h] && n.d.servable(h)
	}

	// v1 names r1 and becomes the pinned predecessor of v2, which names r2.
	r1, r2 := stored("rollback one"), stored("rollback two")
	version := func(h string) Manifest {
		return inlineDist("rb", keys(n), dobj(object.KindProgram, "rb", map[string]any{"artifact": "sha256:" + h, "enabled": false}))
	}
	apply(t, n.d, version(r1))
	uid := n.distUID(t, "rb")
	testwait.For(t, "v1 healthy", func() bool {
		as, _ := n.d.Node().Engine().AppliedDistributions()
		for _, a := range as {
			if a.UID == uid && a.HealthyAt != 0 {
				return true
			}
		}
		return false
	})
	apply(t, n.d, version(r2))
	testwait.For(t, "v1 pinned", func() bool {
		as, _ := n.d.Node().Engine().AppliedDistributions()
		for _, a := range as {
			if a.UID == uid && a.State == "pinned" {
				return true
			}
		}
		return false
	})
	if p := programArtifact(n.committedProgram("rb").Object.Spec); p != r2 {
		t.Fatalf("committed Program names %s, not v2's artifact", p)
	}
	if !served(r1) || !served(r2) {
		t.Fatalf("pinned predecessor's artifact named %v, current one %v", served(r1), served(r2))
	}

	// A supervisor switch in flight names its old and new binaries.
	oldBin, newBin := stored("old supervisor"), stored("new supervisor")
	if served(oldBin) || served(newBin) {
		t.Fatal("binaries named before any switch")
	}
	record := filepath.Join(n.d.cfg.StateDir, "supervisor-switch.json")
	rec := fmt.Sprintf(`{"old":{"supervisor":{"sha256":"sha256:%s"}},"new":{"supervisor":{"sha256":"sha256:%s"}}}`, oldBin, newBin)
	if err := os.WriteFile(record, []byte(rec), 0o600); err != nil {
		t.Fatal(err)
	}
	if !served(oldBin) || !served(newBin) {
		t.Fatalf("switch binaries: old %v, new %v", served(oldBin), served(newBin))
	}
	if err := os.Remove(record); err != nil {
		t.Fatal(err)
	}
	if served(oldBin) || served(newBin) {
		t.Fatal("switch binaries still named after the switch ended")
	}
}

// A damaged stored bundle of the node's own Distribution names nothing. Once
// it is discarded and its good bytes arrive, the artifacts it names are
// served again, without any other change to the store.
func TestArtifactsNamedAgainAfterDamagedBundleIsReplaced(t *testing.T) {
	n := meshOf(t, "solo")[0]
	stored := func(body string) string {
		t.Helper()
		sum := sha256.Sum256([]byte(body))
		h := hex.EncodeToString(sum[:])
		if _, err := n.lib().Put(h, "file", bytes.NewReader([]byte(body)), 0); err != nil {
			t.Fatal(err)
		}
		return h
	}
	tool := stored("a tool the bundle names")
	platform := runtime.GOOS + "/" + runtime.GOARCH
	manifest := fmt.Sprintf("kind: Bundle\nformat: 1\nname: tools\nversion: 1.0.0\nplatform: %s\nartifacts: [{name: tool, platform: %s, sha256: %s}]\n", platform, platform, tool)
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: []byte(manifest)}}); err != nil {
		t.Fatal(err)
	}
	good := buf.Bytes()
	pkg := stored(string(good))
	// A selector nobody matches: the node creates the Distribution but
	// applies nothing, so only its own naming of the bundle counts.
	apply(t, n.d, distManifest("tools", "1.0.0", []any{map[string]any{"keys": []string{"ed25519:1oKXnZdm46yLPZbIekRVALEnVcbcAjU30jiTI66DmR0"}}}, pkg))
	served := func(h string) bool {
		t.Helper()
		set, err := n.d.named()
		if err != nil {
			t.Fatal(err)
		}
		return set[h]
	}
	if !served(pkg) || !served(tool) {
		t.Fatalf("intact bundle: named %v, its artifact %v", served(pkg), served(tool))
	}

	// Damage the bytes in place and make the node read the bundle again.
	path, err := n.d.artifacts().Path(pkg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append([]byte("damaged"), good...), 0o600); err != nil {
		t.Fatal(err)
	}
	n.d.dists.mu.Lock()
	n.d.dists.ownArtifacts = nil
	n.d.dists.namedKey = "" // some other change made named() compute again
	n.d.dists.mu.Unlock()
	if served(tool) {
		t.Fatal("a damaged bundle's artifact is still named")
	}
	// The node does not apply this Distribution, yet it must not keep
	// serving the damaged bytes: they are dropped.
	if n.d.artifacts().Has(pkg) {
		t.Fatal("a damaged bundle of the node's own Distribution is still stored")
	}

	// The damage is found and the bundle fetched again, as the reconciler
	// and the upload endpoint do.
	n.d.discardDamaged(pkg)
	if _, err := n.lib().Put(pkg, "file", bytes.NewReader(good), 0); err != nil {
		t.Fatal(err)
	}
	n.d.dists.mu.Lock()
	n.d.dists.uploads++
	n.d.dists.mu.Unlock()
	if !served(tool) {
		t.Fatal("the bundle's artifact is not named again once good bytes arrived")
	}
}
