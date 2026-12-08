//go:build unix

package daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestRefusalKeyedByDependencies(t *testing.T) {
	n := meshOf(t, "solo")[0]
	platform := platformName()
	h := makeBundle(t, "bench", "1.0.0", nil, n)

	// A Distribution naming another bundle name is refused, but it must not
	// poison the correct one that points at the same bundle (scenarios A, B).
	wrong := receive.DistTarget{Name: "other", Version: "1.0.0", Bundle: h, Format: bundle.Format}
	r, err := n.d.applyBundle(wrong, platform, map[string]Want{})
	if err != nil || r.State != receive.DistRefused {
		t.Fatalf("wrong name: %+v %v", r, err)
	}
	right := receive.DistTarget{Name: "bench", Version: "1.0.0", Bundle: h, Format: bundle.Format}
	if r, _ := n.d.applyBundle(right, platform, map[string]Want{}); r.State == receive.DistRefused {
		t.Fatalf("the refusal of another Distribution stuck: %+v", r)
	}
	// The same wrong request stays refused.
	if r, _ := n.d.applyBundle(wrong, platform, map[string]Want{}); r.State != receive.DistRefused {
		t.Fatalf("wrong name accepted: %+v", r)
	}

	// A signed bundle is refused without its key and accepted once the key
	// is a trusted one (scenario C).
	pub, priv, err := bundle.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	preset := []byte("kind: Bundle\nformat: 1\nname: sbench\nversion: 1.0.0\nplatform: " + platform +
		"\nartifacts: [{name: warren, platform: " + platform + ", sha256: " + strings.Repeat("b", 64) + ", urls: ['https://example.org/warren']}]\ncore: warren\n")
	sig, err := bundle.Sign(priv, preset, "preset")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: preset}, {Name: "warren.yaml.minisig", Data: sig}}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	sh := hex.EncodeToString(sum[:])
	if _, err := n.lib().Put(sh, "bundle.tar.gz", bytes.NewReader(buf.Bytes()), 0); err != nil {
		t.Fatal(err)
	}
	st := receive.DistTarget{Name: "sbench", Version: "1.0.0", Bundle: sh, Format: bundle.Format}
	if r, _ := n.d.applyBundle(st, platform, map[string]Want{}); r.State != receive.DistRefused {
		t.Fatalf("untrusted signature: %+v", r)
	}
	k, err := bundle.ParseTrustKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	apply(t, n.d, man(object.KindNode, object.FixedName, map[string]any{"trust": map[string]any{"keys": []string{k.String()}}}))
	if r, _ := n.d.applyBundle(st, platform, map[string]Want{}); r.State == receive.DistRefused {
		t.Fatalf("the refusal outlived the trust key: %+v", r)
	}
}

func TestGCKeepsLocallyEditedBundle(t *testing.T) {
	n := meshOf(t, "solo")[0]
	root := n.d.bundlesRoot()
	used := strings.Repeat("a", 64)
	unused := strings.Repeat("c", 64)
	for _, h := range []string{used, unused} {
		if err := os.MkdirAll(filepath.Join(root, h, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	exe, err := os.ReadFile(sleeperExe)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, used, "bin", "sleeper")
	if err := os.WriteFile(path, exe, 0o755); err != nil {
		t.Fatal(err)
	}
	// An edited Program: no warren/bundle annotation, path in the bundle.
	apply(t, n.d, prog("edited", path, "x"))
	res, err := n.d.GC()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, used, "bin", "sleeper")); err != nil {
		t.Fatalf("GC removed the bundle a Program runs from: %v (%v)", err, res.Bundles)
	}
	if _, err := os.Stat(filepath.Join(root, unused)); err == nil {
		t.Fatal("GC kept an unreferenced bundle")
	}
}

func TestArtifactRefsFollowCommittedPrograms(t *testing.T) {
	n := meshOf(t, "solo")[0]
	ref := "sha256:" + strings.Repeat("ab", 32)
	apply(t, n.d, man(object.KindProgram, "later", map[string]any{"artifact": ref}))
	n.d.reconcileDistributions()
	b, err := os.ReadFile(filepath.Join(n.root, "s", "lib", "refs", n.d.meshName()))
	if err != nil || !strings.Contains(string(b), ref) {
		t.Fatalf("refs not written after a commit: %q %v", b, err)
	}
	// Referenced by this mesh, so another mesh's GC keeps it.
	refs, err := n.lib().Referenced()
	if err != nil || !refs[strings.TrimPrefix(ref, "sha256:")] {
		t.Fatalf("referenced: %v %v", refs, err)
	}
}

// A Program waiting for its artifact runs once the artifact is stored, which
// commits nothing.
func TestWaitingArtifactProgramStartsOnArrival(t *testing.T) {
	n := meshOf(t, "solo")[0]
	exe, err := os.ReadFile(sleeperExe)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(exe)
	h := hex.EncodeToString(sum[:])
	apply(t, n.d, man(object.KindProgram, "later", map[string]any{"artifact": "sha256:" + h}))
	testwait.For(t, "later waits for its artifact", func() bool {
		p, _ := n.program("later")
		return p.State == stateWaitingArtifact
	})
	if _, err := n.lib().Put(h, "sleeper", bytes.NewReader(exe), 0); err != nil {
		t.Fatal(err)
	}
	n.d.node.Engine().ServiceFactsChanged()
	n.wantState("later", "running")
}

func TestBundlePinsWindowsBundleOnLinux(t *testing.T) {
	n := meshOf(t, "solo")[0]
	manifest := "kind: Bundle\nformat: 1\nname: tray\nversion: 1.0.0\nplatform: windows/amd64\n---\n" +
		"apiVersion: warren/v1\nkind: Program\nmetadata: {name: tray}\nspec: {path: 'C:\\Tools\\tray.exe'}\n---\n" +
		"apiVersion: warren/v1\nkind: Service\nmetadata: {name: tray}\nspec: {program: tray, serviceName: 'abcdefghijklmnopqrstuvwxyz234567'}\n"
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: []byte(manifest)}}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	h := hex.EncodeToString(sum[:])
	if _, err := n.lib().Put(h, "bundle.tar.gz", bytes.NewReader(buf.Bytes()), 0); err != nil {
		t.Fatal(err)
	}
	trust, tk := n.d.trustState()
	if _, err := bundle.Read(filepath.Join(n.root, "s", "lib", "sha256", h, "bundle.tar.gz"), bundle.Options{SHA256: h, Trust: trust, Want: bundle.Want{Platform: "windows/amd64"}}); err != nil {
		t.Fatal(err)
	}
	got := n.d.bundlePins(h, "windows/amd64", trust, tk)
	if len(got) != 1 || got[0] != "abcdefghijklmnopqrstuvwxyz234567" {
		t.Fatalf("pins %v", got)
	}
}

func TestTrustKeyFormsShareOneCacheKey(t *testing.T) {
	n := meshOf(t, "solo")[0]
	p1, _, _ := bundle.GenerateKey()
	p2, _, _ := bundle.GenerateKey()
	k1, _ := bundle.ParseTrustKey(p1)
	k2, _ := bundle.ParseTrustKey(p2)
	apply(t, n.d, man(object.KindNode, object.FixedName, map[string]any{"trust": map[string]any{"keys": []string{k1.String(), k2.String()}}}))
	_, a := n.d.trustState()
	apply(t, n.d, man(object.KindNode, object.FixedName, map[string]any{"trust": map[string]any{"keys": []string{k2.String(), k1.String()}}}))
	_, b := n.d.trustState()
	if a != b || a == "" {
		t.Fatalf("cache keys differ: %q %q", a, b)
	}
}

func TestVerdictsArePruned(t *testing.T) {
	n := meshOf(t, "solo")[0]
	d := n.d
	d.dists.mu.Lock()
	d.dists.refused = map[string]string{
		verdictKey("aa", bundle.Want{}, "k1"): "x",
		verdictKey("bb", bundle.Want{}, "k1"): "y",
		verdictKey("aa", bundle.Want{}, "k0"): "z",
	}
	d.dists.mu.Unlock()
	d.pruneVerdicts(map[string]bool{"aa": true}, "k1")
	if len(d.dists.refused) != 1 {
		t.Fatalf("refused %v", d.dists.refused)
	}
}

func TestBundleUnderSymlinkAndCase(t *testing.T) {
	root := t.TempDir()
	h := strings.Repeat("a", 64)
	if err := os.MkdirAll(filepath.Join(root, h, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(root, h, "bin", "x")
	if got := bundleUnder(root, p, "linux"); got != h {
		t.Fatalf("plain: %q", got)
	}
	if got := bundleUnder(root, strings.ToUpper(root)+"/"+h+"/bin/x", "linux"); got != "" {
		t.Fatalf("case differs on linux: %q", got)
	}
	if got := bundleUnder(strings.ToUpper(root), p, "darwin"); got != h {
		t.Fatalf("case on darwin: %q", got)
	}
	// A symlink to the program resolves to the bundle.
	d := &Daemon{cfg: Config{StateDir: t.TempDir()}}
	if err := os.MkdirAll(d.bundlesRoot(), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(d.bundlesRoot(), h, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	real := filepath.Join(d.bundlesRoot(), h, "bin", "x")
	if err := os.WriteFile(real, []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "x")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	if got := d.bundleOfPath(link); got != h {
		t.Fatalf("symlink: %q", got)
	}
}

func TestWriteFailuresBackOff(t *testing.T) {
	n := meshOf(t, "solo")[0]
	d := n.d
	platform := platformName()
	h := makeBundle(t, "bench", "1.0.0", nil, n)
	tgt := receive.DistTarget{Name: "bench", Version: "1.0.0", Bundle: h, Format: bundle.Format}
	var calls int
	free := uint64(1 << 20)
	d.dists.mu.Lock()
	d.dists.freeBytes = func(string) (uint64, error) { return free, nil }
	d.dists.extractFn = func(path, root string, opt bundle.Options) (*bundle.Bundle, error) {
		calls++
		return bundle.Extract(path, root, opt)
	}
	d.dists.mu.Unlock()
	// The targets are no Distributions of the store, so a round of the
	// daemon's loop (on its ticker, or woken by apply below) would drop
	// their backoff as it prunes verdicts of bundles no Distribution names.
	// Keep the loop out: in a real round, applyBundle and that prune run
	// together under runMu.
	d.dists.runMu.Lock()
	defer d.dists.runMu.Unlock()

	r, err := d.applyBundle(tgt, platform, map[string]Want{})
	if err != nil || r.State != stateInsufficientSpace || calls != 1 {
		t.Fatalf("first: %+v %v calls=%d", r, err, calls)
	}
	if ents, _ := os.ReadDir(d.bundlesRoot()); len(ents) != 0 {
		t.Fatalf("a bundle that does not fit left %d entries", len(ents))
	}
	// Not cached as a refusal, and the next rounds wait without extracting.
	for i := 0; i < 3; i++ {
		if r, _ := d.applyBundle(tgt, platform, map[string]Want{}); r.State != stateInsufficientSpace {
			t.Fatalf("round %d: %+v", i, r)
		}
	}
	if calls != 1 {
		t.Fatalf("extracted %d times during the backoff", calls)
	}
	// A new store generation or a little more space does not end it.
	apply(t, d, man(object.KindExternalProgram, "gen1", map[string]any{}))
	free += 4 << 20
	if r, _ := d.applyBundle(tgt, platform, map[string]Want{}); r.State != stateInsufficientSpace || calls != 1 {
		t.Fatalf("early end of the backoff: %+v calls=%d", r, calls)
	}
	// Free space grows by the shortfall: the backoff ends.
	free = 10 << 30
	if r, _ := d.applyBundle(tgt, platform, map[string]Want{}); r.State == stateInsufficientSpace || r.State == receive.DistRefused || calls != 2 {
		t.Fatalf("after space freed: %+v calls=%d", r, calls)
	}

	// A write failure backs off too, and a new store generation ends it.
	h2 := makeBundle(t, "other", "1.0.0", nil, n)
	tgt2 := receive.DistTarget{Name: "other", Version: "1.0.0", Bundle: h2, Format: bundle.Format}
	failing := 0
	d.dists.mu.Lock()
	d.dists.extractFn = func(string, string, bundle.Options) (*bundle.Bundle, error) {
		failing++
		return nil, errors.New("write: disk failure")
	}
	d.dists.mu.Unlock()
	if _, err := d.applyBundle(tgt2, platform, map[string]Want{}); err == nil || failing != 1 {
		t.Fatalf("write failure: %v %d", err, failing)
	}
	if r, err := d.applyBundle(tgt2, platform, map[string]Want{}); err != nil || r.State != stateExtractFailed || failing != 1 {
		t.Fatalf("during backoff: %+v %v %d", r, err, failing)
	}
	apply(t, d, man(object.KindExternalProgram, "bump", map[string]any{}))
	if _, err := d.applyBundle(tgt2, platform, map[string]Want{}); err == nil || failing != 2 {
		t.Fatalf("after a new generation: %v %d", err, failing)
	}
}

func TestWaitingBundleIsNotExtractedAgain(t *testing.T) {
	n := meshOf(t, "solo")[0]
	d := n.d
	platform := platformName()
	pub, priv, _ := bundle.GenerateKey()
	k, _ := bundle.ParseTrustKey(pub)
	apply(t, d, man(object.KindNode, object.FixedName, map[string]any{"trust": map[string]any{"keys": []string{k.String()}}}))
	preset := []byte("kind: Bundle\nformat: 1\nname: core\nversion: 99.0.0\nplatform: " + platform +
		"\nartifacts: [{name: warren, platform: " + platform + ", sha256: " + strings.Repeat("b", 64) + ", urls: ['https://example.org/warren']}]\ncore: warren\n")
	sig, _ := bundle.Sign(priv, preset, "preset")
	var buf bytes.Buffer
	if err := bundle.Write(&buf, []bundle.File{{Name: "warren.yaml", Data: preset}, {Name: "warren.yaml.minisig", Data: sig}}); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	h := hex.EncodeToString(sum[:])
	if _, err := n.lib().Put(h, "bundle.tar.gz", bytes.NewReader(buf.Bytes()), 0); err != nil {
		t.Fatal(err)
	}
	calls := 0
	d.dists.mu.Lock()
	d.dists.extractFn = func(path, root string, opt bundle.Options) (*bundle.Bundle, error) {
		calls++
		return bundle.Extract(path, root, opt)
	}
	d.dists.mu.Unlock()
	tgt := receive.DistTarget{Name: "core", Version: "99.0.0", Bundle: h, Format: bundle.Format}
	// The target is no Distribution of the store: keep the daemon's loop
	// (which prunes cached verdicts of bundles no Distribution names) out
	// while the rounds run. The core check answers the same way every
	// round; the bundle is verified once.
	func() {
		d.dists.runMu.Lock()
		defer d.dists.runMu.Unlock()
		first := ""
		for i := 0; i < 5; i++ {
			r, err := d.applyBundle(tgt, platform, map[string]Want{})
			if i == 0 {
				first = r.State
			}
			if err != nil || r.State == receive.DistRefused || r.State != first {
				t.Errorf("round %d: %+v %v", i, r, err)
				return
			}
		}
	}()
	if calls != 1 {
		t.Fatalf("extracted %d times", calls)
	}
	// A changed trust set is a new verdict.
	_, priv2, _ := bundle.GenerateKey()
	_ = priv2
	pub2, _, _ := bundle.GenerateKey()
	k2, _ := bundle.ParseTrustKey(pub2)
	apply(t, d, man(object.KindNode, object.FixedName, map[string]any{"trust": map[string]any{"keys": []string{k.String(), k2.String()}}}))
	if _, err := d.applyBundle(tgt, platform, map[string]Want{}); err != nil || calls != 2 {
		t.Fatalf("after a trust change: %v calls=%d", err, calls)
	}
}

func TestRefsFollowMetaOnlyChanges(t *testing.T) {
	n := meshOf(t, "solo")[0]
	d := n.d
	d.syncRefs()
	a, err := d.refsInputs()
	if err != nil {
		t.Fatal(err)
	}
	// A staged edit changes the inputs without a generation.
	if _, err := d.node.Store().Commit(&store.Mutation{Meta: map[string]string{stagedPrefix + "x": `{}`}}); err != nil {
		t.Fatal(err)
	}
	b, _ := d.refsInputs()
	if a == b {
		t.Fatal("inputs did not change")
	}
}

// The hourly collection runs from the loop: when it fails (here another
// mesh's refs file holds a line that is not a digest), the daemon says so at
// Warn instead of dropping the error.
func TestHourlyCollectionErrorIsLogged(t *testing.T) {
	logs := captureLogs(t)
	lib := filepath.Join(t.TempDir(), "lib") // private, made below
	if err := os.MkdirAll(filepath.Join(lib, "refs"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lib, "refs", "other"), []byte("this is not a digest\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	n := meshOfLib(t, map[string]string{"solo": lib}, "solo")[0]
	n.d.dists.mu.Lock()
	n.d.dists.gcAt = time.Time{}
	n.d.dists.mu.Unlock()
	testwait.For(t, "the collection error is logged", func() bool {
		return logs.Contains("level=WARN") && logs.Contains("garbage collection failed")
	})
}

// damage flips the first byte of a stored artifact, as disk damage would.
func damage(t *testing.T, path string) []byte {
	t.Helper()
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	bad := bytes.Clone(good)
	bad[0] ^= 0xff
	if err := os.WriteFile(path, bad, 0o700); err != nil {
		t.Fatal(err)
	}
	return good
}

// A Program artifact whose stored bytes were damaged is dropped and wanted
// again, so the update plugin fetches it, instead of the Program failing
// for good.
func TestDamagedProgramArtifactFetchedAgain(t *testing.T) {
	n := meshOf(t, "solo")[0]
	exe, err := os.ReadFile(sleeperExe)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(exe)
	h := hex.EncodeToString(sum[:])
	path, err := n.lib().Put(h, "sleeper", bytes.NewReader(exe), 0)
	if err != nil {
		t.Fatal(err)
	}
	damage(t, path)
	apply(t, n.d, man(object.KindProgram, "damaged", map[string]any{"artifact": "sha256:" + h}))
	testwait.For(t, "the damaged artifact wanted again", func() bool {
		_, ok := n.d.wants()[h]
		p, _ := n.program("damaged")
		return ok && p.State == stateWaitingArtifact
	})
	if _, err := n.lib().Put(h, "sleeper", bytes.NewReader(exe), 0); err != nil {
		t.Fatal(err)
	}
	n.d.node.Engine().ServiceFactsChanged()
	n.wantState("damaged", "running")
}

// The same for a bundle: damaged bytes are not a refused bundle.
func TestDamagedBundleFetchedAgain(t *testing.T) {
	n := meshOf(t, "solo")[0]
	h := makeBundle(t, "bench", "1.0.0", []string{"v1"}, n)
	path, err := n.lib().Path(h)
	if err != nil {
		t.Fatal(err)
	}
	good := damage(t, path)
	apply(t, n.d, distManifest("bench", "1.0.0", keys(n), h))
	uid := n.distUID(t, "bench")
	n.wantDist(t, "bench", uid, "", stateWaitingArtifact)
	testwait.For(t, "the damaged bundle wanted again", func() bool {
		_, ok := n.d.wants()[h]
		return ok
	})
	if _, err := n.lib().Put(h, "bundle.tar.gz", bytes.NewReader(good), 0); err != nil {
		t.Fatal(err)
	}
	n.d.node.Engine().ServiceFactsChanged()
	n.wantDist(t, "bench", uid, "", receive.DistApplied)
}

// The last decision per Distribution uid is kept only while the uid still
// concerns the node: Distributions come and go, and a map of every uid
// ever seen only grows.
func TestLastResultsForgetGoneDistributions(t *testing.T) {
	n := meshOf(t, "solo")[0]
	var uids []string
	for i := range 5 {
		name := "short" + strconv.Itoa(i)
		apply(t, n.d, inlineDist(name, keys(n), dobj(object.KindExternalProgram, name, map[string]any{})))
		uid := n.distUID(t, name)
		n.wantDist(t, name, uid, "", receive.DistApplied)
		if _, err := n.d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindDistribution, Name: name}}); err != nil {
			t.Fatal(err)
		}
		uids = append(uids, uid)
	}
	testwait.For(t, "the results of deleted Distributions forgotten", func() bool {
		n.d.reconcileDistributions()
		for _, uid := range uids {
			if _, ok := n.d.lastResult(uid); ok {
				return false
			}
		}
		return true
	})
}

// The keep-set fails closed: a bundle whose manifest cannot be read may name
// artifacts, so the collection reports the error and removes nothing, not
// even an unreferenced bundle or artifact.
func TestGCReadFailureCollectsNothing(t *testing.T) {
	n := meshOf(t, "solo")[0]
	root := n.d.bundlesRoot()
	used := strings.Repeat("a", 64)
	unused := strings.Repeat("c", 64)
	for _, h := range []string{used, unused} {
		if err := os.MkdirAll(filepath.Join(root, h, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	exe, err := os.ReadFile(sleeperExe)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, used, "bin", "sleeper")
	if err := os.WriteFile(path, exe, 0o755); err != nil {
		t.Fatal(err)
	}
	apply(t, n.d, prog("edited", path, "x"))
	// The used bundle's manifest is unreadable as a manifest.
	if err := os.WriteFile(filepath.Join(root, used, "warren.yaml"), []byte("kind: [not a manifest\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := n.d.GC()
	if err == nil {
		t.Fatalf("GC ignored a bundle it could not read: %+v", res)
	}
	if len(res.Bundles)+len(res.Artifacts) != 0 {
		t.Fatalf("GC collected %+v after a read error", res)
	}
	for _, h := range []string{used, unused} {
		if _, err := os.Stat(filepath.Join(root, h)); err != nil {
			t.Fatalf("GC removed bundle %s after a read error: %v", h, err)
		}
	}
}

// damagedBundle makes a bundle directory that a locally edited Program runs
// from, with a manifest that cannot be parsed, and a Program that names a
// stored artifact; it returns the artifact and the bundle directory.
func damagedBundle(t *testing.T, n *enode) (art, dir string) {
	t.Helper()
	root := n.d.bundlesRoot()
	used := strings.Repeat("a", 64)
	dir = filepath.Join(root, used)
	if err := os.MkdirAll(filepath.Join(dir, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	exe, err := os.ReadFile(sleeperExe)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "bin", "sleeper")
	if err := os.WriteFile(path, exe, 0o755); err != nil {
		t.Fatal(err)
	}
	body := "served despite damage"
	sum := sha256.Sum256([]byte(body))
	art = hex.EncodeToString(sum[:])
	if _, err := n.lib().Put(art, "file", bytes.NewReader([]byte(body)), 0); err != nil {
		t.Fatal(err)
	}
	apply(t, n.d, prog("edited", path, "x"),
		man(object.KindProgram, "fetched", map[string]any{"artifact": "sha256:" + art}))
	if err := os.WriteFile(filepath.Join(dir, "warren.yaml"), []byte("kind: [not a manifest\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return art, dir
}

// An unreadable bundle manifest stops the collection, but not what the
// failure is not about: the other artifacts stay served and the refs file is
// still rewritten.
func TestUnreadableBundleDoesNotStopServingOrRefs(t *testing.T) {
	n := meshOf(t, "solo")[0]
	art, _ := damagedBundle(t, n)
	if _, err := n.d.GC(); err == nil {
		t.Fatal("GC ignored a bundle it could not read")
	}
	if !n.d.servable(art) {
		t.Fatal("an unreadable bundle took every artifact offline")
	}
	refsFile := filepath.Join(n.root, "s", "lib", "refs", n.d.meshName())
	if err := os.Remove(refsFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	freshRefsPass(n.d)
	b, err := os.ReadFile(refsFile)
	if err != nil || !strings.Contains(string(b), art) {
		t.Fatalf("refs were not rewritten around the unreadable bundle: %q %v", b, err)
	}
}

// A bundle directory holding only warren.<x>.yaml has no manifest, as one
// that was never extracted: it names nothing, and the collection goes on.
func TestBundleWithoutManifestIsAbsent(t *testing.T) {
	n := meshOf(t, "solo")[0]
	_, dir := damagedBundle(t, n)
	if err := os.Remove(filepath.Join(dir, "warren.yaml")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "warren.extra.yaml"), []byte("kind: [not a manifest\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := n.d.GC(); err != nil {
		t.Fatalf("a bundle with no warren.yaml stopped the collection: %v", err)
	}
}

// A partial read must not shrink the refs file: what only the unreadable
// manifest names stays listed (another mesh sharing the library would
// otherwise collect it), and the next clean pass rewrites the exact list.
func TestSyncRefsPartialReadKeepsUnreadableEntries(t *testing.T) {
	n := meshOf(t, "solo")[0]
	_, dir := damagedBundle(t, n)
	only := strings.Repeat("e", 64)
	manifest := "kind: Bundle\nformat: 1\nname: only\nversion: 1.0.0\nplatform: " + platformName() + "\n---\n" +
		"apiVersion: warren/v1\nkind: Program\nmetadata: {name: only}\nspec: {artifact: 'sha256:" + only + "'}\n"
	good := []byte(manifest)
	if err := os.WriteFile(filepath.Join(dir, "warren.yaml"), good, 0o644); err != nil {
		t.Fatal(err)
	}
	refsFile := filepath.Join(n.root, "s", "lib", "refs", n.d.meshName())
	forcePass := func() { freshRefsPass(n.d) }
	forcePass()
	b, err := os.ReadFile(refsFile)
	if err != nil || !strings.Contains(string(b), only) {
		t.Fatalf("a clean pass did not list the manifest's artifact: %q %v", b, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "warren.yaml"), []byte("kind: [not a manifest\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// The damage changed no input of the key, so force a fresh pass.
	forcePass()
	b, err = os.ReadFile(refsFile)
	if err != nil || !strings.Contains(string(b), only) {
		t.Fatalf("a partial read dropped what only the unreadable manifest names: %q %v", b, err)
	}
	n.d.dists.mu.Lock()
	written := n.d.dists.refsWritten
	n.d.dists.mu.Unlock()
	if written {
		t.Fatal("a partial write was recorded as the exact list")
	}
	// Repaired, naming something else: the clean pass writes the exact list.
	other := strings.Repeat("f", 64)
	fixed := strings.Replace(manifest, only, other, 1)
	if err := os.WriteFile(filepath.Join(dir, "warren.yaml"), []byte(fixed), 0o644); err != nil {
		t.Fatal(err)
	}
	forcePass()
	b, err = os.ReadFile(refsFile)
	if err != nil || strings.Contains(string(b), only) || !strings.Contains(string(b), other) {
		t.Fatalf("a clean pass did not rewrite the exact list: %q %v", b, err)
	}
}

// freshRefsPass runs a refs pass that ignores what was written before. It
// holds the lock the daemon's loop holds around its own pass, so a loop pass
// that read the state before the test changed it cannot write its list over
// this one.
func freshRefsPass(d *Daemon) {
	d.dists.runMu.Lock()
	defer d.dists.runMu.Unlock()
	d.dists.mu.Lock()
	d.dists.refsGen, d.dists.refsWritten = "", false
	d.dists.mu.Unlock()
	d.syncRefs()
}
