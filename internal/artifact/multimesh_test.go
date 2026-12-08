package artifact

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func age(t *testing.T, p string, by time.Duration) {
	t.Helper()
	old := time.Now().Add(-by) // testwait:ok clock arithmetic for the collection time or file age, not a wait
	if err := os.Chtimes(p, old, old); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Dir(p), old, old); err != nil {
		t.Fatal(err)
	}
}

// A binary mesh B stored (or looked up) and has not listed yet survives
// mesh A's collection, even when the bytes are old and A lists nothing.
func TestClaimProtectsBetweenStoreAndRefs(t *testing.T) {
	lib := t.TempDir()
	a := &Store{Dir: lib, Mesh: "alpha", State: lib}
	b := &Store{Dir: lib, Mesh: "beta", State: lib}
	h := hexOf([]byte("shared binary"))
	p, err := a.Put(h, "warren", strings.NewReader("shared binary"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.WriteRefs("alpha", nil); err != nil {
		t.Fatal(err)
	}
	// Old and unreferenced by everyone: collectable...
	age(t, p, 30*24*time.Hour)
	os.Remove(filepath.Join(lib, "refs", "alpha.claims"))
	// ...but beta looks it up (an install or Distribution apply reusing it).
	if _, err := b.Use(h); err != nil {
		t.Fatal(err)
	}
	if res, err := a.GC(time.Now(), 0); err != nil || len(res.Removed) != 0 || !a.Has(h) {
		t.Fatalf("claimed binary collected: %+v %v", res, err)
	}
	// Even with the age floor out of the way (a collection two hours from
	// now), only the claim keeps it.
	if res, err := a.GC(time.Now().Add(2*time.Hour), 0); err != nil || len(res.Removed) != 0 || !a.Has(h) { // testwait:ok clock arithmetic for the collection time or file age, not a wait
		t.Fatalf("claimed binary collected two hours later: %+v %v", res, err)
	}
	// The claim lapses after its time to live.
	if res, err := a.GC(time.Now().Add(ClaimTTL+time.Hour), 0); err != nil || len(res.Removed) != 1 { // testwait:ok clock arithmetic for the collection time or file age, not a wait
		t.Fatalf("expired claim kept the binary: %+v %v", res, err)
	}
}

// A crash after the bytes were renamed in but before any refs update leaves
// either a claim (mesh stores) or a fresh file (no mesh): both survive.
func TestCrashBetweenStoreAndRefs(t *testing.T) {
	lib := t.TempDir()
	noMesh := &Store{Dir: lib}
	h := hexOf([]byte("orphan"))
	p, err := noMesh.Put(h, "x", strings.NewReader("orphan"), 0)
	if err != nil {
		t.Fatal(err)
	}
	// Over the cap, but younger than MinAge.
	if res, err := noMesh.GC(time.Now(), 0); err != nil || len(res.Removed) != 0 {
		t.Fatalf("fresh binary collected: %+v %v", res, err)
	}
	age(t, p, 8*24*time.Hour)
	if res, err := noMesh.GC(time.Now(), Cap); err != nil || len(res.Removed) != 1 {
		t.Fatalf("old unreferenced binary kept: %+v %v", res, err)
	}
	// A claim written before a crash that never stored anything is harmless.
	m := &Store{Dir: lib, Mesh: "alpha"}
	unlock, _ := m.Lock()
	if err := m.claimLocked(hexOf([]byte("never stored"))); err != nil {
		t.Fatal(err)
	}
	unlock()
	if _, err := m.GC(time.Now(), Cap); err != nil {
		t.Fatal(err)
	}
}

func TestStaleRefsOfDeletedMesh(t *testing.T) {
	lib := t.TempDir()
	state := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	s := &Store{Dir: lib, Mesh: "gone", State: state}
	h := hexOf([]byte("kept by a dead mesh"))
	p, err := s.Put(h, "x", strings.NewReader("kept by a dead mesh"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.WriteRefs("gone", []string{"sha256:" + h}); err != nil {
		t.Fatal(err)
	}
	age(t, p, 30*24*time.Hour)
	os.Remove(filepath.Join(lib, "refs", "gone.claims"))
	if res, _ := s.GC(time.Now(), Cap); len(res.Removed) != 0 {
		t.Fatalf("live mesh refs ignored: %+v", res)
	}
	// Its state is deleted by hand. A fresh refs file still counts (a rename
	// in progress, a moved disk); once nothing has rewritten it for
	// KeepUnreferenced it is stale: the refs no longer count and the file goes.
	if err := os.RemoveAll(state); err != nil {
		t.Fatal(err)
	}
	if res, _ := s.GC(time.Now(), Cap); len(res.Removed) != 0 {
		t.Fatalf("fresh refs of a missing state dir ignored: %+v", res)
	}
	staleFile := filepath.Join(lib, "refs", "gone")
	old := time.Now().Add(-8 * 24 * time.Hour) // testwait:ok clock arithmetic for the collection time or file age, not a wait
	if err := os.Chtimes(staleFile, old, old); err != nil {
		t.Fatal(err)
	}
	res, err := s.GC(time.Now(), Cap)
	if err != nil || len(res.Removed) != 1 {
		t.Fatalf("stale refs kept the binary: %+v %v", res, err)
	}
	if _, err := os.Lstat(filepath.Join(lib, "refs", "gone")); !os.IsNotExist(err) {
		t.Fatalf("stale refs file stayed: %v", err)
	}
}

func TestUnreadableRefsNotSkipped(t *testing.T) {
	lib := t.TempDir()
	s := &Store{Dir: lib}
	h := hexOf([]byte("precious"))
	p, err := s.Put(h, "x", strings.NewReader("precious"), 0)
	if err != nil {
		t.Fatal(err)
	}
	age(t, p, 30*24*time.Hour)
	refs := filepath.Join(lib, "refs")
	if err := os.MkdirAll(refs, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	os.WriteFile(outside, []byte("sha256:"+h+"\n"), 0o600)
	for name, setup := range map[string]func(){
		"symlinked refs file": func() { os.Symlink(outside, filepath.Join(refs, "beta")) },
		"path in refs":        func() { os.WriteFile(filepath.Join(refs, "beta"), []byte("../../etc/passwd\n"), 0o600) },
		"absolute path":       func() { os.WriteFile(filepath.Join(refs, "beta"), []byte("/etc/passwd\n"), 0o600) },
		"truncated hash":      func() { os.WriteFile(filepath.Join(refs, "beta"), []byte("sha256:"+h[:10]+"\n"), 0o600) },
		"directory":           func() { os.Mkdir(filepath.Join(refs, "beta"), 0o700) },
	} {
		os.RemoveAll(filepath.Join(refs, "beta"))
		setup()
		if res, err := s.GC(time.Now(), 0); err == nil || len(res.Removed) != 0 || !s.Has(h) {
			t.Errorf("%s: gc ran (%+v, %v)", name, res, err)
		}
	}
	os.RemoveAll(filepath.Join(refs, "beta"))
	// A dot file is the leftover of an interrupted write, never a list.
	os.WriteFile(filepath.Join(refs, ".beta.tmp-1"), []byte("junk\n"), 0o600)
	if res, err := s.GC(time.Now(), 0); err != nil || len(res.Removed) != 1 {
		t.Fatalf("after clearing: %+v %v", res, err)
	}
}

func TestSymlinkedLibPartsAreRefused(t *testing.T) {
	lib := t.TempDir()
	victim := t.TempDir()
	h := hexOf([]byte("victim"))
	if err := os.MkdirAll(filepath.Join(victim, h), 0o700); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(victim, h, "x"), []byte("victim"), 0o700)
	// <lib>/sha256 is a symlink to somewhere else.
	if err := os.Symlink(victim, filepath.Join(lib, "sha256")); err != nil {
		t.Fatal(err)
	}
	s := &Store{Dir: lib}
	if _, err := s.GC(time.Now().Add(100*24*time.Hour), 0); err == nil { // testwait:ok clock arithmetic for the collection time or file age, not a wait
		t.Fatal("collected through a symlinked sha256 directory")
	}
	if _, err := s.Path(h); err == nil {
		t.Fatal("path through a symlinked sha256 directory")
	}
	if _, err := os.Stat(filepath.Join(victim, h, "x")); err != nil {
		t.Fatal("victim removed")
	}
	os.Remove(filepath.Join(lib, "sha256"))
	// An entry that is a symlink to a directory is skipped and never followed.
	os.Mkdir(filepath.Join(lib, "sha256"), 0o700)
	if err := os.Symlink(filepath.Join(victim, h), filepath.Join(lib, "sha256", h)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GC(time.Now().Add(100*24*time.Hour), 0); err != nil { // testwait:ok clock arithmetic for the collection time or file age, not a wait
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(victim, h, "x")); err != nil {
		t.Fatal("victim removed through a symlinked entry")
	}
	if _, err := s.Path(h); err == nil {
		t.Fatal("path through a symlinked entry")
	}
	// A lock file that is a symlink is refused.
	os.Remove(filepath.Join(lib, "lock"))
	os.Symlink(filepath.Join(victim, "lockfile"), filepath.Join(lib, "lock"))
	if _, err := s.Lock(); err == nil {
		t.Fatal("locked through a symlink")
	}
}

func TestRefsFileNamesAndMeshNames(t *testing.T) {
	s := &Store{Dir: t.TempDir()}
	for _, bad := range []string{"", "..", "../x", "a/b", "A", "lib", "a.claims", ".x"} {
		if err := s.WriteRefs(bad, nil); err == nil {
			t.Errorf("mesh %q accepted", bad)
		}
	}
	if err := s.WriteRefs("a", []string{"../../etc"}); err == nil {
		t.Error("path accepted as a reference")
	}
	if err := s.WriteRefs("a", []string{"sha256:" + strings.Repeat("a", 64)}); err != nil {
		t.Fatal(err)
	}
	if err := (&Store{Dir: s.Dir, Mesh: "a", State: "x\nsha256:" + strings.Repeat("b", 64)}).WriteRefs("a", nil); err == nil {
		t.Error("newline in state accepted")
	}
	if err := s.DropRefs("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(s.Dir, "refs", "a")); !os.IsNotExist(err) {
		t.Fatal("refs not dropped")
	}
}

// Mesh A collects in a loop while mesh B stores new binaries, looks old ones
// up and rewrites its refs. No binary B was handed is ever missing.
func TestConcurrentGCKeepsOtherMeshRefs(t *testing.T) {
	// Without the age floor only the claims protect what B holds.
	minAge = 0
	defer func() { minAge = MinAge }()
	lib := t.TempDir()
	a := &Store{Dir: lib, Mesh: "alpha", State: lib}
	b := &Store{Dir: lib, Mesh: "beta", State: lib}
	if err := a.WriteRefs("alpha", nil); err != nil {
		t.Fatal(err)
	}
	// Old, unreferenced binaries that B will reuse.
	var olds []string
	for i := 0; i < 8; i++ {
		body := fmt.Sprintf("old binary %d", i)
		h := hexOf([]byte(body))
		p, err := (&Store{Dir: lib}).Put(h, "bin", strings.NewReader(body), 0)
		if err != nil {
			t.Fatal(err)
		}
		age(t, p, 30*24*time.Hour)
		olds = append(olds, h)
	}
	// B takes the aged binaries before any collection runs: from here only the
	// claim Use makes protects them (they are old, unreferenced and over the
	// cap), so a Use that did not claim would lose them to the first pass.
	for _, h := range olds {
		if _, err := b.Use(h); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var passes atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			// Over the cap: everything unreferenced and unclaimed is due.
			if _, err := a.GC(time.Now(), 0); err != nil {
				t.Errorf("gc: %v", err)
				return
			}
			passes.Add(1)
			// The lock is not fair: leave the other mesh a turn.
			time.Sleep(2 * time.Millisecond) // testwait:ok yields the fairness-less lock to the other mesh, not a wait on a condition
		}
	}()
	testwait.For(t, "the background collector to finish three passes", func() bool { return passes.Load() >= 3 })
	for i := 0; i < 150; i++ {
		var h string
		if i%2 == 0 {
			h = olds[i/2%len(olds)]
			if _, err := b.Use(h); err != nil {
				t.Fatalf("a binary B claimed with Use was collected: %v", err)
			}
		} else {
			body := fmt.Sprintf("new binary %d", i)
			h = hexOf([]byte(body))
			if _, err := b.Put(h, "bin", strings.NewReader(body), 0); err != nil {
				t.Fatal(err)
			}
		}
		// Between the store and the refs update, the claim must hold.
		if !b.Has(h) {
			t.Fatalf("binary %s removed between store and refs update (round %d)", h, i)
		}
		if i%10 == 9 {
			if err := b.WriteRefs("beta", []string{"sha256:" + h}); err != nil {
				t.Fatal(err)
			}
		}
	}
	close(stop)
	wg.Wait()
}

// A Put by one mesh is claimed too: a collection by another, with the age
// floor out of the way, keeps it.
func TestPutIsClaimed(t *testing.T) {
	lib := t.TempDir()
	b := &Store{Dir: lib, Mesh: "beta", State: lib}
	a := &Store{Dir: lib, Mesh: "alpha", State: lib}
	h := hexOf([]byte("put by beta"))
	if _, err := b.Put(h, "bin", strings.NewReader("put by beta"), 0); err != nil {
		t.Fatal(err)
	}
	if res, err := a.GC(time.Now().Add(2*time.Hour), 0); err != nil || len(res.Removed) != 0 || !a.Has(h) { // testwait:ok clock arithmetic for the collection time or file age, not a wait
		t.Fatalf("a put was collected before its mesh listed it: %+v %v", res, err)
	}
}

func testSeed(t *testing.T, state string, mutate func(*supervisor.Seed)) supervisor.Seed {
	t.Helper()
	bin := func(name string) supervisor.Binary {
		return supervisor.Binary{Path: "/lib/" + name, SHA256: hexOf([]byte("seed " + name))}
	}
	s := supervisor.Seed{Mesh: "beta", StateDir: state, RuntimeDir: "/run/x", Token: supervisor.Nonce(),
		Supervisor: bin("supervisor"), Warren: supervisor.Warren{Current: bin("current"), Previous: bin("previous"), Launch: supervisor.Nonce()}}
	if mutate != nil {
		mutate(&s)
	}
	if err := supervisor.WriteSeed(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func putAged(t *testing.T, s *Store, body string) string {
	t.Helper()
	h := hexOf([]byte(body))
	p, err := s.Put(h, "bin", strings.NewReader(body), 0)
	if err != nil {
		t.Fatal(err)
	}
	age(t, p, 30*24*time.Hour)
	return h
}

// A mesh with state and a seed keeps the seed's binaries, found through the
// state directory its refs file records, even when the refs file lists
// nothing; an open attempt's candidate is kept too.
func TestCollectionReadsEachMeshsSeed(t *testing.T) {
	lib, state := t.TempDir(), filepath.Join(t.TempDir(), "beta")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	s := &Store{Dir: lib}
	names := []string{"current", "previous", "supervisor", "candidate", "unrelated"}
	hexes := map[string]string{}
	for _, n := range names {
		body := "seed " + n
		if n == "unrelated" {
			body = "unrelated"
		}
		hexes[n] = putAged(t, s, body)
	}
	cand := supervisor.Binary{Path: "/lib/candidate", SHA256: hexes["candidate"]}
	testSeed(t, state, func(seed *supervisor.Seed) {
		seed.Attempt = &supervisor.Attempt{Digest: "sha256:" + strings.Repeat("a", 64), Old: seed.Warren.Current, OldNonce: seed.Warren.Launch,
			New: cand, Nonce: supervisor.Nonce(), Phase: supervisor.PhaseIntent}
	})
	// The refs file lists nothing: only the header.
	if err := (&Store{Dir: lib, State: state}).WriteRefs("beta", nil); err != nil {
		t.Fatal(err)
	}
	res, err := s.GC(time.Now(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"current", "previous", "supervisor", "candidate"} {
		if !s.Has(hexes[n]) {
			t.Errorf("the seed's %s binary was collected", n)
		}
	}
	if s.Has(hexes["unrelated"]) || len(res.Removed) != 1 {
		t.Fatalf("collected %+v", res)
	}
}

func TestMalformedSeedStopsCollection(t *testing.T) {
	lib, state := t.TempDir(), filepath.Join(t.TempDir(), "beta")
	os.Mkdir(state, 0o700)
	s := &Store{Dir: lib}
	h := putAged(t, s, "precious")
	if err := (&Store{Dir: lib, State: state}).WriteRefs("beta", nil); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{"garbage": "mesh: ["} {
		if err := os.WriteFile(supervisor.SeedPath(state), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if res, err := s.GC(time.Now(), 0); err == nil || len(res.Removed) != 0 || !s.Has(h) {
			t.Errorf("%s seed: collection ran (%+v, %v)", name, res, err)
		}
	}
	// A seed that is a symlink is not read either.
	os.Remove(supervisor.SeedPath(state))
	os.Symlink("/etc/passwd", supervisor.SeedPath(state))
	if res, err := s.GC(time.Now(), 0); err == nil || len(res.Removed) != 0 {
		t.Errorf("symlinked seed: collection ran (%+v, %v)", res, err)
	}
}

// B's state directory is renamed away and back around one collection by A:
// B's old binaries are still there.
func TestBriefMissingStateKeepsBinaries(t *testing.T) {
	lib, base := t.TempDir(), t.TempDir()
	state := filepath.Join(base, "beta")
	os.Mkdir(state, 0o700)
	s := &Store{Dir: lib, Mesh: "beta", State: state}
	h := putAged(t, s, "beta binary")
	if err := s.WriteRefs("beta", []string{"sha256:" + h}); err != nil {
		t.Fatal(err)
	}
	os.Remove(filepath.Join(lib, "refs", "beta.claims"))
	// The state directory is renamed for the collection; the refs file was
	// rewritten a day ago by the running mesh.
	moved := filepath.Join(base, "beta.moved")
	recent := time.Now().Add(-24 * time.Hour) // testwait:ok clock arithmetic for the collection time or file age, not a wait
	os.Chtimes(filepath.Join(lib, "refs", "beta"), recent, recent)
	os.Rename(state, moved)
	res, err := (&Store{Dir: lib}).GC(time.Now(), 0)
	os.Rename(moved, state)
	if err != nil || len(res.Removed) != 0 || !s.Has(h) {
		t.Fatalf("a brief rename lost B's binary: %+v %v", res, err)
	}
	if _, err := os.Lstat(filepath.Join(lib, "refs", "beta")); err != nil {
		t.Fatalf("B's refs file was removed: %v", err)
	}
}

func TestOwnClaimsFileIsLenient(t *testing.T) {
	lib := t.TempDir()
	a := &Store{Dir: lib, Mesh: "alpha", State: lib}
	b := &Store{Dir: lib, Mesh: "beta", State: lib}
	claims := filepath.Join(lib, "refs", "alpha.claims")
	if err := os.MkdirAll(filepath.Join(lib, "refs"), 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	good := hexOf([]byte("good claim"))
	var sb strings.Builder
	fmt.Fprintf(&sb, "sha256:%s %d\n", good, now)
	sb.WriteString("garbage line\n../../etc/passwd 12\n")
	for i := 0; i < maxClaims+500; i++ {
		fmt.Fprintf(&sb, "sha256:%s %d\n", hexOf([]byte(fmt.Sprint("old claim ", i))), now-int64(100+i))
	}
	if err := os.WriteFile(claims, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	h := hexOf([]byte("fresh use"))
	if _, err := a.Put(h, "bin", strings.NewReader("fresh use"), 0); err != nil {
		t.Fatalf("an oversize claims file broke a store: %v", err)
	}
	raw, _ := os.ReadFile(claims)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) > maxClaims || !strings.Contains(string(raw), good) || !strings.Contains(string(raw), h) || strings.Contains(string(raw), "garbage") {
		t.Fatalf("claims file: %d lines", len(lines))
	}
	// Another mesh's collection afterwards is not stopped by it.
	if _, err := b.GC(time.Now(), Cap); err != nil {
		t.Fatalf("collection after a repaired claims file: %v", err)
	}
	// A claims file that is a symlink is replaced, not followed.
	os.Remove(claims)
	target := filepath.Join(t.TempDir(), "elsewhere")
	os.WriteFile(target, []byte("keep"), 0o600)
	os.Symlink(target, claims)
	if _, err := a.Put(hexOf([]byte("two")), "bin", strings.NewReader("two"), 0); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(target); string(got) != "keep" {
		t.Fatal("wrote through a symlinked claims file")
	}
	if _, err := b.GC(time.Now(), Cap); err != nil {
		t.Fatal(err)
	}
}

// A seed that parses but fails the supervisor's own validation (written by a
// newer supervisor: a phase or rule this build does not know) must not stop
// the collection of every mesh, and the digests it names are kept.
func TestNewerSupervisorSeedKeepsCollecting(t *testing.T) {
	lib, state := t.TempDir(), filepath.Join(t.TempDir(), "beta")
	os.Mkdir(state, 0o700)
	s := &Store{Dir: lib}
	cur, cand, other := putAged(t, s, "current"), putAged(t, s, "candidate"), putAged(t, s, "other")
	if err := (&Store{Dir: lib, State: state}).WriteRefs("beta", nil); err != nil {
		t.Fatal(err)
	}
	seed := fmt.Sprintf(`mesh: beta
newField: {anything: [1, 2]}
supervisor: {path: /lib/s, sha256: %s, flavour: new}
warren:
  current: {path: /lib/c, sha256: %s}
attempt:
  old: {path: /lib/c, sha256: %s}
  new: {path: /lib/n, sha256: %s}
  phase: a-phase-from-the-future
`, hexOf([]byte("seed supervisor")), cur, cur, cand)
	if err := os.WriteFile(supervisor.SeedPath(state), []byte(seed), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := supervisor.ReadSeed(supervisor.SeedPath(state)); err == nil {
		t.Fatal("the fixture must fail Validate")
	}
	res, err := s.GC(time.Now(), 0)
	if err != nil {
		t.Fatalf("collection stopped on a seed that parses: %v", err)
	}
	if !s.Has(cur) || !s.Has(cand) || s.Has(other) || len(res.Removed) != 1 {
		t.Fatalf("collected %+v", res)
	}
}

// The supervisor switch record names the old and new supervisor, and its new
// seed the candidate, before any seed does.
func TestCollectionReadsSupervisorSwitchRecord(t *testing.T) {
	lib, state := t.TempDir(), filepath.Join(t.TempDir(), "beta")
	os.Mkdir(state, 0o700)
	s := &Store{Dir: lib, Mesh: "beta", State: state}
	bin := func(name string) supervisor.Binary {
		return supervisor.Binary{Path: "/lib/" + name, SHA256: hexOf([]byte("switch " + name))}
	}
	oldSup, newSup := bin("old supervisor"), bin("new supervisor")
	for _, b := range []supervisor.Binary{oldSup, newSup} {
		if _, err := s.Put(b.SHA256, "bin", strings.NewReader("switch "+strings.TrimPrefix(b.Path, "/lib/")), 0); err != nil {
			t.Fatal(err)
		}
	}
	other := putAged(t, s, "unrelated")
	// The refs file is rewritten without them (the hourly collection).
	if err := s.WriteRefs("beta", nil); err != nil {
		t.Fatal(err)
	}
	rec := struct {
		Old   *supervisor.Seed
		New   supervisor.Seed
		Phase string
	}{Old: &supervisor.Seed{Mesh: "beta", Supervisor: oldSup, Warren: supervisor.Warren{Current: bin("current")}},
		New: supervisor.Seed{Mesh: "beta", Supervisor: newSup, Warren: supervisor.Warren{Current: bin("current")}}, Phase: "uninstall-old"}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "supervisor-switch.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	// Past the claim and the age floor, over the cap.
	res, err := s.GC(time.Now().Add(25*time.Hour), 0) // testwait:ok clock arithmetic for the collection time or file age, not a wait
	if err != nil {
		t.Fatal(err)
	}
	if !s.Has(oldSup.SHA256) || !s.Has(newSup.SHA256) || s.Has(other) {
		t.Fatalf("the switch record's binaries were not kept: %+v", res)
	}
	// A switch record that is not JSON stops the collection.
	os.WriteFile(filepath.Join(state, "supervisor-switch.json"), []byte("{"), 0o600)
	if res, err := s.GC(time.Now().Add(25*time.Hour), 0); err == nil || len(res.Removed) != 0 { // testwait:ok clock arithmetic for the collection time or file age, not a wait
		t.Fatalf("a broken switch record did not stop the collection: %+v %v", res, err)
	}
}

// A seed or a switch record whose top level is not a mapping names nothing
// and cannot be trusted to: the collection stops instead of reading it as
// an empty one.
func TestBadSeedOrSwitchStopsCollection(t *testing.T) {
	lib, state := t.TempDir(), filepath.Join(t.TempDir(), "beta")
	os.Mkdir(state, 0o700)
	s := &Store{Dir: lib}
	h := putAged(t, s, "precious")
	if err := (&Store{Dir: lib, State: state}).WriteRefs("beta", nil); err != nil {
		t.Fatal(err)
	}
	check := func(label, path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(path)
		if res, err := s.GC(time.Now().Add(25*time.Hour), 0); err == nil || len(res.Removed) != 0 || !s.Has(h) { // testwait:ok clock arithmetic for the collection time or file age, not a wait
			t.Errorf("%s: collection ran (%+v, %v)", label, res, err)
		}
	}
	for name, content := range map[string]string{"list": "- a\n- b\n", "scalar": "just text\n", "empty": "", "null": "null\n", "number": "1\n"} {
		check("seed "+name, supervisor.SeedPath(state), content)
	}
	for name, content := range map[string]string{"list": "[]", "string": `"x"`, "null": "null", "number": "1"} {
		check("switch record "+name, filepath.Join(state, "supervisor-switch.json"), content)
	}
}

// A supervisor switch record is removed when its switch completes, which can
// be while another mesh's collection reads it. A record that is gone by the
// time it is opened names nothing; it does not stop the collection.
func TestCollectionSurvivesSwitchRecordRemoval(t *testing.T) {
	state := filepath.Join(t.TempDir(), "gamma")
	os.Mkdir(state, 0o700)
	bin := func(name string) supervisor.Binary {
		return supervisor.Binary{Path: "/lib/" + name, SHA256: hexOf([]byte(name))}
	}
	seed := supervisor.Seed{Mesh: "gamma", StateDir: state, RuntimeDir: filepath.Join(state, "r"), Token: supervisor.Nonce(),
		Supervisor: bin("supervisor"), Warren: supervisor.Warren{Current: bin("current")}}
	if err := supervisor.WriteSeed(seed); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(struct {
		New   supervisor.Seed
		Phase string
	}{New: seed, Phase: "install-candidate"})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(state, "supervisor-switch.json")
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := fsutil.WriteAtomic(path, raw, 0o600); err != nil {
				t.Error(err)
				return
			}
			os.Remove(path)
		}
	}()
	defer func() { close(stop); <-done }()
	for i := 0; i < 2000; i++ {
		names, err := seedBinaries(state)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if !slices.Contains(names, seed.Supervisor.SHA256) {
			t.Fatalf("read %d named %v", i, names)
		}
	}
}
