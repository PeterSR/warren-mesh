package artifact

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// releaseHost is a library with a mesh "gone" whose state directory holds an
// install ID, and a mesh "beta" next to it.
type releaseHost struct {
	lib, state string
	own, other *Store
}

func newReleaseHost(t *testing.T) *releaseHost {
	t.Helper()
	h := &releaseHost{lib: t.TempDir(), state: filepath.Join(t.TempDir(), "gone")}
	if err := os.Mkdir(h.state, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureInstallID(h.state); err != nil {
		t.Fatal(err)
	}
	h.own = &Store{Dir: h.lib, Mesh: "gone", State: h.state}
	h.other = &Store{Dir: h.lib, Mesh: "beta", State: filepath.Join(t.TempDir(), "beta")}
	return h
}

// put stores content aged past MinAge and returns its digest.
func (h *releaseHost) put(t *testing.T, s *Store, content string, old bool) string {
	t.Helper()
	d := hexOf([]byte(content))
	p, err := s.Put(d, "x", strings.NewReader(content), 0)
	if err != nil {
		t.Fatal(err)
	}
	if old {
		age(t, p, 3*time.Hour)
	}
	return d
}

func TestReleaseTakesOnlyItsOwnAndKeepsWhatOthersList(t *testing.T) {
	h := newReleaseHost(t)
	mine := h.put(t, h.own, "only gone", true)
	shared := h.put(t, h.own, "shared", true)
	theirs := h.put(t, h.other, "only beta", true)
	if err := h.own.WriteRefs("gone", []string{"sha256:" + mine, "sha256:" + shared}); err != nil {
		t.Fatal(err)
	}
	if err := h.other.WriteRefs("beta", []string{"sha256:" + shared, "sha256:" + theirs}); err != nil {
		t.Fatal(err)
	}
	removed, err := h.own.Release("gone")
	if err != nil || len(removed) != 1 || removed[0] != mine {
		t.Fatalf("Release = %v, %v; want only %s", removed, err, mine)
	}
	if h.own.Has(mine) || !h.own.Has(shared) || !h.own.Has(theirs) {
		t.Fatalf("after release: mine=%v shared=%v theirs=%v", h.own.Has(mine), h.own.Has(shared), h.other.Has(theirs))
	}
	for _, name := range []string{"gone", "gone.claims"} {
		if _, err := os.Lstat(filepath.Join(h.lib, "refs", name)); err == nil {
			t.Fatalf("refs/%s survived", name)
		}
	}
	for _, name := range []string{"beta", "beta.claims"} {
		if _, err := os.Lstat(filepath.Join(h.lib, "refs", name)); err != nil {
			t.Fatalf("release removed refs/%s: %v", name, err)
		}
	}
}

// A refs file of a live mesh, asked about through a state directory that is
// not the one it records, is refused whole.
func TestReleaseRefusesAnotherStateDirectory(t *testing.T) {
	h := newReleaseHost(t)
	d := h.put(t, h.own, "live", true)
	if err := h.own.WriteRefs("gone", []string{"sha256:" + d}); err != nil {
		t.Fatal(err)
	}
	elsewhere := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(elsewhere, 0o700); err != nil {
		t.Fatal(err)
	}
	// Same ID, so only the state path tells them apart.
	id, _ := ReadInstallID(h.state)
	removed, err := (&Store{Dir: h.lib, Mesh: "gone", State: elsewhere, Install: id}).Release("gone")
	if !errors.Is(err, ErrNotOwner) || len(removed) != 0 {
		t.Fatalf("Release with another state dir = %v, %v", removed, err)
	}
	if !h.own.Has(d) {
		t.Fatal("the artifact went")
	}
	for _, name := range []string{"gone", "gone.claims"} {
		if _, err := os.Lstat(filepath.Join(h.lib, "refs", name)); err != nil {
			t.Fatalf("refs/%s went: %v", name, err)
		}
	}
}

// A reinstall at the same path is another install: the old refs file carries
// the old ID.
func TestReleaseRefusesAnotherInstallID(t *testing.T) {
	h := newReleaseHost(t)
	d := h.put(t, h.own, "live", true)
	if err := h.own.WriteRefs("gone", []string{"sha256:" + d}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(InstallIDPath(h.state)); err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureInstallID(h.state); err != nil {
		t.Fatal(err)
	}
	if removed, err := h.own.Release("gone"); !errors.Is(err, ErrNotOwner) || len(removed) != 0 || !h.own.Has(d) {
		t.Fatalf("Release of another install's refs = %v, %v", removed, err)
	}
	// With no ID at all on the state side, refs that carry one are refused too.
	if err := os.Remove(InstallIDPath(h.state)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.own.Release("gone"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("Release with no state ID = %v", err)
	}
}

// Refs written before install IDs match on the state path alone.
func TestReleaseOfAnInstallWithoutAnID(t *testing.T) {
	h := newReleaseHost(t)
	if err := os.Remove(InstallIDPath(h.state)); err != nil {
		t.Fatal(err)
	}
	d := h.put(t, h.own, "old install", true)
	if err := h.own.WriteRefs("gone", []string{"sha256:" + d}); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(filepath.Join(h.lib, "refs", "gone"))
	if strings.Contains(string(raw), "# install") {
		t.Fatalf("refs carry an ID without one in the state:\n%s", raw)
	}
	if removed, err := h.own.Release("gone"); err != nil || len(removed) != 1 {
		t.Fatalf("Release = %v, %v", removed, err)
	}
	// And a second install later gets an ID: the legacy refs still match.
	if err := h.own.WriteRefs("gone", nil); err != nil {
		t.Fatal(err)
	}
}

// What was stored less than MinAge ago and only claimed stays; what the
// mesh's refs list goes at once; an expired claim names nothing.
func TestReleaseKeepsYoungClaimsAndSkipsExpiredOnes(t *testing.T) {
	h := newReleaseHost(t)
	listed := h.put(t, h.own, "listed and young", false)
	young := h.put(t, h.own, "claimed and young", false)
	claimed := h.put(t, h.own, "claimed and old", true)
	expired := h.put(t, h.own, "claim expired", true)
	if err := h.own.WriteRefs("gone", []string{"sha256:" + listed}); err != nil {
		t.Fatal(err)
	}
	claims := filepath.Join(h.lib, "refs", "gone.claims")
	stale := time.Now().Add(-ClaimTTL - time.Hour).Unix() // testwait:ok clock arithmetic for a claim stamp, not a wait
	raw, err := os.ReadFile(claims)
	if err != nil {
		t.Fatal(err)
	}
	var kept []string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.HasPrefix(line, "sha256:"+expired+" ") {
			line = "sha256:" + expired + " " + itoa(stale)
		}
		kept = append(kept, line)
	}
	if err := os.WriteFile(claims, []byte(strings.Join(kept, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	removed, err := h.own.Release("gone")
	if err != nil {
		t.Fatal(err)
	}
	if !h.own.Has(young) || !h.own.Has(expired) {
		t.Fatalf("young claim kept=%v, expired claim kept=%v, want both kept", h.own.Has(young), h.own.Has(expired))
	}
	if h.own.Has(listed) || h.own.Has(claimed) || len(removed) != 2 {
		t.Fatalf("listed kept=%v, old claim kept=%v, removed %v", h.own.Has(listed), h.own.Has(claimed), removed)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// CheckRelease refuses what Release would refuse for good: a sha256
// directory that is a symlink.
func TestCheckReleaseRefusesABadRoot(t *testing.T) {
	h := newReleaseHost(t)
	d := h.put(t, h.own, "only gone", true)
	if err := h.own.WriteRefs("gone", []string{"sha256:" + d}); err != nil {
		t.Fatal(err)
	}
	if err := h.own.CheckRelease("gone"); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(h.lib, "sha256")
	if err := os.Rename(root, root+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(root+".real", root); err != nil {
		t.Fatal(err)
	}
	if err := h.own.CheckRelease("gone"); err == nil {
		t.Fatal("a symlinked sha256 directory passed")
	}
}

// CheckRelease never creates the library's lock file.
func TestCheckReleaseCreatesNothing(t *testing.T) {
	h := newReleaseHost(t)
	d := h.put(t, h.own, "only gone", true)
	if err := h.own.WriteRefs("gone", []string{"sha256:" + d}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(h.lib, "lock")); err != nil {
		t.Fatal(err)
	}
	if err := h.own.CheckRelease("gone"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(h.lib, "lock")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the lock file was created: %v", err)
	}
}
