package store

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// nothing applyTx could fail on reaches the journal.
func TestPrepareRejectsUnapplicable(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	d := object.DigestOf([]byte("x")).String()
	bad := map[string]*Mutation{
		"retain without blob": {Retain: []string{d}},
		"evicted bad hlc":     {Evicted: []Evicted{{Key: "A/b/c", Signer: "k", Seq: 1, HLC: "nope", Digest: d}}},
		"evicted bad digest":  {Evicted: []Evicted{{Key: "A/b/c", Signer: "k", Seq: 1, HLC: ts(1).String(), Digest: "nope"}}},
		"evicted bad key":     {Evicted: []Evicted{{Key: "x", Signer: "k", Seq: 1, HLC: ts(1).String(), Digest: d}}},
		"evicted zero seq":    {Evicted: []Evicted{{Key: "A/b/c", Signer: "k", HLC: ts(1).String(), Digest: d}}},
		"pruned bad uid":      {Removals: []Removal{{Key: "A/b/c", Signer: "k", Pruned: &Pruned{UID: "x", Created: ts(1).String(), Digest: d, Seq: 1}}}},
		"pruned bad created":  {Removals: []Removal{{Key: "A/b/c", Signer: "k", Pruned: &Pruned{UID: strings.Repeat("a", 32), Created: "x", Digest: d, Seq: 1}}}},
		"pruned bad digest":   {Removals: []Removal{{Key: "A/b/c", Signer: "k", Pruned: &Pruned{UID: strings.Repeat("a", 32), Created: ts(1).String(), Digest: "x", Seq: 1}}}},
		"pruned zero seq":     {Removals: []Removal{{Key: "A/b/c", Signer: "k", Pruned: &Pruned{UID: strings.Repeat("a", 32), Created: ts(1).String(), Digest: d}}}},
		"removal no signer":   {Removals: []Removal{{Key: "A/b/c"}}},
		"leave bad digest":    {Leaves: []LeaveRow{{Signer: "k", Digest: "x"}}},
		"equivocation empty":  {Equivocations: []Equivocation{{Signer: "k"}}},
		"expiry bad digest":   {Expiries: []Expiry{{Endorsement: "x"}}},
		"change bad key":      {Changes: []Change{{Key: "x"}}},
		"change bad before":   {Changes: []Change{{Key: "A/b/c", Before: "x"}}},
	}
	for name, m := range bad {
		if _, err := s.Commit(m); !errors.Is(err, ErrBadMutation) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if s.Applied() != 0 {
		t.Fatalf("%d entries reached the journal", s.Applied())
	}
	// Two own versions of one key: the change must name the winner.
	lo := e.prog("p", 1, "/lo")
	hi := e.prog("p", 2, "/hi")
	_, err := s.Commit(&Mutation{Principal: "p", Reason: "r", Versions: []Put{put(lo), put(hi)},
		Changes: []Change{{Key: lo.Key(), After: lo.Digest.String()}}})
	if !errors.Is(err, ErrBadMutation) {
		t.Fatalf("change after the lower version: %v", err)
	}
	if s.Applied() != 0 {
		t.Fatal("reached the journal")
	}
	// Naming the winner works, in either order of the versions.
	for _, order := range [][]*object.Version{{lo, hi}, {hi, lo}} {
		e2 := newEnv(t)
		e2.key = e.key
		e2.opts.Self = e.opts.Self
		s2 := e2.open()
		var ps []Put
		for _, v := range order {
			ps = append(ps, put(v))
		}
		if _, err := s2.Commit(&Mutation{Principal: "p", Reason: "r", Versions: ps, Changes: []Change{{Key: hi.Key(), After: hi.Digest.String()}}}); err != nil {
			t.Fatal(err)
		}
		if c, _ := s2.Committed(hi.Key()); c.Digest != hi.Digest.String() {
			t.Fatal("committed row dangling")
		}
		if _, err := s2.Blob(c0(s2, hi)); err != nil {
			t.Fatalf("committed blob missing: %v", err)
		}
		s2.Close()
	}
	// A retain of a blob that exists is fine; one that a same-mutation
	// removal drops is a no-op, never a failure.
	req := remoteProg(t, newKey(t), e.key.Fingerprint(), "q", 1, 5)
	s.Commit(&Mutation{Versions: []Put{put(req)}})
	if _, err := s.Commit(&Mutation{Retain: []string{req.Digest.String()},
		Removals: []Removal{{Key: req.Key(), Signer: req.Signer}}}); err != nil {
		t.Fatalf("retain with removal: %v", err)
	}
}

// parking verifies the signature.
func TestParkVerifiesSignatures(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	a, b := newKey(t), newKey(t)
	scope := e.key.Fingerprint()
	va := remoteProg(t, a, scope, "p", 1, 5)
	vb := remoteProg(t, b, scope, "p", 1, 5)
	forged := va.Envelope
	forged.Sig = vb.Envelope.Sig
	if err := s.Park(forged, "no-claim", false); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("forged envelope parked: %v", err)
	}
	if rows, _ := s.Parked(); len(rows) != 0 {
		t.Fatal("forged row stored")
	}
	if err := s.Park(va.Envelope, "no-claim", false); err != nil {
		t.Fatal(err)
	}
}

// an oversized mutation is refused, the store stays usable.
func TestOversizedMutationRefused(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	_, err := s.Commit(&Mutation{Meta: map[string]string{"big": strings.Repeat("x", maxEntryLen+1)}})
	if !errors.Is(err, ErrBadMutation) || errors.Is(err, ErrBroken) {
		t.Fatalf("got %v", err)
	}
	if _, err := s.Commit(&Mutation{Meta: map[string]string{"ok": "1"}}); err != nil {
		t.Fatalf("store unusable after an oversized mutation: %v", err)
	}
}

// store a version, retain it, and drop the stored row in one entry.
func TestRetainAndRemovalInOneMutation(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	r := newKey(t)
	req := remoteProg(t, r, e.key.Fingerprint(), "q", 1, 5)
	d := req.Digest.String()
	s.Commit(&Mutation{Versions: []Put{put(req)}})
	if _, err := s.Commit(&Mutation{Retain: []string{d}, Removals: []Removal{{Key: req.Key(), Signer: req.Signer}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Blob(d); err != nil {
		t.Fatalf("blob lost: %v", err)
	}
	if _, err := s.Version(req.Key(), req.Signer); !errors.Is(err, ErrNotFound) {
		t.Fatal("row kept")
	}
	// Put and retain in the same entry (a Leave-listed version).
	listed := remoteProg(t, r, e.key.Fingerprint(), "listed", 1, 5)
	if _, err := s.Commit(&Mutation{Versions: []Put{put(listed)}, Retain: []string{listed.Digest.String()}}); err != nil {
		t.Fatalf("put and retain: %v", err)
	}
	s.Commit(&Mutation{Removals: []Removal{{Key: listed.Key(), Signer: listed.Signer}}})
	if _, err := s.Blob(listed.Digest.String()); err != nil {
		t.Fatalf("retained blob dropped with its row: %v", err)
	}
	// Release frees it.
	s.Commit(&Mutation{Release: []string{listed.Digest.String()}})
	if _, err := s.Blob(listed.Digest.String()); !errors.Is(err, ErrNotFound) {
		t.Fatal("released blob kept")
	}
}

// L6: release without a retain is refused and never touches version refs.
func TestReleaseNeedsRetain(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v := remoteProg(t, newKey(t), e.key.Fingerprint(), "q", 1, 5)
	s.Commit(&Mutation{Versions: []Put{put(v)}})
	n := s.Applied()
	if _, err := s.Commit(&Mutation{Release: []string{v.Digest.String()}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("release without retain: %v", err)
	}
	if s.Applied() != n {
		t.Fatal("reached the journal")
	}
	if _, err := s.Blob(v.Digest.String()); err != nil {
		t.Fatalf("live version's blob lost: %v", err)
	}
	// Two releases for one retain are refused; retain then release in one entry works.
	s.Commit(&Mutation{Retain: []string{v.Digest.String()}})
	if _, err := s.Commit(&Mutation{Release: []string{v.Digest.String(), v.Digest.String()}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("double release: %v", err)
	}
	if _, err := s.Commit(&Mutation{Release: []string{v.Digest.String()}, Retain: []string{v.Digest.String()}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Blob(v.Digest.String()); err != nil {
		t.Fatal("blob of a live version lost by release")
	}
}

// an own version replacing a committed one needs a generation change.
func TestOwnPutWithoutChangeNoOrphan(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v1 := e.prog("p", mustSeq(t, s), "/a")
	commitOwn(t, s, e.key, v1, "one")
	v2 := e.prog("p", mustSeq(t, s), "/b")
	n := s.Applied()
	if _, err := s.Commit(&Mutation{Versions: []Put{put(v2)}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("got %v", err)
	}
	if s.Applied() != n {
		t.Fatal("reached the journal")
	}
	if c, _ := s.Committed(v1.Key()); c.Digest != v1.Digest.String() {
		t.Fatal("committed changed")
	}
	if _, err := s.Blob(v1.Digest.String()); err != nil {
		t.Fatalf("committed blob lost: %v", err)
	}
	// Through a generation it works.
	commitOwn(t, s, e.key, v2, "two")
}

// an own version above the reserved block raises the counter, also on replay.
func TestOwnSeqRaisesCounter(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	v := e.prog("p", 5000, "/a")
	if _, err := s.Commit(&Mutation{Principal: "p", Reason: "r", Versions: []Put{put(v)},
		Changes: []Change{{Key: v.Key(), After: v.Digest.String()}}}); err != nil {
		t.Fatal(err)
	}
	if s.SeqReserved() < 5000 {
		t.Fatalf("reserved %d", s.SeqReserved())
	}
	if n := mustSeq(t, s); n <= 5000 {
		t.Fatalf("seq %d handed out below an own version", n)
	}
	s.Close()
	// Lose the database's view of it: replay must reproduce the raise.
	dropWAL(e)
	stale := filepath.Join(t.TempDir(), "old.db")
	e2 := newEnv(t)
	e2.key, e2.opts.Self = e.key, e.opts.Self
	e2.open().Close()
	copyFile(t, e2.dir+"/warren.db", stale)
	copyFile(t, stale, e.dir+"/warren.db")
	os.Remove(e.dir + "/warren.db-wal")
	// An empty database with this journal replays from entry 1.
	s = e.open()
	defer s.Close()
	if s.SeqReserved() < 5000 {
		t.Fatalf("replay lost the raise: %d", s.SeqReserved())
	}
	if n := mustSeq(t, s); n <= 5000 {
		t.Fatalf("seq %d after replay", n)
	}
}

// L7: a removal cannot share a mutation with a change or version of its identity.
func TestRemovalConflictsWithChangeOrPut(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v := e.prog("p", mustSeq(t, s), "/a")
	self := e.key.Fingerprint()
	n := s.Applied()
	_, err := s.Commit(&Mutation{Principal: "p", Reason: "r", Versions: []Put{put(v)},
		Changes:  []Change{{Key: v.Key(), After: v.Digest.String()}},
		Removals: []Removal{{Key: v.Key(), Signer: self}}})
	if !errors.Is(err, ErrBadMutation) {
		t.Fatalf("change plus removal: %v", err)
	}
	r := remoteProg(t, newKey(t), self, "q", 1, 5)
	if _, err := s.Commit(&Mutation{Versions: []Put{put(r)}, Removals: []Removal{{Key: r.Key(), Signer: r.Signer}}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("put plus removal: %v", err)
	}
	if s.Applied() != n {
		t.Fatal("reached the journal")
	}
}

// a put in the same mutation that displaces a retained blob cannot free it.
func TestRetainSurvivesDisplacingPut(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	r := newKey(t)
	scope := e.key.Fingerprint()
	old := remoteProg(t, r, scope, "q", 1, 5)
	s.Commit(&Mutation{Versions: []Put{put(old)}})
	if _, err := s.Commit(&Mutation{Versions: []Put{put(remoteProg(t, r, scope, "q", 2, 6))}, Retain: []string{old.Digest.String()}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Blob(old.Digest.String()); err != nil {
		t.Fatalf("retained blob freed by the displacing put: %v", err)
	}
	// A put that loses the order and is retained still leaves its blob.
	loser := remoteProg(t, r, scope, "q", 1, 7)
	if _, err := s.Commit(&Mutation{Versions: []Put{put(loser)}, Retain: []string{loser.Digest.String()}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Blob(loser.Digest.String()); err != nil {
		t.Fatalf("retain of a losing put was a silent no-op: %v", err)
	}
	// A retain of a digest that neither exists nor is put here is refused.
	if _, err := s.Commit(&Mutation{Retain: []string{object.DigestOf([]byte("none")).String()}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("%v", err)
	}
}

// an own put that would not replace anything is a no-op, not an error.
func TestLosingOwnPutIsNoOp(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	old := e.prog("p", 1, "/old")
	cur := e.prog("p", 5, "/cur")
	commitOwn(t, s, e.key, cur, "cur")
	r, err := s.Commit(&Mutation{Versions: []Put{put(old)}})
	if err != nil || r.Stored[0] {
		t.Fatalf("a losing own version: %v %+v", err, r)
	}
	if c, _ := s.Committed(cur.Key()); c.Digest != cur.Digest.String() {
		t.Fatal("committed changed")
	}
	if _, err := s.Blob(cur.Digest.String()); err != nil {
		t.Fatal(err)
	}
	// A winning one is refused with a clear message.
	win := e.prog("p", 9, "/win")
	_, err = s.Commit(&Mutation{Versions: []Put{put(win)}})
	if !errors.Is(err, ErrBadMutation) || !strings.Contains(err.Error(), "would replace") {
		t.Fatalf("%v", err)
	}
}
