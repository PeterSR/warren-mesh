package store

import (
	"errors"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

func TestOpenCommitReadBack(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v := e.prog("bench", mustSeq(t, s), "/bin/a")
	r := commitOwn(t, s, e.key, v, "first")
	if r.Gen != 1 || r.Entry != 2 || !r.Stored[0] {
		// entry 1 is the seq block reserved by NextSeq
		t.Fatalf("result %+v", r)
	}
	c, err := s.Committed(v.Key())
	if err != nil || c.Digest != v.Digest.String() || c.Gen != 1 {
		t.Fatalf("committed %+v %v", c, err)
	}
	st, err := s.Version(v.Key(), e.key.Fingerprint())
	if err != nil || st.Digest != v.Digest.String() || st.Seq != v.Seq || st.Tomb {
		t.Fatalf("version %+v %v", st, err)
	}
	g, err := s.Generation(1)
	if err != nil || g.Principal != "local:test" || len(g.Changes) != 1 || g.Changes[0].Before != "" || g.Changes[0].After != v.Digest.String() {
		t.Fatalf("generation %+v %v", g, err)
	}
	b, err := s.Blob(v.Digest.String())
	if err != nil || b.Digest != v.Digest {
		t.Fatalf("blob %v", err)
	}
	if n, _ := s.BlobRefs(v.Digest.String()); n != 1 {
		t.Fatalf("refs %d", n)
	}
	if _, err := s.Version("Program/x/none", e.key.Fingerprint()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}

func TestReopenKeepsState(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	v := e.prog("bench", mustSeq(t, s), "/bin/a")
	commitOwn(t, s, e.key, v, "one")
	want := snapshotState(t, s)
	s.Close()
	s = e.open()
	defer s.Close()
	if got := snapshotState(t, s); got != want {
		t.Fatalf("state changed across reopen:\n%s\n%s", want, got)
	}
}

func TestSecondOpenIsLocked(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	if _, err := e.openErr(); !errors.Is(err, ErrLocked) {
		t.Fatalf("want ErrLocked, got %v", err)
	}
	s.Close()
	s2, err := e.openErr()
	if err != nil {
		t.Fatalf("after close: %v", err)
	}
	s2.Close()
}

func TestWrongNodeRefused(t *testing.T) {
	e := newEnv(t)
	e.open().Close()
	e.opts.Self = newKey(t).Fingerprint()
	if _, err := e.openErr(); !errors.Is(err, ErrWrongNode) {
		t.Fatalf("want ErrWrongNode, got %v", err)
	}
}

func TestVersionWinnerRuleInStore(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	other := newKey(t)
	o := mkObj(object.KindProgram, e.key.Fingerprint(), "bench", map[string]any{"path": "/a"}, 1)
	mk := func(seq uint64, path string) *object.Version {
		x := o
		x.Spec = []byte(`{"path":"` + path + `"}`)
		return signAs(t, other, x, seq, false)
	}
	v5, v3 := mk(5, "/five"), mk(3, "/three")
	// Higher seq wins whichever arrives first.
	for _, order := range [][]*object.Version{{v5, v3}, {v3, v5}} {
		e2 := newEnv(t)
		s2 := e2.open()
		var stored []bool
		for _, v := range order {
			r, err := s2.Commit(&Mutation{Versions: []Put{put(v)}})
			if err != nil {
				t.Fatal(err)
			}
			stored = append(stored, r.Stored[0])
		}
		st, _ := s2.Version(v5.Key(), other.Fingerprint())
		if st.Digest != v5.Digest.String() {
			t.Fatalf("order %v: stored seq %d", stored, st.Seq)
		}
		if n, err := s2.BlobRefs(v3.Digest.String()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("loser blob kept: refs %d %v", n, err)
		}
		s2.Close()
	}
	// Requests (other signer) are stored but do not become committed state.
	if _, err := s.Commit(&Mutation{Versions: []Put{put(v5)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Committed(v5.Key()); !errors.Is(err, ErrNotFound) {
		t.Fatal("a request became committed")
	}
}

func TestStaleBeforeRefused(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v1 := e.prog("p", mustSeq(t, s), "/a")
	commitOwn(t, s, e.key, v1, "one")
	v2 := e.prog("p", mustSeq(t, s), "/b")
	_, err := s.Commit(&Mutation{Principal: "x", Reason: "y", Versions: []Put{put(v2)},
		Changes: []Change{{Key: v2.Key(), Before: "", After: v2.Digest.String()}}})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("want ErrStale, got %v", err)
	}
	// Nothing was journaled or applied by the refusal.
	if got, _ := s.Committed(v1.Key()); got.Digest != v1.Digest.String() {
		t.Fatal("state changed")
	}
	if s.Applied() != 2 {
		t.Fatalf("applied %d", s.Applied())
	}
	// Correct before succeeds; tombstones are committed too and become the base.
	tb := signAs(t, e.key, tombOf(mkObj(object.KindProgram, e.key.Fingerprint(), "p", map[string]any{}, 1)), mustSeq(t, s), true)
	commitOwn(t, s, e.key, tb, "delete")
	base, none, _ := s.Base(tb.Key())
	if none || base != tb.Digest.String() {
		t.Fatalf("base after tombstone %q %v", base, none)
	}
	g, _ := s.Generation(2)
	if g.Changes[0].Before != v1.Digest.String() || g.Changes[0].After != tb.Digest.String() {
		t.Fatalf("%+v", g.Changes)
	}
}

func TestBadMutations(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v := e.prog("p", 1, "/a")
	other := newKey(t)
	ov := signAs(t, other, mkObj(object.KindProgram, e.key.Fingerprint(), "q", map[string]any{"path": "/a"}, 1), 1, false)
	cases := map[string]*Mutation{
		"managed meta":         {Meta: map[string]string{"journal_applied": "9"}},
		"changes no principal": {Versions: []Put{put(v)}, Changes: []Change{{Key: v.Key(), After: v.Digest.String()}}},
		"change not own":       {Principal: "p", Reason: "r", Versions: []Put{put(ov)}, Changes: []Change{{Key: ov.Key(), After: ov.Digest.String()}}},
		"change missing after": {Principal: "p", Reason: "r", Changes: []Change{{Key: v.Key(), After: v.Digest.String()}}},
		"principal no changes": {Principal: "p"},
		"bad outcome":          {Principal: "p", Reason: "r", Versions: []Put{put(v)}, Changes: []Change{{Key: v.Key(), After: v.Digest.String()}}, Outcomes: []Outcome{{Digest: v.Digest.String(), Key: "k", Signer: "s", Outcome: OutcomeStaleBase}}},
		"seq beyond cap":       {SeqBlock: object.MaxSeq + 1},
		"bad envelope":         {Versions: []Put{{Envelope: object.Envelope{Payload: "x", Sig: "y"}}}},
		"bad retain":           {Retain: []string{"nope"}},
	}
	for name, m := range cases {
		if _, err := s.Commit(m); err == nil {
			t.Errorf("%s: accepted", name)
		} else if !errors.Is(err, ErrBadMutation) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if s.Applied() != 0 {
		t.Fatalf("rejected mutations were journaled: applied=%d", s.Applied())
	}
	// A tampered signature is refused before the journal.
	bad := v.Envelope
	bad.Sig = ov.Envelope.Sig
	if _, err := s.Commit(&Mutation{Versions: []Put{{Envelope: bad}}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("bad signature: %v", err)
	}
}

func TestSeqBlocks(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	if got := mustSeq(t, s); got != 1 {
		t.Fatalf("first seq %d", got)
	}
	if s.SeqReserved() != 1000 {
		t.Fatalf("reserved %d", s.SeqReserved())
	}
	if s.Applied() != 1 {
		t.Fatalf("block reservation was not journaled: %d", s.Applied())
	}
	for i := 2; i <= 1000; i++ {
		if got := mustSeq(t, s); got != uint64(i) {
			t.Fatalf("seq %d", got)
		}
	}
	if s.Applied() != 1 {
		t.Fatalf("journaled inside the block: %d", s.Applied())
	}
	if got := mustSeq(t, s); got != 1001 || s.SeqReserved() != 2000 || s.Applied() != 2 {
		t.Fatalf("next block: %d %d %d", got, s.SeqReserved(), s.Applied())
	}
	s.Close()
	// After a restart the unused rest of the block is skipped, never reused.
	s = e.open()
	defer s.Close()
	if got := mustSeq(t, s); got != 2001 {
		t.Fatalf("seq after restart %d", got)
	}
	// RaiseSeq makes the counter pass a seq seen elsewhere.
	if err := s.RaiseSeq(5000); err != nil {
		t.Fatal(err)
	}
	if got := mustSeq(t, s); got != 5001 {
		t.Fatalf("after raise %d", got)
	}
	if s.SeqReserved() < 5001 {
		t.Fatalf("reserved %d", s.SeqReserved())
	}
	if err := s.RaiseSeq(object.MaxSeq); !errors.Is(err, ErrSeqExhausted) {
		t.Fatalf("raise to cap: %v", err)
	}
}

func TestSeqCap(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	if err := s.RaiseSeq(object.MaxSeq - 2); err != nil {
		t.Fatal(err)
	}
	if got := mustSeq(t, s); got != object.MaxSeq-1 {
		t.Fatalf("%d", got)
	}
	if got := mustSeq(t, s); got != object.MaxSeq {
		t.Fatalf("%d", got)
	}
	if _, err := s.NextSeq(); !errors.Is(err, ErrSeqExhausted) {
		t.Fatalf("past cap: %v", err)
	}
}

func TestHLCFloor(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	if err := s.SetHLCFloor(ts(500)); err != nil {
		t.Fatal(err)
	}
	// A floor is a set: clock reset may lower it.
	if err := s.SetHLCFloor(ts(300)); err != nil {
		t.Fatal(err)
	}
	if s.HLCFloor() != ts(300) {
		t.Fatalf("floor %v", s.HLCFloor())
	}
	s.Close()
	s = e.open()
	defer s.Close()
	if s.HLCFloor() != ts(300) {
		t.Fatalf("floor after reopen %v", s.HLCFloor())
	}
}

func TestMetaAndLeavesAndMarkers(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	d1, d2 := object.DigestOf([]byte("a")).String(), object.DigestOf([]byte("b")).String()
	_, err := s.Commit(&Mutation{
		Meta:          map[string]string{MetaMesh: "abc", MetaGenesis: d1},
		Leaves:        []LeaveRow{{Signer: "k", Digest: d1}, {Signer: "k", Digest: d2}},
		Equivocations: []Equivocation{{Signer: "k", A: d1, B: d2}},
		Expiries:      []Expiry{{Endorsement: d1, Decided: false}},
		Evicted:       []Evicted{{Key: "Endorsement/a/b", Signer: "k", Seq: 3, HLC: ts(5).String(), Digest: d1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if v, ok, _ := s.Meta(MetaMesh); !ok || v != "abc" {
		t.Fatal("meta")
	}
	if ds, _ := s.LeaveDigests("k"); len(ds) != 2 {
		t.Fatal("leaves")
	}
	if q, err := s.Equivocation("k"); err != nil || q.A != d1 {
		t.Fatal("equivocation")
	}
	// A decided expiry is never undone.
	s.Commit(&Mutation{Expiries: []Expiry{{Endorsement: d1, Decided: true}}})
	s.Commit(&Mutation{Expiries: []Expiry{{Endorsement: d1, Decided: false}}})
	if d, _ := s.ExpiryDecided(d1); !d {
		t.Fatal("decided expiry was undone")
	}
	// Evicted keeps the highest seen.
	s.Commit(&Mutation{Evicted: []Evicted{{Key: "Endorsement/a/b", Signer: "k", Seq: 2, HLC: ts(9).String(), Digest: d2}}})
	if ev, _ := s.EvictedRecord("Endorsement/a/b", "k"); ev.Seq != 3 {
		t.Fatalf("evicted %+v", ev)
	}
	s.Commit(&Mutation{Evicted: []Evicted{{Key: "Endorsement/a/b", Signer: "k", Seq: 4, HLC: ts(1).String(), Digest: d2}}})
	if ev, _ := s.EvictedRecord("Endorsement/a/b", "k"); ev.Seq != 4 {
		t.Fatalf("evicted %+v", ev)
	}
}
