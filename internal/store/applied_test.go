package store

import (
	"errors"
	"strings"
	"testing"
)

func TestAppliedRecordsReplayAsMeta(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	creator := newKey(t).Fingerprint()
	a := Applied{UID: strings.Repeat("a", 32), Digest: "sha256:" + strings.Repeat("1", 64), Signer: creator, Name: "bench",
		Seq: 3, HLC: ts(1).String(), State: AppliedCurrent, Keyed: true, Objects: map[string]string{"Program/x/bench": "sha256:" + strings.Repeat("2", 64)}}
	k, v := AppliedMeta(a)
	if _, err := s.Commit(&Mutation{Meta: map[string]string{k: v}}); err != nil {
		t.Fatal(err)
	}
	// A malformed record never reaches the journal.
	if _, err := s.Commit(&Mutation{Meta: map[string]string{AppliedMetaPrefix + "sha256:" + strings.Repeat("3", 64): `{"uid":"x"}`}}); !errors.Is(err, ErrBadMutation) {
		t.Fatalf("malformed record: %v", err)
	}
	s.Close()
	// Replay from the journal alone rebuilds the table.
	s = e.open()
	defer s.Close()
	got, err := s.AppliedFor(a.UID)
	if err != nil || len(got) != 1 {
		t.Fatalf("applied: %v %v", got, err)
	}
	if !got[0].Keyed || got[0].Name != "bench" || got[0].Objects["Program/x/bench"] == "" || got[0].Signer != creator {
		t.Fatalf("record: %+v", got[0])
	}
	if _, ok, _ := s.Meta(k); ok {
		t.Fatal("the record was also kept in meta")
	}
	if _, err := s.Commit(&Mutation{DeleteAppliedBy: creator}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.AppliedAll(); len(got) != 0 {
		t.Fatalf("delete-by left %v", got)
	}
}

// After a rollback the previous binary keeps applied records as plain meta
// rows; the next open of this binary moves them into the table, and a meta
// row wins over the table row of the same digest.
func TestAppliedMetaSweptAtOpen(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	creator := newKey(t).Fingerprint()
	mk := func(uid, digest string, seq uint64) Applied {
		return Applied{UID: strings.Repeat(uid, 32), Digest: "sha256:" + strings.Repeat(digest, 64), Signer: creator, Name: "bench",
			Seq: seq, HLC: ts(1).String(), State: AppliedCurrent, Objects: map[string]string{}}
	}
	have := mk("a", "1", 5)
	k, v := AppliedMeta(have)
	if _, err := s.Commit(&Mutation{Meta: map[string]string{k: v}}); err != nil {
		t.Fatal(err)
	}
	before, _ := s.AppliedAll()
	gen := before[0].Gen
	// Same digest, same seq, Gen 0 as a journaled record: only the state
	// differs.
	changed := have
	changed.State = AppliedPinned
	fresh := mk("b", "2", 1)
	for _, a := range []Applied{changed, fresh} {
		k, v := AppliedMeta(a)
		if _, err := s.db.Exec(`INSERT INTO meta(k,v) VALUES(?,?)`, k, v); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	for i := 0; i < 2; i++ { // the second open finds nothing left: idempotent
		s = e.open()
		all, err := s.AppliedAll()
		if err != nil || len(all) != 2 {
			t.Fatalf("open %d: applied %v %v", i, all, err)
		}
		for _, a := range all {
			if a.Digest == have.Digest && (a.State != AppliedPinned || a.Gen != gen) {
				t.Fatalf("the meta row did not win, or lost the generation: %+v", a)
			}
		}
		if m, _ := s.MetaByPrefix(AppliedMetaPrefix); len(m) != 0 {
			t.Fatalf("meta rows left: %v", m)
		}
		s.Close()
	}
}
