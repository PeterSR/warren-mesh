package store

import (
	"errors"
	"testing"
)

func TestSyncEpochsKeepCursors(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = v1Only()
	s := e.open()
	peer := newKey(t).Fingerprint()
	if _, err := s.db.Exec(`INSERT INTO sync(peer,epoch,cursor) VALUES(?,?,?)`, peer, "first", 12); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	e.opts.Migrations = nil
	s = e.open()
	defer s.Close()
	if p, err := s.SyncProgress(peer); err != nil || p != (SyncProgress{"first", 12}) {
		t.Fatalf("migrated progress = %+v, %v", p, err)
	}
	for _, p := range []SyncProgress{{"first", 4}, {"second", 3}, {"second", 1}} {
		if err := s.SaveSyncProgress(peer, p); err != nil {
			t.Fatal(err)
		}
	}
	for epoch, want := range map[string]int64{"first": 12, "second": 3} {
		if got, err := s.Cursor(peer, epoch); err != nil || got != want {
			t.Fatalf("cursor for %s = %d, %v", epoch, got, err)
		}
	}
	if p, err := s.SyncProgress(peer); err != nil || p != (SyncProgress{"second", 3}) {
		t.Fatalf("current progress = %+v, %v", p, err)
	}
}

func TestRetainedDigestCountsAgainstPhysicalQuota(t *testing.T) {
	e := newEnv(t)
	lim := DefaultLimits()
	lim.StoreBytes, lim.ReserveBytes = 5500, 1000
	e.opts.Limits = &lim
	s := e.open()
	defer s.Close()
	k := newKey(t)
	v1 := remoteProg(t, k, e.key.Fingerprint(), "take", 1, 2000)
	v2 := remoteProg(t, k, e.key.Fingerprint(), "take", 2, 2000)
	if _, err := s.Commit(&Mutation{
		Versions: []Put{put(v1)}, Retain: []string{v1.Digest.String()},
	}); err != nil {
		t.Fatal(err)
	}
	before := s.Applied()
	for _, m := range []*Mutation{
		{Versions: []Put{put(v2)}},
		{Versions: []Put{put(v1), put(v2)}, Retain: []string{v2.Digest.String()}},
	} {
		if _, err := s.Commit(m); !errors.Is(err, ErrLimit) {
			t.Fatalf("retained blob replacement: %v", err)
		}
		if s.Applied() != before {
			t.Fatal("quota failure reached the journal")
		}
	}
}
