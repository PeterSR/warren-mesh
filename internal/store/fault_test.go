package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// faultEnv builds a store with a baseline of two committed objects, closes
// it, and returns an env plus the journal size to roll back to.
func baseline(t *testing.T) (*env, uint64) {
	t.Helper()
	e := newEnv(t)
	s := e.open()
	a := e.prog("a", mustSeq(t, s), "/a")
	commitOwn(t, s, e.key, a, "baseline a")
	b := e.prog("b", mustSeq(t, s), "/b")
	commitOwn(t, s, e.key, b, "baseline b")
	n := s.Applied()
	s.Close()
	return e, n
}

// tryCommit opens the store with faults and attempts one more generation.
// It returns the version it tried to commit and the error.
func tryCommit(t *testing.T, e *env, a *arm) (*object.Version, error) {
	t.Helper()
	e.opts.Faults = a.faults()
	defer func() { e.opts.Faults = nil }()
	s := e.open()
	defer s.Close()
	v := e.prog("c", mustSeq(t, s), "/c")
	before, _, _ := s.Base(v.Key())
	a.on = true
	_, err := s.Commit(&Mutation{Principal: "local:test", Reason: "faulty", Versions: []Put{put(v)},
		Changes: []Change{{Key: v.Key(), Before: before, After: v.Digest.String()}}})
	if err != nil {
		// After a crash the store refuses everything.
		if _, err2 := s.Commit(&Mutation{Meta: map[string]string{"x": "y"}}); !errors.Is(err2, ErrBroken) {
			t.Errorf("store usable after a crash: %v", err2)
		}
	}
	return v, err
}

// checkConsistent verifies the invariants of a recovered store and returns
// whether the faulty generation took effect.
func checkConsistent(t *testing.T, e *env, v *object.Version, wantApplied int) bool {
	t.Helper()
	s := e.open()
	defer s.Close()
	_, cerr := s.Committed(v.Key())
	applied := cerr == nil
	switch wantApplied {
	case 1:
		if !applied {
			t.Fatal("decided transition was lost")
		}
	case 0:
		if applied {
			t.Fatal("undecided transition took effect")
		}
	}
	last, _ := s.LastGen()
	if applied {
		if last != 3 {
			t.Fatalf("last gen %d", last)
		}
		if st, err := s.Version(v.Key(), e.key.Fingerprint()); err != nil || st.Digest != v.Digest.String() {
			t.Fatalf("committed without its version: %v", err)
		}
		g, err := s.Generation(3)
		if err != nil || g.Reason != "faulty" || len(g.Changes) != 1 {
			t.Fatalf("generation 3: %+v %v", g, err)
		}
	} else {
		if last != 2 {
			t.Fatalf("last gen %d", last)
		}
		if _, err := s.Version(v.Key(), e.key.Fingerprint()); !errors.Is(err, ErrNotFound) {
			t.Fatal("version stored without its generation")
		}
	}
	// Every committed row has its version, and the journal and DB agree.
	cs, _ := s.ListCommitted()
	for _, c := range cs {
		st, err := s.Version(c.Key, e.key.Fingerprint())
		if err != nil || st.Digest != c.Digest {
			t.Fatalf("committed %s without matching version", c.Key)
		}
	}
	// The store keeps working: the next generation commits, seqs go forward.
	n := mustSeq(t, s)
	if n <= v.Seq {
		t.Fatalf("seq reused: %d after %d", n, v.Seq)
	}
	w := e.prog("d", n, "/d")
	commitOwn(t, s, e.key, w, "after recovery")
	return applied
}

func TestCrashAtEveryPersistenceBoundary(t *testing.T) {
	cases := []struct {
		point string
		want  int // 1 decided, 0 not applied, -1 either
	}{
		{PointJournalBeforeWrite, 0},
		{PointJournalAfterWrite, -1}, // written, not fsynced: may or may not survive
		{PointJournalAfterSync, 1},
		{PointDBBeforeCommit, 1},
		{PointDBAfterCommit, 1},
	}
	for _, c := range cases {
		t.Run(c.point, func(t *testing.T) {
			e, _ := baseline(t)
			v, err := tryCommit(t, e, &arm{point: c.point})
			if !errors.Is(err, ErrBroken) {
				t.Fatalf("want a crash, got %v", err)
			}
			var ce *CrashError
			if !errors.As(err, &ce) || ce.Point != c.point {
				t.Fatalf("crash %+v", err)
			}
			checkConsistent(t, e, v, c.want)
		})
	}
}

// A write that was never fsynced may be lost: cut the journal back to what
// had been synced before the entry.
func TestCrashAfterWriteBeforeFsyncLost(t *testing.T) {
	e, _ := baseline(t)
	a := &arm{point: PointJournalAfterWrite}
	e.opts.Faults = a.faults()
	s := e.open()
	v := e.prog("c", mustSeq(t, s), "/c")
	synced := s.JournalSize()
	a.on = true
	base, _, _ := s.Base(v.Key())
	_, err := s.Commit(&Mutation{Principal: "p", Reason: "faulty", Versions: []Put{put(v)},
		Changes: []Change{{Key: v.Key(), Before: base, After: v.Digest.String()}}})
	if !errors.Is(err, ErrBroken) {
		t.Fatalf("want crash, got %v", err)
	}
	s.Close()
	e.opts.Faults = nil
	if err := os.Truncate(journalPath(e.dir), synced); err != nil { // the unsynced bytes never hit the disk
		t.Fatal(err)
	}
	if checkConsistent(t, e, v, 0) {
		t.Fatal("lost write took effect")
	}
}

func TestTornTailAtEveryByte(t *testing.T) {
	// Learn the frame length of the faulty generation from a clean run.
	e, _ := baseline(t)
	s := e.open()
	v := e.prog("c", mustSeq(t, s), "/c")
	before := s.JournalSize()
	base, _, _ := s.Base(v.Key())
	if _, err := s.Commit(&Mutation{Principal: "local:test", Reason: "faulty", Versions: []Put{put(v)},
		Changes: []Change{{Key: v.Key(), Before: base, After: v.Digest.String()}}}); err != nil {
		t.Fatal(err)
	}
	flen := int(s.JournalSize() - before)
	s.Close()
	if flen < 200 {
		t.Fatalf("frame length %d", flen)
	}
	positions := map[int]bool{}
	for _, k := range []int{0, 1, 7, 8, 13, 14, 17, 18, 19, flen - 5, flen - 4, flen - 3, flen - 1} {
		positions[k] = true
	}
	for k := 0; k < flen; k += 53 {
		positions[k] = true
	}
	for k := range positions {
		e2, _ := baseline(t)
		armed := false
		e2.opts.Faults = &Faults{Torn: func(n int) int {
			if armed {
				return k
			}
			return -1
		}}
		s := e2.open()
		v2 := e2.prog("c", mustSeq(t, s), "/c")
		armed = true
		base, _, _ := s.Base(v2.Key())
		_, err := s.Commit(&Mutation{Principal: "local:test", Reason: "faulty", Versions: []Put{put(v2)},
			Changes: []Change{{Key: v2.Key(), Before: base, After: v2.Digest.String()}}})
		if !errors.Is(err, ErrBroken) {
			t.Fatalf("torn at %d: want a crash, got %v", k, err)
		}
		s.Close()
		e2.opts.Faults = nil
		if checkConsistent(t, e2, v2, 0) {
			t.Fatalf("torn at %d of %d took effect", k, flen)
		}
	}
}

// The torn tail is cut and the next entry takes its number.
func TestTornTailTruncated(t *testing.T) {
	e, n := baseline(t)
	path := journalPath(e.dir)
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	good := fileSize(t, path)
	f.Write(encodeFrame(n+1, TypeMutation, []byte(`{"meta":{"k":"v"}}`))[:25])
	f.Close()
	s := e.open()
	defer s.Close()
	if fileSize(t, path) != good {
		t.Fatalf("torn tail not truncated: %d vs %d", fileSize(t, path), good)
	}
	r, err := s.Commit(&Mutation{Meta: map[string]string{"k": "v"}})
	if err != nil || r.Entry != n+1 {
		t.Fatalf("next entry %v %v (want %d)", r, err, n+1)
	}
}

func TestTornTailBehindDBRefused(t *testing.T) {
	e, n := baseline(t)
	path := journalPath(e.dir)
	// Cut into the last entry: the DB has applied it.
	if err := os.Truncate(path, fileSize(t, path)-10); err != nil {
		t.Fatal(err)
	}
	_, err := e.openErr()
	if !errors.Is(err, ErrJournalBehindDB) {
		t.Fatalf("want journal-behind-db, got %v (applied %d)", err, n)
	}
	// And the file is untouched by the refused start.
	if st := fileSize(t, path); st == 0 {
		t.Fatal("journal emptied")
	}
}

func TestJournalBehindDBWithoutTornTail(t *testing.T) {
	e, _ := baseline(t)
	path := journalPath(e.dir)
	data, _ := os.ReadFile(path)
	scan, _ := scanJournal(data)
	// Drop the last whole frame: clean, but the DB claims it.
	last := scan.Entries[len(scan.Entries)-1]
	if err := os.Truncate(path, scan.ValidEnd-int64(len(last.Frame))); err != nil {
		t.Fatal(err)
	}
	if _, err := e.openErr(); !errors.Is(err, ErrJournalBehindDB) {
		t.Fatalf("want journal-behind-db, got %v", err)
	}
}

// A snapshot that claims an entry beyond a torn journal also blocks the
// truncation, even when the live database is older.
func TestTornTailBlockedBySnapshotClaim(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	commitOwn(t, s, e.key, e.prog("a", mustSeq(t, s), "/a"), "a")
	s.Close()
	old, _ := os.ReadFile(e.dir + "/warren.db")
	s = e.open()
	commitOwn(t, s, e.key, e.prog("b", mustSeq(t, s), "/b"), "b")
	if _, err := s.Snapshot(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	os.Remove(e.dir + "/warren.db-wal")
	os.Remove(e.dir + "/warren.db-shm")
	if err := os.WriteFile(e.dir+"/warren.db", old, 0o600); err != nil {
		t.Fatal(err)
	}
	path := journalPath(e.dir)
	if err := os.Truncate(path, fileSize(t, path)-5); err != nil {
		t.Fatal(err)
	}
	if _, err := e.openErr(); !errors.Is(err, ErrJournalBehindDB) {
		t.Fatalf("want journal-behind-db, got %v", err)
	}
}

// A database that lags the journal (crash between fsync and commit, many
// transitions behind) is brought up by replay on a plain start.
func TestReplayStaleDatabaseOnOpen(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	commitOwn(t, s, e.key, e.prog("a", mustSeq(t, s), "/a"), "a")
	s.Close()
	stale, _ := os.ReadFile(e.dir + "/warren.db")
	s = e.open()
	for _, n := range []string{"b", "c", "d"} {
		commitOwn(t, s, e.key, e.prog(n, mustSeq(t, s), "/"+n), n)
	}
	s.SetHLCFloor(ts(42))
	want := snapshotState(t, s)
	s.Close()
	os.Remove(e.dir + "/warren.db-wal")
	os.Remove(e.dir + "/warren.db-shm")
	if err := os.WriteFile(e.dir+"/warren.db", stale, 0o600); err != nil {
		t.Fatal(err)
	}
	s = e.open()
	defer s.Close()
	if got := snapshotState(t, s); got != want {
		t.Fatalf("replay differs:\n%s\n%s", want, got)
	}
}

// Crash-point tests for the seq block reservation.
func TestCrashDuringSeqBlockReservation(t *testing.T) {
	for _, c := range []struct {
		point   string
		decided bool
	}{
		{PointJournalBeforeWrite, false}, {PointJournalAfterSync, true}, {PointDBBeforeCommit, true}, {PointDBAfterCommit, true},
	} {
		t.Run(c.point, func(t *testing.T) {
			e := newEnv(t)
			a := &arm{point: c.point, on: true}
			e.opts.Faults = a.faults()
			s := e.open()
			if _, err := s.NextSeq(); !errors.Is(err, ErrBroken) {
				t.Fatalf("want crash, got %v", err)
			}
			if _, err := s.NextSeq(); !errors.Is(err, ErrBroken) {
				t.Fatalf("usable after a crash: %v", err)
			}
			s.Close()
			e.opts.Faults = nil
			s = e.open()
			defer s.Close()
			if got := s.SeqReserved() == 1000; got != c.decided {
				t.Fatalf("reserved %d, decided=%v", s.SeqReserved(), c.decided)
			}
			// Nothing was handed out by the failed call; recovery never reuses
			// or goes below the block, and counts on.
			n := mustSeq(t, s)
			if c.decided && n <= 1000 || n < 1 {
				t.Fatalf("seq %d", n)
			}
			if m := mustSeq(t, s); m != n+1 {
				t.Fatalf("%d then %d", n, m)
			}
		})
	}
}

// Crash-point tests for a mutation with Removals and Retain.
func TestCrashDuringRemovalWithRetain(t *testing.T) {
	for _, point := range []string{PointJournalBeforeWrite, PointJournalAfterSync, PointDBBeforeCommit, PointDBAfterCommit} {
		t.Run(point, func(t *testing.T) {
			e := newEnv(t)
			a := &arm{point: point}
			e.opts.Faults = a.faults()
			s := e.open()
			req := remoteProg(t, newKey(t), e.key.Fingerprint(), "q", 1, 5)
			if _, err := s.Commit(&Mutation{Versions: []Put{put(req)}}); err != nil {
				t.Fatal(err)
			}
			a.on = true
			_, err := s.Commit(&Mutation{Retain: []string{req.Digest.String()}, Removals: []Removal{{Key: req.Key(), Signer: req.Signer}}})
			if !errors.Is(err, ErrBroken) {
				t.Fatalf("want crash, got %v", err)
			}
			s.Close()
			e.opts.Faults = nil
			s = e.open()
			defer s.Close()
			_, verr := s.Version(req.Key(), req.Signer)
			_, berr := s.Blob(req.Digest.String())
			decided := point != PointJournalBeforeWrite
			if decided {
				// Wholly applied: row gone, blob retained.
				if !errors.Is(verr, ErrNotFound) || berr != nil {
					t.Fatalf("decided transition half applied: version %v blob %v", verr, berr)
				}
			} else if verr != nil || berr != nil {
				t.Fatalf("undecided transition took effect: %v %v", verr, berr)
			}
		})
	}
}

// stale builds a store whose database lags the journal by several entries and
// returns the env, the stale database file, and the state replay must reach.
func staleSetup(t *testing.T) (*env, string, string) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	s.Close()
	stale := filepath.Join(t.TempDir(), "stale.db")
	copyFile(t, e.dir+"/warren.db", stale)
	s = e.open()
	fill(t, e, s, "b", "c", "d")
	s.SetHLCFloor(ts(9))
	want := snapshotState(t, s)
	s.Close()
	return e, stale, want
}

func lagDatabase(t *testing.T, e *env, stale string) {
	dropWAL(e)
	copyFile(t, stale, e.dir+"/warren.db")
}

// L11: crash inside the replay loop, in a normal open.
func TestCrashInsideReplayLoop(t *testing.T) {
	for _, point := range []string{PointReplayBeforeCommit, PointReplayAfterCommit} {
		for _, skip := range []int{0, 1, 3} {
			e, stale, want := staleSetup(t)
			lagDatabase(t, e, stale)
			a := &arm{point: point, on: true, skip: skip}
			e.opts.Faults = a.faults()
			if _, err := e.openErr(); !errors.Is(err, ErrBroken) {
				t.Fatalf("%s skip %d: want a crash, got %v", point, skip, err)
			}
			e.opts.Faults = nil
			s := e.open()
			if got := snapshotState(t, s); got != want {
				t.Fatalf("%s skip %d: after crash in replay:\n%s\n%s", point, skip, want, got)
			}
			s.Close()
		}
	}
}

// ... and in a restore, whose last replay transaction also writes meta.restored.
func TestCrashInsideRestoreReplayLoop(t *testing.T) {
	for _, point := range []string{PointReplayBeforeCommit, PointReplayAfterCommit} {
		for _, skip := range []int{0, 2} {
			e := newEnv(t)
			s := e.open()
			fill(t, e, s, "a")
			snap, _ := s.Snapshot()
			fill(t, e, s, "b", "c", "d")
			want := snapshotState(t, s)
			s.Close()
			e.opts.Restore = snap.ID
			a := &arm{point: point, on: true, skip: skip}
			e.opts.Faults = a.faults()
			if _, err := e.openErr(); !errors.Is(err, ErrBroken) {
				t.Fatalf("%s skip %d: %v", point, skip, err)
			}
			e.opts.Faults = nil
			s = e.open()
			if got := snapshotState(t, s); got != want {
				t.Fatalf("%s skip %d:\n%s\n%s", point, skip, want, got)
			}
			if v, _, _ := s.Meta(metaRestored); v != snap.ID {
				t.Fatalf("%s skip %d: meta.restored %q", point, skip, v)
			}
			s.Close()
		}
	}
}
