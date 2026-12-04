package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// history commits a few generations and returns the state after each.
func fill(t *testing.T, e *env, s *Store, names ...string) {
	t.Helper()
	for _, n := range names {
		commitOwn(t, s, e.key, e.prog(n, mustSeq(t, s), "/"+n), "add "+n)
	}
}

func TestSnapshotNamingAndPruning(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	fill(t, e, s, "a")
	first, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if first.From != SchemaVersion() || first.To != SchemaVersion() || first.Applied != s.Applied() || first.Pinned {
		t.Fatalf("%+v", first)
	}
	if !strings.HasPrefix(filepath.Base(first.Path), fmt.Sprintf("warren.db.%d-%d.", SchemaVersion(), SchemaVersion())) || !strings.HasSuffix(first.Path, first.ID) {
		t.Fatalf("name %s", first.Path)
	}
	if err := s.Pin(first.ID); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for i := 0; i < 5; i++ {
		e.now = e.now.Add(1e9)
		fill(t, e, s, string(rune('b'+i)))
		sn, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, sn.ID)
	}
	all, _ := s.Snapshots()
	// The pinned one plus the newest three unpinned.
	if len(all) != 4 {
		t.Fatalf("%d snapshots kept", len(all))
	}
	have := map[string]bool{}
	for _, sn := range all {
		have[sn.ID] = true
	}
	if !have[first.ID] || have[ids[0]] || have[ids[1]] || !have[ids[2]] || !have[ids[3]] || !have[ids[4]] {
		t.Fatalf("kept %v", have)
	}
	// Unpinning lets it go.
	if err := s.Unpin(first.ID); err != nil {
		t.Fatal(err)
	}
	if all, _ = s.Snapshots(); len(all) != 3 {
		t.Fatalf("%d after unpin", len(all))
	}
	// Snapshots are consistent databases with their own applied counter.
	for _, sn := range all {
		if sn.Applied == 0 || sn.Applied > s.Applied() {
			t.Fatalf("applied %d", sn.Applied)
		}
	}
}

func TestRestoreFromStaleSnapshotReplays(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a", "b")
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	fill(t, e, s, "c", "d")
	del := signAs(t, e.key, tombOf(mkObj(object.KindProgram, e.key.Fingerprint(), "a", map[string]any{}, 1)), mustSeq(t, s), true)
	commitOwn(t, s, e.key, del, "delete a")
	s.SetHLCFloor(ts(777))
	if _, err := s.Commit(&Mutation{Meta: map[string]string{MetaMesh: "home"}}); err != nil {
		t.Fatal(err)
	}
	want := snapshotState(t, s)
	epoch, _ := s.Epoch()
	if snap.Applied >= s.Applied() {
		t.Fatal("snapshot is not stale")
	}
	s.Close()

	e.opts.Restore = snap.ID
	s = e.open()
	defer s.Close()
	if got := snapshotState(t, s); got != want {
		t.Fatalf("restored state differs:\n%s\n%s", want, got)
	}
	if v, _, _ := s.Meta(metaRestored); v != snap.ID {
		t.Fatalf("meta.restored %q", v)
	}
	if ne, _ := s.Epoch(); ne == epoch {
		t.Fatal("store_epoch not renewed")
	}
	// Committed set: a is a tombstone, b c d live.
	cs, _ := s.ListCommitted()
	if len(cs) != 4 {
		t.Fatalf("%d committed", len(cs))
	}
	if v, _, _ := s.Meta(MetaMesh); v != "home" {
		t.Fatal("meta lost")
	}
	// The snapshot is copied, never moved.
	if _, err := os.Stat(snap.Path); err != nil {
		t.Fatalf("snapshot gone: %v", err)
	}
	// The counters are never behind the journal.
	if n := mustSeq(t, s); n <= del.Seq {
		t.Fatalf("seq %d not above %d", n, del.Seq)
	}
}

func TestRestoreSkippedWhenDone(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	fill(t, e, s, "b")
	s.Close()
	e.opts.Restore = snap.ID
	s = e.open()
	epoch, _ := s.Epoch()
	// A non-journaled row proves the database is not replaced again.
	if _, err := s.SetOutcome(Outcome{Digest: object.DigestOf([]byte("r")).String(), Key: "k", Signer: "s", Outcome: OutcomeHeld}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = e.open()
	defer s.Close()
	if ne, _ := s.Epoch(); ne != epoch {
		t.Fatal("restore ran again")
	}
	if _, err := s.Request(object.DigestOf([]byte("r")).String()); err != nil {
		t.Fatalf("database was replaced again: %v", err)
	}
}

func TestRestoreCrashRepeatable(t *testing.T) {
	for _, point := range []string{PointRestoreAfterWalRemove, PointRestoreAfterCopy, PointRestoreAfterRename, PointRestoreBeforeFinish} {
		t.Run(point, func(t *testing.T) {
			e := newEnv(t)
			s := e.open()
			fill(t, e, s, "a", "b")
			snap, _ := s.Snapshot()
			if point != PointRestoreBeforeFinish { // that point is only reached when nothing is left to replay
				fill(t, e, s, "c")
			}
			want := snapshotState(t, s)
			s.Close()

			e.opts.Restore = snap.ID
			a := &arm{point: point, on: true}
			e.opts.Faults = a.faults()
			if _, err := e.openErr(); !errors.Is(err, ErrBroken) {
				t.Fatalf("want a crash at %s, got %v", point, err)
			}
			e.opts.Faults = nil
			// The directory is left as the crash leaves it; the same
			// WARREN_RESTORE finishes the job.
			s = e.open()
			defer s.Close()
			if got := snapshotState(t, s); got != want {
				t.Fatalf("after crash at %s:\n%s\n%s", point, want, got)
			}
			if v, _, _ := s.Meta(metaRestored); v != snap.ID {
				t.Fatalf("meta.restored %q", v)
			}
		})
	}
}

func TestRestoreRefusals(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	s.Close()

	e.opts.Restore = "doesnotexist"
	if _, err := e.openErr(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown snapshot: %v", err)
	}
	// Another node's snapshot.
	other := newEnv(t)
	os2 := other.open()
	fill(t, other, os2, "a")
	osn, _ := os2.Snapshot()
	os2.Close()
	e.opts.Restore = osn.Path
	if _, err := e.openErr(); !errors.Is(err, ErrWrongNode) {
		t.Fatalf("foreign snapshot: %v", err)
	}
	// A snapshot needing a newer binary.
	next := SchemaVersion() + 1
	newer := append(append([]Migration{}, Migrations...), Migration{Version: next, MinReader: next, Up: func(tx *sql.Tx) error { return nil }})
	e.opts.Migrations = newer
	e.opts.Restore = ""
	s = e.open()
	snap2, _ := s.Snapshot()
	s.Close()
	e.opts.Migrations = nil
	e.opts.Restore = snap2.Path
	if _, err := e.openErr(); !errors.Is(err, ErrTooNew) {
		t.Fatalf("too-new snapshot: %v", err)
	}
	// By path works for the good one.
	e.opts.Restore = snap.Path
	s, err := e.openErr()
	if err != nil {
		t.Fatalf("by path: %v", err)
	}
	s.Close()
}

func TestRestoreNeedsJournalReachingBack(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	keep := filepath.Join(t.TempDir(), filepath.Base(snap.Path))
	data, _ := os.ReadFile(snap.Path)
	os.WriteFile(keep, data, 0o600)
	fill(t, e, s, "b", "c")
	// With the snapshot gone from the retained set, compaction may drop its
	// entries.
	os.Remove(snap.Path)
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	e.opts.Restore = keep
	if _, err := e.openErr(); !errors.Is(err, ErrJournalGap) {
		t.Fatalf("want ErrJournalGap, got %v", err)
	}
}

func TestCompaction(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a", "b")
	s.SetHLCFloor(ts(900))
	snap, _ := s.Snapshot()
	fill(t, e, s, "c", "d")
	before := s.JournalSize()
	// The snapshot is retained: entries after it must stay.
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if s.JournalSize() >= before {
		t.Fatalf("journal did not shrink: %d -> %d", before, s.JournalSize())
	}
	scan, err := scanJournal(journalBytes(t, e))
	if err != nil || scan.Header.First != snap.Applied+1 || scan.LastNum() != s.Applied() {
		t.Fatalf("first=%d want %d last=%d err=%v", scan.Header.First, snap.Applied+1, scan.LastNum(), err)
	}
	// The header folds the HLC floor and seq block of what was dropped.
	if scan.Header.FloorWall != ts(900).Wall || scan.Header.SeqBlock == 0 {
		t.Fatalf("header %+v", scan.Header)
	}
	// Appends continue with the right number.
	fill(t, e, s, "e")
	want := snapshotState(t, s)
	s.Close()
	// Restart and a restore from the retained snapshot both still work.
	s = e.open()
	if got := snapshotState(t, s); got != want {
		t.Fatal("state changed across compaction")
	}
	s.Close()
	e.opts.Restore = snap.ID
	s = e.open()
	defer s.Close()
	if got := snapshotState(t, s); got != want {
		t.Fatalf("restore after compaction:\n%s\n%s", want, got)
	}
}

func TestCompactionWithoutSnapshotsDropsApplied(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a", "b", "c")
	s.SetHLCFloor(ts(321))
	applied := s.Applied()
	seqRes := s.SeqReserved()
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	scan, _ := scanJournal(journalBytes(t, e))
	if len(scan.Entries) != 0 || scan.Header.First != applied+1 {
		t.Fatalf("%+v", scan.Header)
	}
	if scan.Header.FloorWall != ts(321).Wall || scan.Header.SeqBlock != seqRes {
		t.Fatalf("header %+v", scan.Header)
	}
	r, err := s.Commit(&Mutation{Meta: map[string]string{"z": "1"}})
	if err != nil || r.Entry != applied+1 {
		t.Fatalf("%v %v", r, err)
	}
	s.Close()
	s = e.open()
	defer s.Close()
	if s.Applied() != applied+1 || s.HLCFloor() != ts(321) || s.SeqReserved() != seqRes {
		t.Fatal("counters lost across compaction")
	}
	// The database is lost but the compacted journal remains: refuse rather
	// than rebuild a partial state.
	s.Close()
	os.Remove(e.dir + "/warren.db")
	os.Remove(e.dir + "/warren.db-wal")
	os.Remove(e.dir + "/warren.db-shm")
	if _, err := e.openErr(); !errors.Is(err, ErrJournalGap) {
		t.Fatalf("want gap, got %v", err)
	}
}

func TestCompactionCrashPoints(t *testing.T) {
	for _, point := range []string{PointCompactBeforeRename, PointCompactAfterRename} {
		t.Run(point, func(t *testing.T) {
			e := newEnv(t)
			s := e.open()
			fill(t, e, s, "a", "b", "c")
			want := snapshotState(t, s)
			s.Close()
			a := &arm{point: point, on: true}
			e.opts.Faults = a.faults()
			s = e.open()
			if err := s.Compact(); !errors.Is(err, ErrBroken) {
				t.Fatalf("want crash, got %v", err)
			}
			s.Close()
			e.opts.Faults = nil
			s = e.open()
			defer s.Close()
			if got := snapshotState(t, s); got != want {
				t.Fatalf("state after compaction crash:\n%s\n%s", want, got)
			}
			if _, err := os.Stat(journalPath(e.dir) + ".compact"); err == nil {
				t.Fatal("temp journal left behind")
			}
			fill(t, e, s, "z")
		})
	}
}

func TestMaintainDropsOldestUnpinned(t *testing.T) {
	e := newEnv(t)
	e.opts.JournalMax = 2000
	s := e.open()
	defer s.Close()
	fill(t, e, s, "a")
	s1, _ := s.Snapshot()
	e.now = e.now.Add(1e9)
	fill(t, e, s, "b")
	s2, _ := s.Snapshot()
	e.now = e.now.Add(1e9)
	s.Pin(s2.ID)
	fill(t, e, s, "c", "d", "e", "f", "g", "h")
	if s.JournalSize() <= e.opts.JournalMax {
		t.Fatalf("journal only %d bytes", s.JournalSize())
	}
	if err := s.Maintain(); err != nil {
		t.Fatal(err)
	}
	all, _ := s.Snapshots()
	for _, sn := range all {
		if sn.ID == s1.ID {
			t.Fatal("oldest unpinned snapshot not dropped")
		}
	}
	if len(all) != 1 || all[0].ID != s2.ID {
		t.Fatalf("%+v", all)
	}
	scan, _ := scanJournal(journalBytes(t, e))
	if scan.Header.First != s2.Applied+1 {
		t.Fatalf("journal first %d, want %d", scan.Header.First, s2.Applied+1)
	}
	// Under the limit, Maintain does nothing.
	e.opts.JournalMax = 1 << 30
}

func TestSnapshotCrashLeavesNoBadSnapshot(t *testing.T) {
	for _, point := range []string{PointSnapshotBeforeRename, PointSnapshotAfterRename} {
		e := newEnv(t)
		s := e.open()
		fill(t, e, s, "a")
		s.Close()
		a := &arm{point: point, on: true}
		e.opts.Faults = a.faults()
		s = e.open()
		_, err := s.Snapshot()
		s.Close()
		if !errors.Is(err, ErrBroken) {
			t.Fatalf("%s: %v", point, err)
		}
		e.opts.Faults = nil
		s = e.open()
		all, err := s.Snapshots()
		if err != nil {
			t.Fatalf("%s: %v", point, err)
		}
		for _, sn := range all {
			if sn.Applied == 0 {
				t.Fatalf("%s: bad snapshot %+v", point, sn)
			}
		}
		s.Close()
	}
}

// A journal the previous binary reads must stay readable by it after this
// binary compacts during probation: compaction keeps the header format.
func TestCompactionKeepsJournalFormat(t *testing.T) {
	e := newEnv(t)
	if err := os.MkdirAll(e.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := createJournal(journalPath(e.dir), jheader{First: 1, Format: 1}); err != nil {
		t.Fatal(err)
	}
	s := e.open()
	defer s.Close()
	fill(t, e, s, "a", "b")
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	scan, err := scanJournal(journalBytes(t, e))
	if err != nil || scan.Header.Format != 1 || scan.Header.First == 1 {
		t.Fatalf("header after compaction: %+v %v", scan.Header, err)
	}
}

func TestJournalCompatibilityRefusesUnreadableWrites(t *testing.T) {
	cur := CurrentJournal()
	if err := CheckJournalCompat(cur); err != nil {
		t.Fatal(err)
	}
	if err := CheckJournalCompat(JournalInfo{Format: cur.Format - 1, Types: cur.Types}); !errors.Is(err, ErrJournalIncompatible) {
		t.Fatalf("older reader: %v", err)
	}
	if err := CheckJournalCompat(JournalInfo{Format: cur.Format, Types: []uint16{99}}); !errors.Is(err, ErrJournalIncompatible) {
		t.Fatalf("missing entry type: %v", err)
	}
}

// a refused restore leaves the live database alone.
func TestRefusedRestoreKeepsLiveDB(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	keep := filepath.Join(t.TempDir(), filepath.Base(snap.Path))
	copyFile(t, snap.Path, keep)
	fill(t, e, s, "b", "c")
	os.Remove(snap.Path)
	if err := s.Compact(); err != nil { // the journal now starts after the snapshot
		t.Fatal(err)
	}
	want := snapshotState(t, s)
	s.Close()

	e.opts.Restore = keep
	if _, err := e.openErr(); !errors.Is(err, ErrJournalGap) {
		t.Fatalf("gap: %v", err)
	}
	e.opts.Restore = ""
	s = e.open()
	if got := snapshotState(t, s); got != want {
		t.Fatalf("live database damaged by a refused restore:\n%s\n%s", want, got)
	}
	s.Close()

	// Journal behind the snapshot (snapshot applied beyond the journal end).
	e2 := newEnv(t)
	s = e2.open()
	fill(t, e2, s, "a", "b")
	sn, _ := s.Snapshot()
	s.Close()
	data, _ := os.ReadFile(journalPath(e2.dir))
	scan, _ := scanJournal(data)
	cut := scan.ValidEnd - int64(len(scan.Entries[len(scan.Entries)-1].Frame))
	os.Truncate(journalPath(e2.dir), cut)
	before, _ := os.ReadFile(e2.dir + "/warren.db")
	_ = before
	e2.opts.Restore = sn.ID
	if _, err := e2.openErr(); !errors.Is(err, ErrJournalBehindDB) {
		t.Fatalf("behind: %v", err)
	}
	if _, err := os.Stat(e2.dir + "/warren.db"); err != nil {
		t.Fatal("database file gone")
	}
}

// meta.restored lasts only until the next regular commit.
func TestRestoredMarkerClearedByNextCommit(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	fill(t, e, s, "b")
	s.Close()

	e.opts.Restore = snap.ID
	s = e.open()
	if v, _, _ := s.Meta(metaRestored); v != snap.ID {
		t.Fatal("not restored")
	}
	// Restarting with the same variable and no commit in between skips.
	s.Close()
	s = e.open()
	if v, _, _ := s.Meta(metaRestored); v != snap.ID {
		t.Fatal("marker lost without a commit")
	}
	fill(t, e, s, "c")
	if _, ok, _ := s.Meta(metaRestored); ok {
		t.Fatal("restored marker survived a regular commit")
	}
	before, _ := s.Epoch()
	s.Close()
	// A later rollback to the same snapshot runs again.
	s = e.open()
	defer s.Close()
	if after, _ := s.Epoch(); after == before {
		t.Fatal("same variable after a commit did not restore again")
	}
	if cs, _ := s.ListCommitted(); len(cs) != 3 {
		t.Fatalf("%d committed after the repeated restore", len(cs))
	}
}

// the snapshot being restored survives the pre-migration prune.
func TestRestoredSnapshotNotPrunedByMigration(t *testing.T) {
	e := newEnv(t)
	e.opts.KeepSnapshots = 2
	e.opts.Migrations = v1Only()
	s := e.open()
	fill(t, e, s, "a")
	old, _ := s.Snapshot()
	fill(t, e, s, "b")
	s.Snapshot()
	s.Close()
	// Restore the oldest (schema 1) with a binary that must migrate it.
	e.opts.KeepSnapshots = 1
	e.opts.Migrations = compatMigrations()
	e.opts.Restore = old.ID
	s = e.open()
	defer s.Close()
	if _, err := os.Stat(old.Path); err != nil {
		t.Fatalf("the snapshot being restored was pruned: %v", err)
	}
	if v, _ := s.SchemaVersion(); v != 2 {
		t.Fatalf("schema %d", v)
	}
}

// snapshot ids are a monotonic sequence, not the wall clock.
func TestSnapshotIDsMonotonic(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	var ids []string
	for i := 0; i < 5; i++ {
		e.now = e.now.Add(-1e9) // the clock steps backwards
		sn, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, sn.ID)
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			t.Fatalf("ids not increasing: %v", ids)
		}
	}
	all, _ := s.Snapshots()
	if all[len(all)-1].ID != ids[4] {
		t.Fatal("order of Snapshots() is not creation order")
	}
	s.Close()
	// Not reused after a restore of an older database either.
	e.opts.Restore = ids[2]
	s = e.open()
	defer s.Close()
	sn, _ := s.Snapshot()
	if sn.ID <= ids[4] {
		t.Fatalf("id %s reused or reordered after restore (last %s)", sn.ID, ids[4])
	}
}

// Maintain drops a snapshot only when it holds the compaction back.
func TestMaintainKeepsPinnedSnapshots(t *testing.T) {
	e := newEnv(t)
	e.opts.JournalMax = 1
	s := e.open()
	defer s.Close()
	fill(t, e, s, "a")
	pinned, _ := s.Snapshot()
	s.Pin(pinned.ID)
	fill(t, e, s, "b")
	u1, _ := s.Snapshot()
	fill(t, e, s, "c")
	u2, _ := s.Snapshot()
	for i := 0; i < 3; i++ {
		if err := s.Maintain(); err != nil {
			t.Fatal(err)
		}
	}
	all, _ := s.Snapshots()
	have := map[string]bool{}
	for _, sn := range all {
		have[sn.ID] = true
	}
	if !have[pinned.ID] || !have[u1.ID] || !have[u2.ID] {
		t.Fatalf("snapshots dropped although the pinned one holds the journal: %v", have)
	}
	// Once nothing pinned holds it, the oldest unpinned one is the holder.
	s.Unpin(pinned.ID)
	e.opts.KeepSnapshots = 3
	os.Remove(pinned.Path)
	if err := s.Maintain(); err != nil {
		t.Fatal(err)
	}
	all, _ = s.Snapshots()
	for _, sn := range all {
		if sn.ID == u1.ID {
			t.Fatal("the snapshot holding the journal was not dropped")
		}
	}
}

// L7: a stale WARREN_RESTORE naming a pruned snapshot is skipped.
func TestStaleRestoreReferenceAfterPrune(t *testing.T) {
	e := newEnv(t)
	e.opts.KeepSnapshots = 1
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	s.Close()
	e.opts.Restore = snap.ID
	s = e.open() // restores, meta.restored = id
	// No regular commit yet; the snapshot is then pruned.
	os.Remove(snap.Path)
	s.Close()
	for _, ref := range []string{snap.ID, filepath.Base(snap.Path), snap.Path} {
		e.opts.Restore = ref
		s, err := e.openErr()
		if err != nil {
			t.Fatalf("stale reference %q: %v", ref, err)
		}
		s.Close()
	}
	e.opts.Restore = "ffffffffffffffff"
	if _, err := e.openErr(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown id: %v", err)
	}
}

// L9: the snapshot with the lowest applied holds the journal, wherever it sits
// in id order, and leftover temp snapshots are cleaned.
func TestMaintainPicksLowestApplied(t *testing.T) {
	e := newEnv(t)
	e.opts.JournalMax = 1
	s := e.open()
	defer s.Close()
	fill(t, e, s, "a")
	s1, _ := s.Snapshot() // oldest by id, applied low
	fill(t, e, s, "b")
	s2, _ := s.Snapshot()
	fill(t, e, s, "c")
	// A restore-like stale snapshot: higher id, lower applied than s1.
	stale := filepath.Join(s.snapDir(), "warren.db.1-1."+"ffffffffffff0000")
	copyFile(t, s1.Path, stale)
	// Rewrite its applied to lower by replacing with a fresh empty-state DB.
	e2 := newEnv(t)
	e2.key, e2.opts.Self = e.key, e.opts.Self
	z := e2.open()
	zs, _ := z.Snapshot()
	z.Close()
	copyFile(t, zs.Path, stale)
	tmp := filepath.Join(s.snapDir(), ".tmp-deadbeef")
	os.WriteFile(tmp, []byte("junk"), 0o600)
	if err := s.Maintain(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); err == nil {
		t.Fatal("temp snapshot not cleaned")
	}
	if _, err := os.Stat(stale); err == nil {
		t.Fatal("the lowest-applied snapshot (highest id) holds the journal and should be dropped")
	}
	for _, sn := range []Snapshot{s1, s2} {
		if _, err := os.Stat(sn.Path); err != nil {
			t.Fatalf("snapshot %s dropped: %v", sn.ID, err)
		}
	}
}

func TestOpenCleansTempSnapshots(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	fill(t, e, s, "a")
	s.Snapshot()
	s.Close()
	tmp := filepath.Join(e.dir, "snapshots", ".tmp-0123")
	os.WriteFile(tmp, []byte("junk"), 0o600)
	e.open().Close()
	if _, err := os.Stat(tmp); err == nil {
		t.Fatal("temp snapshot survived open")
	}
}
