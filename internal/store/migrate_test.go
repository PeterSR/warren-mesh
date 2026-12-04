package store

import (
	"database/sql"
	"errors"
	"testing"
)

func v1Only() []Migration { return []Migration{Migrations[0]} }

// compat adds a nullable column an older binary never reads: safe for it.
func compatMigrations() []Migration {
	return append(v1Only(), Migration{Version: 2, Name: "add note", Up: func(tx *sql.Tx) error {
		_, err := tx.Exec(`ALTER TABLE generations ADD COLUMN note TEXT`)
		return err
	}})
}

// breaking changes what an older binary writes: it must refuse.
func breakingMigrations() []Migration {
	return append(v1Only(), Migration{Version: 2, Name: "rename", MinReader: 2, Up: func(tx *sql.Tx) error {
		_, err := tx.Exec(`ALTER TABLE changes ADD COLUMN extra TEXT NOT NULL DEFAULT ''`)
		return err
	}})
}

func TestFreshDatabaseLatestSchema(t *testing.T) {
	e := newEnv(t)
	s := e.open()
	defer s.Close()
	v, _ := s.SchemaVersion()
	mr, _ := s.MinReader()
	if v != SchemaVersion() || mr != 3 {
		t.Fatalf("schema %d min_reader %d", v, mr)
	}
	for _, tbl := range []string{"blobs", "versions", "generations", "changes", "committed", "requests", "applied", "guards",
		"leaves", "equivocations", "expiries", "pruned", "evicted", "parked", "local_status", "peers", "sync", "peer_labels", "invites", "rollouts", "meta"} {
		var n int
		if err := s.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?`, tbl).Scan(&n); err != nil || n != 1 {
			t.Errorf("table %s missing", tbl)
		}
	}
	for _, k := range []string{metaSchema, metaMinReader, metaEpoch, metaApplied, metaSelf} {
		if _, ok, _ := s.Meta(k); !ok {
			t.Errorf("meta %s missing", k)
		}
	}
}

func TestForwardMigrationSnapshotsFirst(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = v1Only()
	s := e.open()
	fill(t, e, s, "a", "b")
	want := snapshotState(t, s)
	s.Close()

	e.opts.Migrations = compatMigrations()
	var hook Snapshot
	calls := 0
	e.opts.BeforeMigrate = func(sn Snapshot) error {
		calls++
		hook = sn
		// The schema has not moved yet.
		return nil
	}
	s = e.open()
	defer s.Close()
	if calls != 1 || hook.From != 1 || hook.To != 2 || hook.Applied == 0 {
		t.Fatalf("hook %+v calls %d", hook, calls)
	}
	if v, _ := s.SchemaVersion(); v != 2 {
		t.Fatalf("schema %d", v)
	}
	if mr, _ := s.MinReader(); mr != 0 {
		t.Fatalf("min_reader %d", mr)
	}
	if got := snapshotState(t, s); got != want {
		t.Fatal("data changed by migration")
	}
	all, _ := s.Snapshots()
	if len(all) != 1 || all[0].From != 1 || all[0].To != 2 {
		t.Fatalf("%+v", all)
	}
	// An up-to-date database runs nothing and snapshots nothing.
	s.Close()
	calls = 0
	e.open().Close()
	if calls != 0 {
		t.Fatal("migration hook ran again")
	}
}

func TestHookErrorStopsBeforeMigrating(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = v1Only()
	e.open().Close()
	e.opts.Migrations = compatMigrations()
	e.opts.BeforeMigrate = func(Snapshot) error { return errors.New("not durable") }
	if _, err := e.openErr(); err == nil {
		t.Fatal("started anyway")
	}
	e.opts.BeforeMigrate = nil
	e.opts.Migrations = v1Only()
	s := e.open() // the database is still schema 1
	defer s.Close()
	if v, _ := s.SchemaVersion(); v != 1 {
		t.Fatalf("schema %d", v)
	}
}

func TestFailedMigrationRollsBack(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = v1Only()
	s := e.open()
	fill(t, e, s, "a")
	s.Close()
	bad := append(v1Only(), Migration{Version: 2, Name: "bad", Up: func(tx *sql.Tx) error {
		if _, err := tx.Exec(`ALTER TABLE generations ADD COLUMN half TEXT`); err != nil {
			return err
		}
		_, err := tx.Exec(`SELECT nonsense FROM nowhere`)
		return err
	}})
	e.opts.Migrations = bad
	if _, err := e.openErr(); err == nil {
		t.Fatal("bad migration succeeded")
	}
	// Nothing of it persisted: schema 1, and the half-applied column is gone.
	e.opts.Migrations = v1Only()
	s = e.open()
	if v, _ := s.SchemaVersion(); v != 1 {
		t.Fatalf("schema %d", v)
	}
	if _, err := s.db.Exec(`SELECT half FROM generations`); err == nil {
		t.Fatal("partial migration persisted")
	}
	s.Close()
	e.opts.Migrations = compatMigrations()
	s = e.open()
	defer s.Close()
	if v, _ := s.SchemaVersion(); v != 2 {
		t.Fatalf("retry: schema %d", v)
	}
}

func TestCrashAroundMigrationIsRetried(t *testing.T) {
	for _, point := range []string{PointMigrateBefore, PointMigrateAfterSnapshot} {
		e := newEnv(t)
		e.opts.Migrations = v1Only()
		s := e.open()
		fill(t, e, s, "a")
		s.Close()
		e.opts.Migrations = compatMigrations()
		a := &arm{point: point, on: true}
		e.opts.Faults = a.faults()
		if _, err := e.openErr(); !errors.Is(err, ErrBroken) {
			t.Fatalf("%s: %v", point, err)
		}
		e.opts.Faults = nil
		s = e.open()
		if v, _ := s.SchemaVersion(); v != 2 {
			t.Fatalf("%s: schema %d", point, v)
		}
		s.Close()
	}
}

func TestMinReaderGuard(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = breakingMigrations()
	s := e.open()
	if mr, _ := s.MinReader(); mr != 2 {
		t.Fatalf("min_reader %d", mr)
	}
	s.Close()
	// An older binary (schema 1) must not open it.
	e.opts.Migrations = v1Only()
	if _, err := e.openErr(); !errors.Is(err, ErrTooNew) {
		t.Fatalf("want ErrTooNew, got %v", err)
	}
	// A binary at schema 2 or newer opens it.
	e.opts.Migrations = breakingMigrations()
	e.open().Close()
}

func TestOlderBinaryWritesAfterCompatibleMigration(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = compatMigrations()
	s := e.open()
	fill(t, e, s, "a")
	s.Close()
	// The older binary (schema 1 only) opens the migrated database, since
	// min_reader is 0, and writes safely: generations, versions, outcomes.
	e.opts.Migrations = v1Only()
	old := e.open()
	if v, _ := old.SchemaVersion(); v != 2 {
		t.Fatalf("the older binary must not touch the schema: %d", v)
	}
	fill(t, e, old, "b", "c")
	if _, err := old.Snapshot(); err != nil {
		t.Fatal(err)
	}
	want := snapshotState(t, old)
	old.Close()
	// The newer binary sees everything the older one wrote.
	e.opts.Migrations = compatMigrations()
	s = e.open()
	defer s.Close()
	if got := snapshotState(t, s); got != want {
		t.Fatal("state differs")
	}
	if cs, _ := s.ListCommitted(); len(cs) != 3 {
		t.Fatalf("%d committed", len(cs))
	}
}

// Rolling back a breaking migration is restoring the snapshot taken before it
// with the older binary; the journal, written partly by the newer binary,
// replays on the older schema.
func TestRollbackOfBreakingMigrationByRestore(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = v1Only()
	s := e.open()
	fill(t, e, s, "a")
	s.Close()

	e.opts.Migrations = breakingMigrations()
	var pre Snapshot
	e.opts.BeforeMigrate = func(sn Snapshot) error { pre = sn; return nil }
	s = e.open()
	fill(t, e, s, "b", "c") // the new binary writes entries the old one must replay
	want := snapshotState(t, s)
	s.Close()
	e.opts.BeforeMigrate = nil

	e.opts.Migrations = v1Only()
	if _, err := e.openErr(); !errors.Is(err, ErrTooNew) {
		t.Fatal("older binary opened the migrated database")
	}
	e.opts.Restore = pre.ID
	s = e.open()
	defer s.Close()
	if v, _ := s.SchemaVersion(); v != 1 {
		t.Fatalf("schema %d after rollback", v)
	}
	if mr, _ := s.MinReader(); mr != 0 {
		t.Fatalf("min_reader %d after rollback", mr)
	}
	if got := snapshotState(t, s); got != want {
		t.Fatalf("committed state not preserved by rollback:\n%s\n%s", want, got)
	}
}

func TestMigrationListValidation(t *testing.T) {
	e := newEnv(t)
	for name, ms := range map[string][]Migration{
		"gap":        {Migrations[0], {Version: 3, Up: Migrations[0].Up}},
		"min reader": {Migrations[0], {Version: 2, MinReader: 3, Up: Migrations[0].Up}},
		"empty":      {},
	} {
		e.opts.Migrations = ms
		if len(ms) == 0 {
			e.opts.Migrations = []Migration{}
		}
		if _, err := Open(e.dir, e.opts); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// a migration ends "just restored".
func TestMigrationClearsRestoredMarker(t *testing.T) {
	e := newEnv(t)
	e.opts.Migrations = v1Only()
	s := e.open()
	fill(t, e, s, "a")
	snap, _ := s.Snapshot()
	s.Close()
	e.opts.Restore = snap.ID
	s = e.open()
	if v, _, _ := s.Meta(metaRestored); v != snap.ID {
		t.Fatal("not restored")
	}
	s.Close()
	e.opts.Migrations = compatMigrations()
	s = e.open() // migrates; the same variable is still set
	defer s.Close()
	if _, ok, _ := s.Meta(metaRestored); ok {
		t.Fatal("migration left meta.restored set")
	}
}
