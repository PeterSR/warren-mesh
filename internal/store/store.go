package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"

	_ "modernc.org/sqlite" // the cgo-free SQLite driver
)

// Options configure Open.
type Options struct {
	// Self is this node's key fingerprint. It is pinned in the database at
	// creation; opening a database of another key is refused.
	Self string
	// Now is the wall clock (time.Now when nil).
	Now func() time.Time
	// Limits override DefaultLimits when non-nil.
	Limits *Limits
	// Faults injects crashes in tests.
	Faults *Faults
	// Migrations override the package's Migrations (tests simulate older and
	// newer binaries with them).
	Migrations []Migration
	// Schema pins a manually restored schema through subsequent starts.
	Schema int
	// Restore is the value of WARREN_RESTORE: a snapshot id, file name or
	// path. The restore is skipped when meta.restored already names it.
	Restore        string
	RestoreAttempt string
	// BeforeMigrate is called with the snapshot taken before pending
	// migrations run, so the caller can record `migration-may-have-run`
	// durably. An error stops the start before any migration.
	BeforeMigrate func(Snapshot) error
	// Takeover snapshots an existing database even with no pending migration.
	Takeover bool
	// SeqBlock is the size of the seq blocks reserved in the journal
	// (default 1000).
	SeqBlock uint64
	// KeepSnapshots is how many unpinned snapshots to keep (default 3).
	KeepSnapshots int
	// JournalMax is the journal size that makes Maintain compact (default
	// 64 MiB).
	JournalMax int64
}

func (o *Options) defaults() {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Limits == nil {
		l := DefaultLimits()
		o.Limits = &l
	}
	if o.Migrations == nil {
		o.Migrations = Migrations
	}
	if o.SeqBlock == 0 {
		o.SeqBlock = 1000
	}
	if o.KeepSnapshots == 0 {
		o.KeepSnapshots = 3
	}
	if o.JournalMax == 0 {
		o.JournalMax = 64 << 20
	}
}

// Store is a node's durable state.
type Store struct {
	dir  string
	opts Options
	lock *os.File

	mu sync.Mutex
	db *countedDB

	// queries backs Queries (counted.go).
	queries atomic.Uint64

	// committedStmt is Committed's query, prepared once: the engine reads a
	// committed row (its policy) on every stream open and peer request,
	// and parsing the SQL each time was half the cost of that read.
	committedStmt *sql.Stmt

	// betweenReads is a test hook run between the row read and the blob
	// reads of a snapshot read (blobread.go).
	betweenReads func()
	j            *journal
	closed       bool
	broken       error

	applied       uint64
	seqNext       uint64
	seqReserved   uint64
	floor         hlc.Time
	requestSchema bool
	supersededAt  bool   // the requests table has superseded_at (schema 4)
	restoring     string // snapshot id while a restore is being finished
}

// Dir is the state directory.
func (s *Store) Dir() string { return s.dir }

func (s *Store) dbPath() string { return filepath.Join(s.dir, "warren.db") }

// Open opens (creating, migrating, recovering or restoring as needed) the
// store in dir, which is `<state>/<mesh>`. It takes an exclusive lock on the
// directory.
func Open(dir string, opts Options) (*Store, error) {
	opts.defaults()
	if opts.Self == "" {
		return nil, errors.New("store: Options.Self is required")
	}
	if err := checkMigrations(opts.Migrations); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	// An install made before the mode was enforced has a wider directory.
	// The directory is the mesh's own state directory (state/<mesh>), which
	// Warren creates and fills with its secrets (node key, database), so 0700
	// is right for all of it. The files are another matter: the store
	// tightens only its own, below, and leaves the rest to their owners.
	if err := fsutil.TightenDir(dir); err != nil {
		return nil, err
	}
	if opts.Schema != 0 {
		found := false
		for i, m := range opts.Migrations {
			if m.Version == opts.Schema {
				opts.Migrations, found = opts.Migrations[:i+1], true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("store: unsupported rollback schema %d", opts.Schema)
		}
	}
	lock, err := fsutil.TryLockFile(filepath.Join(dir, "store.lock"))
	if err != nil {
		if errors.Is(err, fsutil.ErrLocked) {
			return nil, ErrLocked
		}
		return nil, err
	}
	s := &Store{dir: dir, opts: opts, lock: lock}
	s.cleanSnapshotTemps()
	if err := s.open(); err != nil {
		s.teardown()
		return nil, err
	}
	// The database holds secret ciphertexts and the object store. SQLite
	// gives its -wal and -shm the mode of the database, so these are 0600
	// from the start on a new store; this repairs one made with the umask's.
	if err := fsutil.TightenNamed(dir, storeFiles...); err != nil {
		s.teardown()
		return nil, err
	}
	// Snapshots are copies of the database: the same goes for them. A store
	// that never took one has no snapshot directory yet.
	if err := fsutil.TightenDir(s.snapDir()); err == nil {
		err = fsutil.TightenFiles(s.snapDir())
		if err != nil {
			s.teardown()
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		s.teardown()
		return nil, err
	}
	return s, nil
}

// storeFiles are the files the store itself keeps in its directory: the
// database with SQLite's -wal and -shm, the journal and the file its
// compaction writes, and the lock.
var storeFiles = []string{"warren.db", "warren.db-wal", "warren.db-shm", "journal.log", "journal.log.compact", "store.lock"}

func (s *Store) open() error {
	if s.opts.Restore != "" {
		if err := s.restoreFile(s.opts.Restore); err != nil {
			return err
		}
	}
	db, err := openDB(s.dbPath())
	if err != nil {
		return err
	}
	s.db = &countedDB{DB: db, n: &s.queries}
	if err := s.initDB(); err != nil {
		return err
	}
	if s.committedStmt, err = s.db.Prepare(committedQuery); err != nil {
		return err
	}
	newest := s.opts.Migrations[len(s.opts.Migrations)-1].Version
	s.requestSchema, s.supersededAt = newest >= 3, newest >= 4
	if err := s.sweepAppliedMeta(); err != nil {
		return err
	}
	return s.recover()
}

func openDB(path string) (*sql.DB, error) {
	// Create the file private before SQLite does: it creates the -wal and
	// -shm with the database's mode.
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	f.Close()
	dsn := mainDSN(path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// initDB creates the schema in a new database or checks and migrates an old
// one.
func (s *Store) initDB() error {
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name='meta'`).Scan(&n); err != nil {
		return err
	}
	ver := 0
	if n > 0 {
		v, err := getMetaInt(s.db, metaSchema)
		if err != nil {
			return err
		}
		ver = int(v)
	}
	if ver > 0 {
		if self, ok, err := getMeta(s.db, metaSelf); err != nil {
			return err
		} else if ok && self != s.opts.Self {
			return ErrWrongNode
		}
		mr, err := getMetaInt(s.db, metaMinReader)
		if err != nil {
			return err
		}
		if int(mr) > s.opts.Migrations[len(s.opts.Migrations)-1].Version {
			return fmt.Errorf("%w: schema %d, min_reader %d, this binary writes schema %d",
				ErrTooNew, ver, mr, s.opts.Migrations[len(s.opts.Migrations)-1].Version)
		}
	}
	target := s.opts.Migrations[len(s.opts.Migrations)-1].Version
	if ver > 0 && (ver < target || s.opts.Takeover) {
		// An existing database moves forward: snapshot first, so rolling
		// back is restoring it.
		if err := s.opts.Faults.at(PointMigrateBefore); err != nil {
			return err
		}
		snap, err := s.snapshotLocked(ver, target)
		if err != nil {
			return fmt.Errorf("store: pre-migration snapshot: %w", err)
		}
		if err := s.opts.Faults.at(PointMigrateAfterSnapshot); err != nil {
			return err
		}
		if s.opts.BeforeMigrate != nil {
			if err := s.opts.BeforeMigrate(snap); err != nil {
				return fmt.Errorf("store: before migrate: %w", err)
			}
		}
	}
	if ver == 0 && s.opts.Takeover {
		return errors.New("store: takeover requires an existing database")
	}
	for _, m := range s.opts.Migrations {
		if m.Version <= ver {
			continue
		}
		if err := s.runMigration(m); err != nil {
			return fmt.Errorf("store: migration %d (%s): %w", m.Version, m.Name, err)
		}
	}
	// Finish creation (also after a crash that left a schema without meta).
	if _, ok, err := getMeta(s.db, metaSelf); err != nil {
		return err
	} else if !ok {
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		for k, v := range map[string]string{
			metaSelf: s.opts.Self, metaEpoch: randHex(8), metaApplied: "0",
			metaSeqReserved: "0", metaRev: "0",
		} {
			if err := setMeta(tx, k, v); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) runMigration(m Migration) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	if err := m.Up(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := setMetaInt(tx, metaSchema, int64(m.Version)); err != nil {
		_ = tx.Rollback()
		return err
	}
	// A migrated database is no longer "just restored": a later rollback to
	// the same snapshot must run again.
	if _, err := tx.Exec(`DELETE FROM meta WHERE k=?`, metaRestored); err != nil {
		_ = tx.Rollback()
		return err
	}
	mr, err := getMetaInt(tx, metaMinReader)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	if int64(m.MinReader) > mr {
		mr = int64(m.MinReader)
	}
	if err := setMetaInt(tx, metaMinReader, mr); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// recover scans the journal, truncates a torn tail, and replays everything
// the database has not applied.
func (s *Store) recover() error {
	path := journalPath(s.dir)
	os.Remove(path + ".compact") // left by a crash before the rename
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if err := createJournal(path, jheader{First: 1}); err != nil {
			return err
		}
		data, err = os.ReadFile(path)
	}
	if err != nil {
		return err
	}
	scan, err := scanJournal(data)
	if err != nil {
		return err
	}
	applied, err := getMetaInt(s.db, metaApplied)
	if err != nil {
		return err
	}
	last := scan.LastNum()
	if scan.Torn {
		claimed := uint64(applied)
		if sa := s.maxSnapshotApplied(); sa > claimed {
			claimed = sa
		}
		if claimed > last {
			return fmt.Errorf("%w: databases claim entry %d, journal ends at %d", ErrJournalBehindDB, claimed, last)
		}
	}
	if uint64(applied) > last {
		return fmt.Errorf("%w: database applied entry %d, journal ends at %d", ErrJournalBehindDB, applied, last)
	}
	if uint64(applied)+1 < scan.Header.First {
		return fmt.Errorf("%w: database applied %d, journal starts at %d", ErrJournalGap, applied, scan.Header.First)
	}
	j, err := openJournal(path, scan, s.opts.Faults)
	if err != nil {
		return err
	}
	s.j = j

	if s.restoring != "" {
		if err := s.run(func(tx *sql.Tx) error { return setMeta(tx, metaEpoch, randHex(8)) }); err != nil {
			return err
		}
	}
	for _, e := range scan.Entries {
		if e.Num <= uint64(applied) {
			continue
		}
		var m Mutation
		if err := unmarshalMutation(e.Payload, &m); err != nil {
			return fmt.Errorf("store: entry %d: %w", e.Num, err)
		}
		isLast := e.Num == last
		err := s.run(func(tx *sql.Tx) error {
			if _, err := s.applyTx(tx, e.Num, &m); err != nil {
				return err
			}
			if isLast && s.restoring != "" {
				if err := s.markRestored(tx); err != nil {
					return err
				}
			}
			return s.opts.Faults.at(PointReplayBeforeCommit)
		})
		if err != nil {
			return fmt.Errorf("store: replay entry %d: %w", e.Num, err)
		}
		if err := s.opts.Faults.at(PointReplayAfterCommit); err != nil {
			return err
		}
	}
	if s.restoring != "" && last <= uint64(applied) {
		if err := s.opts.Faults.at(PointRestoreBeforeFinish); err != nil {
			return err
		}
		if err := s.run(func(tx *sql.Tx) error { return s.markRestored(tx) }); err != nil {
			return err
		}
	}
	s.restoring = ""

	ap, err := getMetaInt(s.db, metaApplied)
	if err != nil {
		return err
	}
	s.applied = uint64(ap)
	if err := s.loadCounters(scan.Header); err != nil {
		return err
	}
	return nil
}

// RestoredAttemptMeta is the durable acknowledgement of a specific managed restore.
const RestoredAttemptMeta = "supervisor/restore-attempt"

func (s *Store) markRestored(tx *sql.Tx) error {
	if s.opts.RestoreAttempt != "" {
		if err := setMeta(tx, RestoredAttemptMeta, s.opts.RestoreAttempt); err != nil {
			return err
		}
	}
	return setMeta(tx, metaRestored, s.restoring)
}

// loadCounters reads the seq block and HLC floor, never below what the
// journal header folded from compacted entries.
func (s *Store) loadCounters(h jheader) error {
	r, err := getMetaInt(s.db, metaSeqReserved)
	if err != nil {
		return err
	}
	s.seqReserved = uint64(r)
	if h.SeqBlock > s.seqReserved {
		s.seqReserved = h.SeqBlock
	}
	s.seqNext = s.seqReserved + 1
	v, ok, err := getMeta(s.db, metaFloor)
	if err != nil {
		return err
	}
	if ok {
		if s.floor, err = hlc.Parse(v); err != nil {
			return err
		}
	}
	if s.floor.IsZero() && (h.FloorWall != 0 || h.FloorCtr != 0) {
		s.floor = hlc.Time{Wall: h.FloorWall, Counter: h.FloorCtr}
	}
	return nil
}

// run executes f in a transaction, committing on success.
func (s *Store) run(f func(tx *sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *Store) fail(err error) error {
	if s.broken == nil {
		s.broken = err
	}
	return err
}

func (s *Store) usable() error {
	if s.closed {
		return ErrClosed
	}
	if s.broken != nil {
		return fmt.Errorf("%w: %v", ErrBroken, s.broken)
	}
	return nil
}

func (s *Store) teardown() {
	if s.j != nil {
		s.j.close()
	}
	if s.committedStmt != nil {
		s.committedStmt.Close()
	}
	if s.db != nil {
		s.db.Close()
	}
	if s.lock != nil {
		s.lock.Close()
	}
}

// Close releases the store. After a crash (injected or real) it only closes
// handles: recovery is the next Open's job.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.teardown()
	return nil
}

// Commit is the one mutation path: it validates m, appends it to the
// journal and fsyncs (the commit point), then applies it to the database in
// one transaction. An error before the journal append leaves no trace. An
// error after it is fatal: the store is broken and the process must exit;
// the next Open replays the entry.
func (s *Store) Commit(m *Mutation) (*Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitLocked(m)
}

func (s *Store) commitLocked(m *Mutation) (*Result, error) {
	if err := s.usable(); err != nil {
		return nil, err
	}
	err := s.prepare(m)
	if err != nil {
		return nil, err
	}
	if m.DeleteAppliedBy != "" && s.j.format != journalFormat {
		if err := s.j.compactTo(0, journalFormat); err != nil {
			return nil, s.fail(err)
		}
	}
	payload, err := marshalMutation(m)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadMutation, err)
	}
	if len(payload) > maxEntryLen {
		return nil, fmt.Errorf("%w: entry of %d bytes, at most %d", ErrBadMutation, len(payload), maxEntryLen)
	}
	num, err := s.j.append(TypeMutation, payload)
	if err != nil {
		return nil, s.fail(err)
	}
	var stored []bool
	err = s.runCommit(func(tx *sql.Tx) (e error) {
		stored, e = s.applyTx(tx, num, m)
		return e
	})
	if err != nil {
		return nil, s.fail(fmt.Errorf("%w: entry %d is journaled but not applied: %w", ErrBroken, num, err))
	}
	s.applied = num
	if m.SeqBlock > s.seqReserved {
		s.seqReserved = m.SeqBlock
	}
	for _, p := range m.Versions {
		if v, err := object.ParseStored(p.Envelope); err == nil && v.Signer == s.opts.Self {
			if v.Seq > s.seqReserved {
				s.seqReserved = v.Seq
			}
			if v.Seq >= s.seqNext {
				s.seqNext = v.Seq + 1
			}
		}
	}
	if m.HLCFloor != nil {
		s.floor = *m.HLCFloor
	}
	return &Result{Entry: num, Gen: m.Gen, Stored: stored}, nil
}

// runCommit is run with the fault points around the SQLite commit.
func (s *Store) runCommit(f func(tx *sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := s.opts.Faults.at(PointDBBeforeCommit); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return s.opts.Faults.at(PointDBAfterCommit)
}

// NextSeq hands out the next value of the node-wide seq counter, which also
// numbers Status versions. Blocks of Options.SeqBlock are reserved in the
// journal first, so a crash never reuses a seq.
func (s *Store) NextSeq() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return 0, err
	}
	if s.seqNext > s.seqReserved {
		if err := s.reserveLocked(s.seqNext); err != nil {
			return 0, err
		}
	}
	if s.seqNext > object.MaxSeq {
		return 0, ErrSeqExhausted
	}
	n := s.seqNext
	s.seqNext++
	return n, nil
}

// reserveLocked journals a seq block that covers at least upTo.
func (s *Store) reserveLocked(upTo uint64) error {
	if upTo > object.MaxSeq {
		return ErrSeqExhausted
	}
	bound := upTo + s.opts.SeqBlock - 1
	if bound > object.MaxSeq {
		bound = object.MaxSeq
	}
	_, err := s.commitLocked(&Mutation{SeqBlock: bound})
	return err
}

// RaiseSeq makes the counter hand out only values above n, journaled. It is
// used when a version signed by this node's own key turns up that it has no
// record of.
func (s *Store) RaiseSeq(n uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	if n >= object.MaxSeq {
		return ErrSeqExhausted
	}
	if n+1 > s.seqReserved {
		if err := s.reserveLocked(n + 1); err != nil {
			return err
		}
	}
	if s.seqNext <= n {
		s.seqNext = n + 1
	}
	return nil
}

// SeqReserved is the highest seq the journal allows to be handed out.
func (s *Store) SeqReserved() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seqReserved
}

// HLCFloor is the journaled HLC floor: the clock must read at least this.
func (s *Store) HLCFloor() hlc.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.floor
}

// SetHLCFloor journals a new floor (a set, not a max: `warren node clock reset`
// journals a floor equal to wall time).
func (s *Store) SetHLCFloor(t hlc.Time) error {
	_, err := s.Commit(&Mutation{HLCFloor: &t})
	return err
}

// Applied is meta.journal_applied: the last journal entry in the database.
func (s *Store) Applied() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

// JournalSize is the journal file's size in bytes.
func (s *Store) JournalSize() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.j == nil {
		return 0
	}
	return s.j.size
}
