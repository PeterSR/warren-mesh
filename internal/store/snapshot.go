package store

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// Snapshot describes one retained snapshot file
// `snapshots/warren.db.<from>-<to>.<id>`: a copy of the database taken with
// VACUUM INTO, where from and to are the schema versions before and after the
// migration it guards (equal for a plain snapshot).
type Snapshot struct {
	ID      string
	Path    string
	From    int
	To      int
	Applied uint64 // meta.journal_applied inside it
	Pinned  bool
}

func (s *Store) snapDir() string { return filepath.Join(s.dir, "snapshots") }

const snapPrefix = "warren.db."

func parseSnapName(name string) (from, to int, id string, ok bool) {
	rest, ok := strings.CutPrefix(name, snapPrefix)
	if !ok {
		return
	}
	span, id, ok := strings.Cut(rest, ".")
	if !ok || id == "" {
		return 0, 0, "", false
	}
	a, b, ok := strings.Cut(span, "-")
	if !ok {
		return 0, 0, "", false
	}
	var err1, err2 error
	from, err1 = strconv.Atoi(a)
	to, err2 = strconv.Atoi(b)
	if err1 != nil || err2 != nil {
		return 0, 0, "", false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return 0, 0, "", false
		}
	}
	return from, to, id, true
}

// peekDB opens a database file read-only and returns the requested meta
// values.
func peekDB(path string, keys ...string) (map[string]string, error) {
	db, err := sql.Open("sqlite", peekDSN(path))
	if err != nil {
		return nil, err
	}
	defer db.Close()
	out := map[string]string{}
	for _, k := range keys {
		v, ok, err := getMeta(db, k)
		if err != nil {
			return nil, err
		}
		if ok {
			out[k] = v
		}
	}
	return out, nil
}

func (s *Store) describe(path string) (Snapshot, error) {
	from, to, id, ok := parseSnapName(filepath.Base(path))
	if !ok {
		return Snapshot{}, fmt.Errorf("store: %s is not a snapshot name", path)
	}
	sn := Snapshot{ID: id, Path: path, From: from, To: to}
	meta, err := peekDB(path, metaApplied)
	if err != nil {
		return sn, err
	}
	a, _ := strconv.ParseUint(meta[metaApplied], 10, 64)
	sn.Applied = a
	if _, err := os.Stat(path + ".pin"); err == nil {
		sn.Pinned = true
	}
	return sn, nil
}

// Snapshots lists the retained snapshots, oldest first.
func (s *Store) Snapshots() ([]Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotsLocked()
}

func (s *Store) snapshotsLocked() ([]Snapshot, error) {
	ents, err := os.ReadDir(s.snapDir())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Snapshot
	for _, e := range ents {
		if _, _, _, ok := parseSnapName(e.Name()); !ok {
			continue
		}
		sn, err := s.describe(filepath.Join(s.snapDir(), e.Name()))
		if err != nil {
			return nil, err
		}
		out = append(out, sn)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// maxSnapshotApplied is the highest journal entry any retained snapshot
// claims to have applied; errors count as zero (a broken snapshot claims
// nothing it can prove).
func (s *Store) maxSnapshotApplied() uint64 {
	var max uint64
	ents, _ := os.ReadDir(s.snapDir())
	for _, e := range ents {
		if _, _, _, ok := parseSnapName(e.Name()); !ok {
			continue
		}
		if sn, err := s.describe(filepath.Join(s.snapDir(), e.Name())); err == nil && sn.Applied > max {
			max = sn.Applied
		}
	}
	return max
}

// cleanSnapshotTemps removes `.tmp-<id>` files a crash left behind in the
// snapshot directory.
func (s *Store) cleanSnapshotTemps() {
	ents, _ := os.ReadDir(s.snapDir())
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			os.Remove(filepath.Join(s.snapDir(), e.Name()))
		}
	}
}

// Snapshot takes a plain snapshot of the database now.
func (s *Store) Snapshot() (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return Snapshot{}, err
	}
	v, err := getMetaInt(s.db, metaSchema)
	if err != nil {
		return Snapshot{}, err
	}
	return s.snapshotLocked(int(v), int(v))
}

// snapshotLocked writes VACUUM INTO a temp name, fsyncs, renames, syncs the
// directory, then drops unpinned snapshots beyond the newest KeepSnapshots.
func (s *Store) snapshotLocked(from, to int) (Snapshot, error) {
	dir := s.snapDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return Snapshot{}, err
	}
	id, err := s.nextSnapshotID()
	if err != nil {
		return Snapshot{}, err
	}
	tmp := filepath.Join(dir, ".tmp-"+id)
	final := filepath.Join(dir, fmt.Sprintf("%s%d-%d.%s", snapPrefix, from, to, id))
	if _, err := s.db.Exec(`VACUUM INTO ?`, tmp); err != nil {
		os.Remove(tmp)
		return Snapshot{}, err
	}
	// VACUUM INTO creates the file with the umask's mode.
	if err := os.Chmod(tmp, 0o600); err != nil {
		os.Remove(tmp)
		return Snapshot{}, err
	}
	if err := syncFile(tmp); err != nil {
		os.Remove(tmp)
		return Snapshot{}, err
	}
	if err := s.opts.Faults.at(PointSnapshotBeforeRename); err != nil {
		return Snapshot{}, s.fail(err)
	}
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		return Snapshot{}, err
	}
	if err := s.opts.Faults.at(PointSnapshotAfterRename); err != nil {
		return Snapshot{}, s.fail(err)
	}
	if err := fsutil.SyncDir(dir); err != nil {
		return Snapshot{}, err
	}
	sn, err := s.describe(final)
	if err != nil {
		return sn, err
	}
	if err := s.pruneSnapshots(); err != nil {
		return sn, err
	}
	return sn, nil
}

// nextSnapshotID returns the next snapshot id: a monotonic sequence, never the
// wall clock (which can step back), so id order is creation order. The
// sequence is the larger of meta.snapshot_seq and the highest id on disk, so
// an id is not reused after pruning or after a restore of an older database
// (meta.restored compares ids).
func (s *Store) nextSnapshotID() (string, error) {
	seq, err := getMetaInt(s.db, metaSnapSeq)
	if err != nil {
		return "", err
	}
	ents, _ := os.ReadDir(s.snapDir())
	for _, e := range ents {
		if _, _, id, ok := parseSnapName(e.Name()); ok {
			if n, err := strconv.ParseUint(id, 16, 64); err == nil && int64(n) > seq {
				seq = int64(n)
			}
		}
	}
	seq++
	if err := setMetaInt(s.db, metaSnapSeq, seq); err != nil {
		return "", err
	}
	return fmt.Sprintf("%016x", seq), nil
}

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (s *Store) pruneSnapshots() error {
	all, err := s.snapshotsLocked()
	if err != nil {
		return err
	}
	var unpinned []Snapshot
	for _, sn := range all {
		// The snapshot being restored is kept until the restore is done: a
		// crash repeats the restore from it.
		if !sn.Pinned && sn.ID != s.restoring {
			unpinned = append(unpinned, sn)
		}
	}
	for len(unpinned) > s.opts.KeepSnapshots {
		if err := os.Remove(unpinned[0].Path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		unpinned = unpinned[1:]
	}
	return nil
}

// Pin keeps a snapshot through pruning, for as long as a probation needs it.
func (s *Store) Pin(id string) error {
	return s.PinOwned(id, "")
}

// PinOwned records the manual rollback that owns this pin.
func (s *Store) PinOwned(id, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sn, err := s.findSnapshot(id)
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(sn.Path+".pin", []byte(owner), 0o600)
}

// Unpin lets a snapshot be pruned again.
func (s *Store) Unpin(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sn, err := s.findSnapshot(id)
	if err != nil {
		return err
	}
	if err := os.Remove(sn.Path + ".pin"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return s.pruneSnapshots()
}

func (s *Store) findSnapshot(id string) (Snapshot, error) {
	all, err := s.snapshotsLocked()
	if err != nil {
		return Snapshot{}, err
	}
	for _, sn := range all {
		if sn.ID == id {
			return sn, nil
		}
	}
	return Snapshot{}, ErrNotFound
}

// ---- journal compaction ----

// lowestApplied is the lowest journal_applied of the live database and all
// retained snapshots: entries at or below it are no longer needed.
func (s *Store) lowestApplied() (uint64, error) {
	low := s.applied
	all, err := s.snapshotsLocked()
	if err != nil {
		return 0, err
	}
	for _, sn := range all {
		if sn.Applied < low {
			low = sn.Applied
		}
	}
	return low, nil
}

// Compact rewrites the journal without entries every retained database has
// applied.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	return s.compactLocked()
}

// checkpointLocked folds the WAL into the database file and syncs it, so the
// journal_applied the compaction trusts is on disk and cannot be lost with an
// unflushed WAL. It fails unless the whole WAL was checkpointed.
func (s *Store) checkpointLocked() error {
	var busy, logFrames, done int
	if err := s.db.QueryRow(`PRAGMA wal_checkpoint(FULL)`).Scan(&busy, &logFrames, &done); err != nil {
		return err
	}
	if busy != 0 || logFrames != done {
		return fmt.Errorf("store: wal checkpoint incomplete (busy %d, log %d, checkpointed %d)", busy, logFrames, done)
	}
	return nil
}

func (s *Store) compactLocked() error {
	if err := s.checkpointLocked(); err != nil {
		return err
	}
	low, err := s.lowestApplied()
	if err != nil {
		return err
	}
	if err := s.j.compact(low); err != nil {
		return s.fail(err)
	}
	return nil
}

// Maintain is the periodic housekeeping: when the journal exceeds
// Options.JournalMax the oldest unpinned snapshot is dropped and the journal
// compacted.
func (s *Store) Maintain() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	s.cleanSnapshotTemps()
	if s.j.size <= s.opts.JournalMax {
		return nil
	}
	all, err := s.snapshotsLocked()
	if err != nil {
		return err
	}
	// Drop the oldest unpinned snapshot only if it is what holds the
	// compaction back: strictly the lowest applied of the live database and
	// every retained snapshot. When a pinned snapshot (or the live database)
	// sets the low mark, dropping an unpinned one frees nothing.
	var oldest *Snapshot
	for i := range all {
		if all[i].Pinned {
			continue
		}
		// The unpinned snapshot with the lowest applied (the oldest by id
		// among equals), which is the one that could hold the journal back.
		if oldest == nil || all[i].Applied < oldest.Applied {
			oldest = &all[i]
		}
	}
	if oldest != nil {
		holds := oldest.Applied < s.applied
		for _, sn := range all {
			if sn.ID != oldest.ID && sn.Applied <= oldest.Applied {
				holds = false
			}
		}
		if holds {
			if err := os.Remove(oldest.Path); err != nil {
				return err
			}
		}
	}
	return s.compactLocked()
}

// ---- restore ----

// refID is the snapshot id a restore reference names: the id itself, or the
// id inside a snapshot file name or path. "" when it cannot tell.
func refID(ref string) string {
	if _, _, id, ok := parseSnapName(filepath.Base(ref)); ok {
		return id
	}
	if ref != "" && strings.Trim(ref, "0123456789abcdef") == "" {
		return ref
	}
	return ""
}

// resolveSnapshot finds a snapshot by id, file name or path.
func (s *Store) resolveSnapshot(ref string) (path, id string, err error) {
	if st, e := os.Stat(ref); e == nil && !st.IsDir() {
		if _, _, id, ok := parseSnapName(filepath.Base(ref)); ok {
			return ref, id, nil
		}
		return "", "", fmt.Errorf("store: %s is not a snapshot file name", ref)
	}
	ents, _ := os.ReadDir(s.snapDir())
	for _, e := range ents {
		if _, _, sid, ok := parseSnapName(e.Name()); ok && (sid == ref || e.Name() == ref) {
			return filepath.Join(s.snapDir(), e.Name()), sid, nil
		}
	}
	return "", "", fmt.Errorf("%w: snapshot %q", ErrNotFound, ref)
}

// restoreFile is the first half of a restore, run before the database
// is opened: remove -wal and -shm, fsync the directory, copy the snapshot to
// a temp name, fsync, rename over the database, fsync the directory. A start
// whose Restore names meta.restored skips it. The second half (a new
// store_epoch, journal replay, meta.restored in the last replay transaction)
// is in recover. Every step can be crashed; a crash anywhere repeats the
// restore from the same snapshot, which is idempotent.
func (s *Store) restoreFile(ref string) error {
	// A stale WARREN_RESTORE can name a snapshot that has been pruned since:
	// the id comes from the name, and meta.restored is checked before the
	// file is looked up.
	if id := refID(ref); id != "" {
		if _, err := os.Stat(s.dbPath()); err == nil {
			m, err := peekDB(s.dbPath(), metaRestored, RestoredAttemptMeta)
			if err == nil && ((s.opts.RestoreAttempt == "" && m[metaRestored] == id) ||
				(s.opts.RestoreAttempt != "" && m[RestoredAttemptMeta] == s.opts.RestoreAttempt)) {
				return nil
			}
		}
	}
	path, id, err := s.resolveSnapshot(ref)
	if err != nil {
		return err
	}
	// Refuse a snapshot this binary cannot read or that is another node's.
	m, err := peekDB(path, metaSelf, metaMinReader, metaSchema)
	if err != nil {
		return fmt.Errorf("store: read snapshot: %w", err)
	}
	if m[metaSelf] != "" && m[metaSelf] != s.opts.Self {
		return ErrWrongNode
	}
	if mr, _ := strconv.Atoi(m[metaMinReader]); mr > s.opts.Migrations[len(s.opts.Migrations)-1].Version {
		return fmt.Errorf("%w: snapshot min_reader %d", ErrTooNew, mr)
	}
	// The journal must cover the snapshot before anything is touched: a
	// refused restore leaves the live database as it was.
	sa, _ := strconv.ParseUint(func() string {
		m, _ := peekDB(path, metaApplied)
		return m[metaApplied]
	}(), 10, 64)
	first, last := uint64(1), uint64(0)
	if data, err := os.ReadFile(journalPath(s.dir)); err == nil {
		scan, err := scanJournal(data)
		if err != nil {
			return err
		}
		first, last = scan.Header.First, scan.LastNum()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if sa+1 < first {
		return fmt.Errorf("%w: snapshot applied %d, journal starts at %d", ErrJournalGap, sa, first)
	}
	if sa > last {
		return fmt.Errorf("%w: snapshot applied %d, journal ends at %d", ErrJournalBehindDB, sa, last)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if err := os.Remove(s.dbPath() + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := fsutil.SyncDir(s.dir); err != nil {
		return err
	}
	if err := s.opts.Faults.at(PointRestoreAfterWalRemove); err != nil {
		return err
	}
	tmp := s.dbPath() + ".restore"
	if err := copyFileSync(path, tmp); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := s.opts.Faults.at(PointRestoreAfterCopy); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.dbPath()); err != nil {
		return err
	}
	if err := fsutil.SyncDir(s.dir); err != nil {
		return err
	}
	if err := s.opts.Faults.at(PointRestoreAfterRename); err != nil {
		return err
	}
	s.restoring = id
	return nil
}

func copyFileSync(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
