package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// UpgradeCopy exports the database (or a retained snapshot) and the journal
// at one store boundary. The receiver can replay and migrate an isolated copy.
func (s *Store) UpgradeCopy(path, snapshot string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	for _, dst := range []string{path, path + ".journal"} {
		if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if snapshot == "" {
		if _, err := s.db.Exec("VACUUM INTO ?", path); err != nil {
			return err
		}
	} else {
		sn, err := s.findSnapshot(snapshot)
		if err != nil {
			return err
		}
		if err := copyFileSync(sn.Path, path); err != nil {
			return err
		}
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return err
	}
	if err := syncFile(path); err != nil {
		return err
	}
	return copyFileSync(journalPath(s.dir), path+".journal")
}

// JournalInfo says which journal format a binary writes and which entry
// types it reads and writes.
type JournalInfo struct {
	Format uint32   `json:"format"`
	Types  []uint16 `json:"types"`
}

// CurrentJournal describes this binary.
func CurrentJournal() JournalInfo {
	return JournalInfo{Format: journalFormat, Types: []uint16{TypeMutation}}
}

// CheckJournalCompat refuses a binary that would write a journal format or
// entry type the previous binary cannot read, because rollback during the
// probation of a self-update must still replay it (journal-incompatible).
func CheckJournalCompat(previous JournalInfo) error {
	cur := CurrentJournal()
	if cur.Format > previous.Format {
		return fmt.Errorf("%w: this binary writes journal format %d, the previous reads up to %d", ErrJournalIncompatible, cur.Format, previous.Format)
	}
	for _, t := range cur.Types {
		if !slices.Contains(previous.Types, t) {
			return fmt.Errorf("%w: entry type %d is unknown to the previous binary", ErrJournalIncompatible, t)
		}
	}
	return nil
}

// CheckUpgrade dry-runs migrations and journal replay in a disposable
// directory. The supplied files are opened read-only.
func CheckUpgrade(path, journal string, readonly bool, migrations []Migration) error {
	meta, err := peekDB(path, metaSelf, metaSchema, metaApplied)
	if err != nil {
		return err
	}
	if meta[metaSelf] == "" {
		return errors.New("upgrade check requires a Warren database")
	}
	dir, err := os.MkdirTemp("", "warren-check-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := copyFileSync(path, filepath.Join(dir, "warren.db")); err != nil {
		return err
	}
	if journal != "" {
		if err := copyFileSync(journal, journalPath(dir)); err != nil {
			return err
		}
	} else {
		// VACUUM INTO copies the applied cursor. A check without a journal
		// simulates a fully compacted journal at that cursor.
		if applied, err := strconv.ParseUint(meta[metaApplied], 10, 64); err != nil {
			return err
		} else if err := createJournal(journalPath(dir), jheader{First: applied + 1}); err != nil {
			return err
		}
	}
	opts := Options{Self: meta[metaSelf], Migrations: migrations}
	if readonly {
		opts.Schema, err = strconv.Atoi(meta[metaSchema])
		if err != nil || opts.Schema <= 0 {
			return errors.New("invalid rollback schema")
		}
	}
	db, err := Open(dir, opts)
	if err != nil {
		return fmt.Errorf("upgrade check: %w", err)
	}
	return db.Close()
}

func (s *Store) OpenGuard() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return false, err
	}
	var open bool
	err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM guards
		WHERE state NOT IN ('promoted','confirmed','rolled-back','failed','aborted'))`).Scan(&open)
	return open, err
}

// SyncPins makes the removal of a pin durable before the supervisor forgets
// the attempt that could otherwise remove it again.
func (s *Store) SyncPins() error { return fsutil.SyncDir(s.snapDir()) }

func applyCoreGuard(tx *sql.Tx, value string, generation uint64) error {
	if value == "" {
		_, err := tx.Exec(`DELETE FROM guards WHERE kind='self-update'`)
		return err
	}
	var row struct {
		Digest, Principal, State string
		PreGen                   uint64
	}
	if err := json.Unmarshal([]byte(value), &row); err != nil {
		return err
	}
	if generation == 0 {
		res, err := tx.Exec(`UPDATE guards SET state=? WHERE kind='self-update' AND attempt=?`, row.State, row.Digest)
		if err != nil {
			return err
		}
		if changed, err := res.RowsAffected(); err != nil || changed > 0 {
			return err
		}
	}
	if _, err := tx.Exec(`DELETE FROM guards WHERE kind='self-update'`); err != nil {
		return err
	}
	_, err := tx.Exec(`INSERT INTO guards(kind,principal,attempt,prev_gen,new_gen,state) VALUES('self-update',?,?,?,?,?)`,
		row.Principal, row.Digest, row.PreGen, generation, row.State)
	return err
}
