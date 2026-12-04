package store

import (
	"context"
	"database/sql"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// A row and its blob are two tables. Reading them with two separate queries
// lets a write land in between: it replaces the row and frees the blob the
// row named, so the second read fails with ErrNotFound for an object that
// exists. The methods here read a row (or rows) together with the blobs they
// name in one read transaction. The contract is a consistent snapshot: the
// blob returned for a row is exactly the version that row named when it was
// read, never one of another version, and a row whose blob is missing from
// the snapshot is an error, not ErrNotFound. ErrNotFound means only that no
// such row exists. Use these wherever a row is read to read its version; use
// Blob only for a digest that is not taken from a row.

// StoredVersion is a stored row with its version.
type StoredVersion struct {
	*Stored
	Version *object.Version
}

// CommittedVersion is a committed row with its version.
type CommittedVersion struct {
	*Committed
	Version *object.Version
}

// readSnapshot runs fn in one read-only transaction.
func (s *Store) readSnapshot(fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	return fn(tx)
}

// VersionBlob returns the stored version of (key, signer) with its blob.
func (s *Store) VersionBlob(key, signer string) (*Stored, *object.Version, error) {
	var st *Stored
	var v *object.Version
	err := s.readSnapshot(func(tx *sql.Tx) error {
		var err error
		st, err = scanStored(tx.QueryRow(`SELECT `+storedCols+` FROM versions WHERE key=? AND signer=?`, key, signer))
		if err != nil {
			return notFound(err)
		}
		return s.afterRow(func() error { v, err = blobOf(tx, st.Digest); return missingBlob(err) })
	})
	if err != nil {
		return nil, nil, err
	}
	return st, v, nil
}

// CommittedBlob returns the committed row of key (a tombstone included) with
// its blob.
func (s *Store) CommittedBlob(key string) (*Committed, *object.Version, error) {
	var c Committed
	var v *object.Version
	err := s.readSnapshot(func(tx *sql.Tx) error {
		if err := tx.QueryRow(`SELECT key,digest,gen FROM committed WHERE key=?`, key).Scan(&c.Key, &c.Digest, &c.Gen); err != nil {
			return notFound(err)
		}
		return s.afterRow(func() (err error) { v, err = blobOf(tx, c.Digest); return missingBlob(err) })
	})
	if err != nil {
		return nil, nil, err
	}
	return &c, v, nil
}

// ListCommittedBlobs lists all committed rows by key, each with its blob.
func (s *Store) ListCommittedBlobs() ([]CommittedVersion, error) {
	var out []CommittedVersion
	err := s.readSnapshot(func(tx *sql.Tx) error {
		rs, err := tx.Query(`SELECT key,digest,gen FROM committed ORDER BY key`)
		if err != nil {
			return err
		}
		var rows []*Committed
		for rs.Next() {
			var c Committed
			if err := rs.Scan(&c.Key, &c.Digest, &c.Gen); err != nil {
				rs.Close()
				return err
			}
			rows = append(rows, &c)
		}
		if err := rs.Err(); err != nil {
			rs.Close()
			return err
		}
		rs.Close()
		return s.afterRow(func() error {
			for _, c := range rows {
				v, err := blobOf(tx, c.Digest)
				if err != nil {
					return missingBlob(err)
				}
				out = append(out, CommittedVersion{c, v})
			}
			return nil
		})
	})
	return out, err
}

// BySignerBlobs lists a signer's stored versions, each with its blob.
func (s *Store) BySignerBlobs(signer string) ([]StoredVersion, error) {
	return s.storedBlobs(`SELECT `+storedCols+` FROM versions WHERE signer=? ORDER BY key`, signer)
}

// SinceBlobs lists versions with rev greater than after, in rev order, each
// with its blob.
func (s *Store) SinceBlobs(after int64, limit int) ([]StoredVersion, error) {
	return s.storedBlobs(`SELECT `+storedCols+` FROM versions WHERE rev>? ORDER BY rev LIMIT ?`, after, limit)
}

func (s *Store) storedBlobs(q string, args ...any) ([]StoredVersion, error) {
	var out []StoredVersion
	err := s.readSnapshot(func(tx *sql.Tx) error {
		rows, err := queryStored(tx, q, args...)
		if err != nil {
			return err
		}
		return s.afterRow(func() error {
			for _, st := range rows {
				v, err := blobOf(tx, st.Digest)
				if err != nil {
					return missingBlob(err)
				}
				out = append(out, StoredVersion{st, v})
			}
			return nil
		})
	})
	return out, err
}

// missingBlob turns a blob absent from a snapshot that holds its row into
// an error that is not ErrNotFound: the row exists.
func missingBlob(err error) error {
	if err == ErrNotFound {
		return errBlobMissing
	}
	return err
}

// afterRow runs the blob reads of a snapshot; the hook lets a test write
// between the row read and the blob read.
func (s *Store) afterRow(fn func() error) error {
	if s.betweenReads != nil {
		s.betweenReads()
	}
	return fn()
}
