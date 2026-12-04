package store

import (
	"errors"
	"fmt"
)

var (
	// ErrNotFound: no such row.
	ErrNotFound = errors.New("store: not found")
	// errBlobMissing is a row whose blob is not in the same snapshot.
	errBlobMissing = errors.New("store: a row's blob is missing")
	// ErrBroken: a persistence step failed after the point of no return, or a
	// crash was injected. The process must exit; the next Open recovers.
	ErrBroken = errors.New("store: broken, restart to recover")
	// ErrClosed: the store is closed.
	ErrClosed = errors.New("store: closed")
	// ErrLimit: a store quota would be exceeded.
	ErrLimit = errors.New("store: limit reached")
	// ErrParkingLimit identifies capacity of the parking area itself.
	ErrParkingLimit = errors.New("store: parking limit reached")
	// ErrStale: a generation change names a before digest that is not the
	// current committed one, or an own version that does not win.
	ErrStale = errors.New("store: stale base")
	// ErrBadMutation: the mutation is malformed.
	ErrBadMutation = errors.New("store: bad mutation")
	// ErrSeqExhausted: the node-wide seq counter reached 2^40.
	ErrSeqExhausted = errors.New("store: seq counter exhausted")
	// ErrWrongNode: the database belongs to another node key.
	ErrWrongNode = errors.New("store: database belongs to another node key")
	// ErrTooNew: the database needs a newer binary (meta.min_reader).
	ErrTooNew = errors.New("store: database needs a newer binary")
	// ErrJournalCorrupt: a complete journal frame is bad, an entry type is
	// unknown, or entry numbers have a gap. The start stops.
	ErrJournalCorrupt = errors.New("store: journal corrupt")
	// ErrJournalBehindDB: a retained database claims an entry the journal
	// does not hold.
	ErrJournalBehindDB = errors.New("store: journal-behind-db")
	// ErrJournalGap: the journal starts after the entry the database needs.
	ErrJournalGap = errors.New("store: journal does not reach back to the database")
	// ErrJournalVersion: the journal header has a format this binary does
	// not read.
	ErrJournalVersion = errors.New("store: unknown journal format")
	// ErrJournalIncompatible: the previous binary could not read what this
	// one writes to the journal (journal-incompatible).
	ErrJournalIncompatible = errors.New("store: journal-incompatible")
	// ErrLocked: another process holds the store.
	ErrLocked = errors.New("store: locked by another process")
)

// LimitError says which quota refused a mutation.
type LimitError struct {
	What    string // "signer bytes", "signer versions", "signer tombstones", "store bytes", "parked ..."
	Signer  string
	Parking bool
}

func (e *LimitError) Error() string {
	if e.Signer != "" {
		return fmt.Sprintf("store: %s limit reached for %s", e.What, e.Signer)
	}
	return fmt.Sprintf("store: %s limit reached", e.What)
}

// Is makes errors.Is(err, ErrLimit) true.
func (e *LimitError) Is(t error) bool { return t == ErrLimit || (t == ErrParkingLimit && e.Parking) }

// CrashError is returned when an injected fault fires.
type CrashError struct{ Point string }

func (e *CrashError) Error() string { return "store: injected crash at " + e.Point }

// Is makes errors.Is(err, ErrBroken) true.
func (e *CrashError) Is(t error) bool { return t == ErrBroken }
