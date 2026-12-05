package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

func rawB64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// Stored is a signer's best version of an identity.
type Stored struct {
	Key    string
	Signer string
	Digest string
	Seq    uint64
	HLC    hlc.Time
	Rev    int64
	Kind   string
	Tomb   bool
}

const storedCols = `key,signer,digest,seq,hlc,rev,kind,tomb`

func scanStored(sc interface{ Scan(...any) error }) (*Stored, error) {
	var st Stored
	var h string
	var tomb int
	if err := sc.Scan(&st.Key, &st.Signer, &st.Digest, &st.Seq, &h, &st.Rev, &st.Kind, &tomb); err != nil {
		return nil, err
	}
	var err error
	if st.HLC, err = hlc.Parse(h); err != nil {
		return nil, err
	}
	st.Tomb = tomb == 1
	return &st, nil
}

func notFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// Version returns the stored version of (key, signer).
func (s *Store) Version(key, signer string) (*Stored, error) {
	st, err := scanStored(s.db.QueryRow(`SELECT `+storedCols+` FROM versions WHERE key=? AND signer=?`, key, signer))
	return st, notFound(err)
}

// VersionsOf lists every signer's stored version of an identity.
func (s *Store) VersionsOf(key string) ([]*Stored, error) {
	return s.queryStored(`SELECT `+storedCols+` FROM versions WHERE key=? ORDER BY signer`, key)
}

// Since lists versions with rev greater than after, in rev order, for sync.
func (s *Store) Since(after int64, limit int) ([]*Stored, error) {
	return s.queryStored(`SELECT `+storedCols+` FROM versions WHERE rev>? ORDER BY rev LIMIT ?`, after, limit)
}

// SinceRevision reads the version rows and their high-water mark from
// the same SQLite snapshot, so a sync page cannot skip a concurrent write.
func (s *Store) SinceRevision(after int64, limit int) ([]*Stored, int64, error) {
	tx, err := s.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := queryStored(tx, `SELECT `+storedCols+` FROM versions WHERE rev>? ORDER BY rev LIMIT ?`, after, limit)
	if err != nil {
		return nil, 0, err
	}
	rev, err := getMetaInt(tx, metaRev)
	return rows, rev, err
}

// BySigner lists a signer's stored versions.
func (s *Store) BySigner(signer string) ([]*Stored, error) {
	return s.queryStored(`SELECT `+storedCols+` FROM versions WHERE signer=? ORDER BY key`, signer)
}

func (s *Store) queryStored(q string, args ...any) ([]*Stored, error) {
	return queryStored(s.db, q, args...)
}

func queryStored(db interface {
	Query(string, ...any) (*sql.Rows, error)
}, q string, args ...any) ([]*Stored, error) {
	rs, err := db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out []*Stored
	for rs.Next() {
		st, err := scanStored(rs)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rs.Err()
}

// Blob returns the retained signed version with this digest, parsed and
// verified.
func (s *Store) Blob(digest string) (*object.Version, error) { return blobOf(s.db, digest) }

type rowQuerier interface {
	QueryRow(query string, args ...any) *sql.Row
}

func blobOf(db rowQuerier, digest string) (*object.Version, error) {
	var payload, sig, opsig []byte
	err := db.QueryRow(`SELECT payload, sig, opsig FROM blobs WHERE digest=?`, digest).Scan(&payload, &sig, &opsig)
	if err != nil {
		return nil, notFound(err)
	}
	v, err := object.ParseStored(envelopeOf(payload, sig, opsig))
	if err != nil {
		return nil, err
	}
	if err := v.Verify(); err != nil {
		return nil, err
	}
	if v.Digest.String() != digest {
		return nil, fmt.Errorf("store: blob %s has digest %s", digest, v.Digest)
	}
	return v, nil
}

// BlobRefs returns a blob's reference count (stored versions plus retains) (0 and ErrNotFound when absent).
func (s *Store) BlobRefs(digest string) (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT refs+retains FROM blobs WHERE digest=?`, digest).Scan(&n)
	return n, notFound(err)
}

// Committed is a node-scoped identity's committed digest.
type Committed struct {
	Key    string
	Digest string
	Gen    uint64
}

// committedQuery reads one committed row by key.
const committedQuery = `SELECT key,digest,gen FROM committed WHERE key=?`

// Committed returns the committed row of key (tombstones included).
func (s *Store) Committed(key string) (*Committed, error) {
	var c Committed
	s.queries.Add(1)
	err := s.committedStmt.QueryRow(key).Scan(&c.Key, &c.Digest, &c.Gen)
	if err != nil {
		return nil, notFound(err)
	}
	return &c, nil
}

// ListCommitted lists all committed rows by key.
func (s *Store) ListCommitted() ([]*Committed, error) {
	rs, err := s.db.Query(`SELECT key,digest,gen FROM committed ORDER BY key`)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out []*Committed
	for rs.Next() {
		var c Committed
		if err := rs.Scan(&c.Key, &c.Digest, &c.Gen); err != nil {
			return nil, err
		}
		out = append(out, &c)
	}
	return out, rs.Err()
}

// Base is the `warren/base` a request for key must carry now: the committed
// digest (a tombstone included), else the prune marker's digest, and
// none=true only when there is neither.
func (s *Store) Base(key string) (digest string, none bool, err error) {
	d, err := s.baseLocked(key)
	return d, d == "", err
}

// Generation is one committed transaction.
type Generation struct {
	Gen       uint64
	At        int64
	Principal string
	Reason    string
	Attempt   string
	Entry     uint64
	Changes   []Change
}

// LastGen is the newest generation number, 0 when none.
func (s *Store) LastGen() (uint64, error) {
	var g uint64
	err := s.db.QueryRow(`SELECT COALESCE(MAX(gen),0) FROM generations`).Scan(&g)
	return g, err
}

// Generation returns generation gen with its changes.
func (s *Store) Generation(gen uint64) (*Generation, error) {
	var g Generation
	err := s.db.QueryRow(`SELECT gen,at,principal,reason,attempt,entry FROM generations WHERE gen=?`, gen).
		Scan(&g.Gen, &g.At, &g.Principal, &g.Reason, &g.Attempt, &g.Entry)
	if err != nil {
		return nil, notFound(err)
	}
	rs, err := s.db.Query(`SELECT key,before_digest,after_digest,owners_before,owners_after FROM changes WHERE gen=? ORDER BY key`, gen)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	for rs.Next() {
		var c Change
		if err := rs.Scan(&c.Key, &c.Before, &c.After, &c.OwnersBefore, &c.OwnersAfter); err != nil {
			return nil, err
		}
		g.Changes = append(g.Changes, c)
	}
	return &g, rs.Err()
}

// Meta returns a meta value.
func (s *Store) Meta(k string) (string, bool, error) { return getMeta(s.db, k) }

// SchemaVersion is the database's schema version.
func (s *Store) SchemaVersion() (int, error) {
	v, err := getMetaInt(s.db, metaSchema)
	return int(v), err
}

// MinReader is the database's meta.min_reader.
func (s *Store) MinReader() (int, error) {
	v, err := getMetaInt(s.db, metaMinReader)
	return int(v), err
}

// Epoch is meta.store_epoch, which changes on restore so peers reset sync
// cursors.
func (s *Store) Epoch() (string, error) {
	v, _, err := getMeta(s.db, metaEpoch)
	return v, err
}

// Pruned returns the prune marker of key.
func (s *Store) Pruned(key string) (*Pruned, error) {
	var p Pruned
	err := s.db.QueryRow(`SELECT uid,created,digest,seq FROM pruned WHERE key=?`, key).Scan(&p.UID, &p.Created, &p.Digest, &p.Seq)
	if err != nil {
		return nil, notFound(err)
	}
	return &p, nil
}

// EvictedRecord returns the authorization record of an evicted identity.
func (s *Store) EvictedRecord(key, signer string) (*Evicted, error) {
	e := Evicted{Key: key, Signer: signer}
	err := s.db.QueryRow(`SELECT seq,hlc,digest FROM evicted WHERE key=? AND signer=?`, key, signer).Scan(&e.Seq, &e.HLC, &e.Digest)
	if err != nil {
		return nil, notFound(err)
	}
	return &e, nil
}

// LeaveDigests lists the digests a signer's Leave keeps valid.
func (s *Store) LeaveDigests(signer string) ([]string, error) {
	rs, err := s.db.Query(`SELECT digest FROM leaves WHERE signer=? ORDER BY digest`, signer)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out []string
	for rs.Next() {
		var d string
		if err := rs.Scan(&d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rs.Err()
}

// Equivocation returns the marker of a signer, if any.
func (s *Store) Equivocation(signer string) (*Equivocation, error) {
	e := Equivocation{Signer: signer}
	err := s.db.QueryRow(`SELECT a,b FROM equivocations WHERE signer=?`, signer).Scan(&e.A, &e.B)
	if err != nil {
		return nil, notFound(err)
	}
	return &e, nil
}

// ExpiryDecided reports whether an Endorsement's expiry was decided.
func (s *Store) ExpiryDecided(endorsement string) (bool, error) {
	var d int
	err := s.db.QueryRow(`SELECT decided FROM expiries WHERE endorsement=?`, endorsement).Scan(&d)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return d == 1, err
}

// Stats summarizes the stored content.
type Stats struct {
	BlobBytes int64
	Blobs     int
	Versions  int
}

// Stats counts retained content.
func (s *Store) Stats() (Stats, error) {
	var st Stats
	if err := s.db.QueryRow(`SELECT COALESCE(SUM(size),0), count(*) FROM blobs`).Scan(&st.BlobBytes, &st.Blobs); err != nil {
		return st, err
	}
	err := s.db.QueryRow(`SELECT count(*) FROM versions`).Scan(&st.Versions)
	return st, err
}

// SignerUsage reports a signer's bytes, live versions and capped tombstones.
func (s *Store) SignerUsage(signer string) (bytes int64, live, tombstones int, err error) {
	err = s.db.QueryRow(`SELECT COALESCE(SUM(b.size),0),
		COALESCE(SUM(CASE WHEN v.tomb=0 THEN 1 ELSE 0 END),0),
		COALESCE(SUM(CASE WHEN v.tomb=1 AND v.kind<>'Endorsement' THEN 1 ELSE 0 END),0)
		FROM versions v JOIN blobs b ON b.digest=v.digest WHERE v.signer=?`, signer).Scan(&bytes, &live, &tombstones)
	return
}

// ---- requests ----

// Request is the stored outcome of one request digest.
type Request struct {
	Digest, Key, Signer, Outcome, Reason string
	Gen                                  uint64
	At                                   int64
}

// Request returns the stored outcome of a request digest (a replay of a
// known digest returns it).
func (s *Store) Request(digest string) (*Request, error) {
	var r Request
	err := s.db.QueryRow(`SELECT digest,key,signer,outcome,reason,gen,at FROM requests WHERE digest=?`, digest).
		Scan(&r.Digest, &r.Key, &r.Signer, &r.Outcome, &r.Reason, &r.Gen, &r.At)
	if err != nil {
		return nil, notFound(err)
	}
	return &r, nil
}

// RequestsFor lists the request outcomes of one identity, newest first.
func (s *Store) RequestsFor(key string) ([]*Request, error) {
	return s.requestsWhere(`key=? ORDER BY at DESC, digest`, key)
}

// RequestsBySigner lists a signer's request outcomes, newest first.
func (s *Store) RequestsBySigner(signer string, limit int) ([]*Request, error) {
	return s.requestsWhere(`signer=? ORDER BY at DESC, digest LIMIT ?`, signer, limit)
}

func (s *Store) requestsWhere(where string, args ...any) ([]*Request, error) {
	rs, err := s.db.Query(`SELECT digest,key,signer,outcome,reason,gen,at FROM requests WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out []*Request
	for rs.Next() {
		var r Request
		if err := rs.Scan(&r.Digest, &r.Key, &r.Signer, &r.Outcome, &r.Reason, &r.Gen, &r.At); err != nil {
			return nil, err
		}
		out = append(out, &r)
	}
	return out, rs.Err()
}

// SetOutcome records a non-committed request outcome. These are plain rows,
// not journaled (only `committed` outcomes are, inside their generation). A
// final outcome is never overwritten; the stored one is returned instead, so
// a replay of a known digest sees its first outcome. `committed` cannot be
// set here.
func (s *Store) SetOutcome(o Outcome) (*Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return nil, err
	}
	if !ValidOutcome(o.Outcome) || o.Outcome == OutcomeCommitted {
		return nil, fmt.Errorf("%w: outcome %q", ErrBadMutation, o.Outcome)
	}
	if _, err := object.ParseDigest(o.Digest); err != nil || o.Key == "" || o.Signer == "" {
		return nil, fmt.Errorf("%w: outcome needs digest, key and signer", ErrBadMutation)
	}
	if cur, err := s.Request(o.Digest); err == nil {
		if FinalOutcome(cur.Outcome) {
			return cur, nil
		}
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	if err := s.run(func(tx *sql.Tx) error {
		return putRequestOutcome(tx, o, 0, s.opts.Now().UnixNano())
	}); err != nil {
		return nil, err
	}
	return s.Request(o.Digest)
}

// DropRequest deletes the row of a request version that is gone. Rows named
// by a committed `warren/request` (outcome `committed`) are kept.
func (s *Store) DropRequest(digest string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	_, err := s.db.Exec(`DELETE FROM requests WHERE digest=? AND outcome<>?`, digest, OutcomeCommitted)
	return err
}
