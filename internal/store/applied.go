package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// AppliedMetaPrefix is the Mutation.Meta key prefix of applied Distribution
// records: `dist-applied:<distribution digest>` set to the JSON of an
// Applied, or to "" to remove it. The store keeps them in the applied table,
// never in meta. They travel as meta, not as a new mutation field, so that a
// journal written during a self-update's probation stays readable by the
// previous binary; that binary stores them as plain meta keys, which
// nothing reads.
const AppliedMetaPrefix = "dist-applied:"

// Applied is this node's record of one applied version of a Distribution
// (the current version and the pinned predecessor).
type Applied struct {
	UID      string `json:"uid"`
	Digest   string `json:"digest"`
	Signer   string `json:"signer"`
	Name     string `json:"name"`
	Seq      uint64 `json:"seq"`
	HLC      string `json:"hlc"`
	Platform string `json:"platform,omitempty"`
	// Bundle is the bundle artifact, `sha256:<hex>`, or "" for inline
	// objects.
	Bundle string `json:"bundle,omitempty"`
	// Gen is the generation that applied it; 0 in a record committed with
	// its generation means that generation.
	Gen uint64 `json:"gen"`
	// State is "current" or "pinned".
	State     string `json:"state"`
	HealthyAt int64  `json:"healthyAt,omitempty"`
	// Keyed says the version selected this node through a `keys` rule, so
	// its objects go once the Distribution no longer lists the node.
	Keyed bool `json:"keyed,omitempty"`
	// Objects maps the identity key of every object the version owns on
	// this node to the digest committed for it.
	Objects map[string]string `json:"objects"`
	// Retained are digests the store keeps for this record (a pinned
	// predecessor's committed versions, which a Rollout rollback restores).
	// The store retains them when the record names them and releases them
	// when the record stops naming them or goes; it keeps only digests whose
	// blobs existed.
	Retained []string `json:"retained,omitempty"`
}

// Applied states.
const (
	AppliedCurrent = "current"
	AppliedPinned  = "pinned"
)

// AppliedMeta encodes a record for Mutation.Meta.
func AppliedMeta(a Applied) (string, string) {
	b, _ := json.Marshal(a)
	return AppliedMetaPrefix + a.Digest, string(b)
}

type appliedDetail struct {
	Name     string            `json:"name"`
	Keyed    bool              `json:"keyed,omitempty"`
	Objects  map[string]string `json:"objects"`
	Retained []string          `json:"retained,omitempty"`
}

func checkApplied(digest, value string) error {
	if _, err := object.ParseDigest(digest); err != nil {
		return err
	}
	if value == "" {
		return nil
	}
	var a Applied
	if err := json.Unmarshal([]byte(value), &a); err != nil {
		return err
	}
	if a.Digest != digest || !object.IsBase32ID(a.UID) || object.CanonicalKey(a.Signer) != nil {
		return fmt.Errorf("applied record for %s is malformed", digest)
	}
	if a.State != AppliedCurrent && a.State != AppliedPinned {
		return fmt.Errorf("applied record state %q", a.State)
	}
	return nil
}

// appliedRetained reads the digests a stored record retains.
func appliedRetained(tx *sql.Tx, where string, args ...any) ([]string, error) {
	rows, err := tx.Query(`SELECT detail FROM applied WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var detail string
		if err := rows.Scan(&detail); err != nil {
			return nil, err
		}
		var d appliedDetail
		if detail != "" {
			if err := json.Unmarshal([]byte(detail), &d); err != nil {
				return nil, err
			}
		}
		out = append(out, d.Retained...)
	}
	return out, rows.Err()
}

// retainApplied runs before a mutation's versions are stored: a record that
// newly names a digest retains it while its blob still exists, so a version
// of the same mutation that displaces it cannot free it. It returns, per
// record digest, the digests actually retained.
func retainApplied(tx *sql.Tx, meta map[string]string) (map[string][]string, error) {
	out := map[string][]string{}
	for k, value := range meta {
		digest, ok := strings.CutPrefix(k, AppliedMetaPrefix)
		if !ok || value == "" {
			continue
		}
		var a Applied
		if err := json.Unmarshal([]byte(value), &a); err != nil {
			return nil, err
		}
		old, err := appliedRetained(tx, `dist_digest=?`, digest)
		if err != nil {
			return nil, err
		}
		kept := []string{}
		for _, d := range a.Retained {
			if slices.Contains(kept, d) {
				continue
			}
			if slices.Contains(old, d) {
				kept = append(kept, d)
				continue
			}
			res, err := tx.Exec(`UPDATE blobs SET retains=retains+1 WHERE digest=?`, d)
			if err != nil {
				return nil, err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				kept = append(kept, d)
			}
		}
		out[digest] = kept
	}
	return out, nil
}

func applyApplied(tx *sql.Tx, digest, value string, gen uint64, retained map[string][]string) error {
	old, err := appliedRetained(tx, `dist_digest=?`, digest)
	if err != nil {
		return err
	}
	var a Applied
	if value != "" {
		if err := json.Unmarshal([]byte(value), &a); err != nil {
			return err
		}
		a.Retained = retained[digest]
	}
	for _, d := range old {
		if !slices.Contains(a.Retained, d) {
			if err := releaseBlob(tx, d); err != nil {
				return err
			}
		}
	}
	if value == "" {
		_, err := tx.Exec(`DELETE FROM applied WHERE dist_digest=?`, digest)
		return err
	}
	if a.Gen == 0 {
		// A record committed with its generation takes the generation's
		// number, which the store assigns.
		a.Gen = gen
	}
	detail, err := json.Marshal(appliedDetail{Name: a.Name, Keyed: a.Keyed, Objects: a.Objects, Retained: a.Retained})
	if err != nil {
		return err
	}
	pinned := 0
	if a.State == AppliedPinned {
		pinned = 1
	}
	_, err = tx.Exec(`INSERT INTO applied(dist_uid,dist_digest,seq,hlc,platform,artifact,gen,state,healthy_at,pinned,dist_signer,detail)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(dist_digest) DO UPDATE SET
		dist_uid=excluded.dist_uid, seq=excluded.seq, hlc=excluded.hlc, platform=excluded.platform,
		artifact=excluded.artifact, gen=excluded.gen, state=excluded.state, healthy_at=excluded.healthy_at,
		pinned=excluded.pinned, dist_signer=excluded.dist_signer, detail=excluded.detail`,
		a.UID, a.Digest, a.Seq, a.HLC, a.Platform, a.Bundle, a.Gen, a.State, a.HealthyAt, pinned, a.Signer, string(detail))
	return err
}

const appliedCols = `dist_uid,dist_digest,seq,hlc,platform,artifact,gen,state,healthy_at,dist_signer,detail`

func scanApplied(sc interface{ Scan(...any) error }) (*Applied, error) {
	var a Applied
	var detail string
	if err := sc.Scan(&a.UID, &a.Digest, &a.Seq, &a.HLC, &a.Platform, &a.Bundle, &a.Gen, &a.State, &a.HealthyAt, &a.Signer, &detail); err != nil {
		return nil, err
	}
	var d appliedDetail
	if detail != "" {
		if err := json.Unmarshal([]byte(detail), &d); err != nil {
			return nil, err
		}
	}
	a.Name, a.Keyed, a.Objects, a.Retained = d.Name, d.Keyed, d.Objects, d.Retained
	if a.Objects == nil {
		a.Objects = map[string]string{}
	}
	return &a, nil
}

// AppliedFor lists the applied records of one Distribution uid.
func (s *Store) AppliedFor(uid string) ([]*Applied, error) {
	return s.appliedWhere(`dist_uid=?`, uid)
}

// AppliedAll lists every applied record.
func (s *Store) AppliedAll() ([]*Applied, error) {
	return s.appliedWhere(`1=1`)
}

// AppliedDigest reads one record by Distribution digest.
func (s *Store) AppliedDigest(digest string) (*Applied, error) {
	rows, err := s.appliedWhere(`dist_digest=?`, digest)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	return rows[0], nil
}

func (s *Store) appliedWhere(where string, args ...any) ([]*Applied, error) {
	rows, err := s.db.Query(`SELECT `+appliedCols+` FROM applied WHERE `+where+` ORDER BY dist_uid, seq`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Applied
	for rows.Next() {
		a, err := scanApplied(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// sweepAppliedMeta moves `dist-applied:*` meta rows into the applied table.
// A previous binary (after a rollback) stores applied records as plain meta
// keys; this binary keeps them in the table. Such a row exists only because
// the previous binary replayed a journal entry after this table was last
// written, so it is newer than the table row of the same digest and wins
// (an unconditional upsert; the table row's generation is kept, else the
// last generation is used). Every meta row is deleted in the same
// transaction, so the sweep is idempotent.
//
// Limitation: the previous binary handles a removal by deleting a meta key
// that never held the record, so a removal it replayed leaves nothing to
// see here and the table row stays. Such a stale record only keeps a
// bundle and its objects' ownership until this node reconciles the
// Distribution again, which drops it if it no longer applies.
func (s *Store) sweepAppliedMeta() error {
	last, err := s.LastGen()
	if err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.Query(`SELECT k, v FROM meta WHERE substr(k, 1, ?) = ?`, len(AppliedMetaPrefix), AppliedMetaPrefix)
	if err != nil {
		return err
	}
	type kv struct{ k, v string }
	var found []kv
	for rows.Next() {
		var e kv
		if err := rows.Scan(&e.k, &e.v); err != nil {
			rows.Close()
			return err
		}
		found = append(found, e)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if len(found) == 0 {
		return nil
	}
	for _, e := range found {
		digest := e.k[len(AppliedMetaPrefix):]
		if e.v != "" && checkApplied(digest, e.v) == nil {
			var a Applied
			if err := json.Unmarshal([]byte(e.v), &a); err != nil {
				return err
			}
			gen := last
			err := tx.QueryRow(`SELECT gen FROM applied WHERE dist_digest=?`, digest).Scan(&gen)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			// The previous binary kept no retains: retain what the record
			// names while the blobs still exist, and release what the
			// table row named and the record no longer does.
			retained, err := retainApplied(tx, map[string]string{e.k: e.v})
			if err != nil {
				return err
			}
			if err := applyApplied(tx, digest, e.v, gen, retained); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(`DELETE FROM meta WHERE k=?`, e.k); err != nil {
			return err
		}
	}
	return tx.Commit()
}
