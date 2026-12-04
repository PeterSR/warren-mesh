package store

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// rowRank reads a stored version's rank.
func rowRank(seq uint64, hlcText, digest string) (object.Rank, error) {
	t, err := hlc.Parse(hlcText)
	if err != nil {
		return object.Rank{}, err
	}
	d, err := object.ParseDigest(digest)
	if err != nil {
		return object.Rank{}, err
	}
	return object.Rank{Seq: seq, HLC: t, Digest: d}, nil
}

// applyTx applies m inside tx and advances meta.journal_applied to entry. It
// is deterministic given the database state, so replaying an entry the
// database has not applied reproduces the original effect. The returned
// slice reports which of m.Versions became the stored version.
func (s *Store) applyTx(tx *sql.Tx, entry uint64, m *Mutation) ([]bool, error) {
	rev, err := getMetaInt(tx, metaRev)
	if err != nil {
		return nil, err
	}
	stored := make([]bool, len(m.Versions))
	// Retains of blobs that already exist take effect first, so a version of
	// this mutation that displaces such a blob cannot free it. Retains of
	// digests this mutation puts are applied after the puts.
	retained := map[string]int{}
	for _, d := range m.Retain {
		res, err := tx.Exec(`UPDATE blobs SET retains=retains+1 WHERE digest=?`, d)
		if err != nil {
			return nil, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			retained[d]++
		}
	}
	appliedRetains, err := retainApplied(tx, m.Meta)
	if err != nil {
		return nil, err
	}
	puts := map[string]*object.Version{}
	var maxOwn uint64
	for i, p := range m.Versions {
		v, err := object.ParseStored(p.Envelope)
		if err != nil {
			return nil, fmt.Errorf("version %d: %w", i, err)
		}
		puts[v.Digest.String()] = v
		if v.Signer == s.opts.Self && v.Seq > maxOwn {
			maxOwn = v.Seq
		}
		ok, err := s.putVersion(tx, v, &rev, m.At)
		if err != nil {
			return nil, err
		}
		stored[i] = ok
	}
	if len(m.Changes) > 0 {
		if _, err := tx.Exec(`INSERT INTO generations(gen,at,principal,reason,attempt,entry) VALUES(?,?,?,?,?,?)`,
			m.Gen, m.At, m.Principal, m.Reason, m.Attempt, entry); err != nil {
			return nil, err
		}
		for _, c := range m.Changes {
			if _, err := tx.Exec(`INSERT INTO changes(gen,key,before_digest,after_digest,owners_before,owners_after) VALUES(?,?,?,?,?,?)`,
				m.Gen, c.Key, c.Before, c.After, c.OwnersBefore, c.OwnersAfter); err != nil {
				return nil, err
			}
			if _, err := tx.Exec(`INSERT INTO committed(key,digest,gen) VALUES(?,?,?)
				ON CONFLICT(key) DO UPDATE SET digest=excluded.digest, gen=excluded.gen`, c.Key, c.After, m.Gen); err != nil {
				return nil, err
			}
			var tomb int
			err := tx.QueryRow(`SELECT tomb FROM versions WHERE key=? AND digest=?`, c.Key, c.After).Scan(&tomb)
			if err == nil && tomb == 0 {
				// Recreated: the prune marker goes.
				if _, err := tx.Exec(`DELETE FROM pruned WHERE key=?`, c.Key); err != nil {
					return nil, err
				}
			} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
	}
	for _, o := range m.Outcomes {
		o.Issued, err = requestIssue(tx, o.Digest)
		if err != nil {
			return nil, err
		}
		if err := putRequestOutcome(tx, o, m.Gen, m.At); err != nil {
			return nil, err
		}
	}
	if m.DeleteAppliedBy != "" {
		if err := deleteAppliedBy(tx, m.DeleteAppliedBy); err != nil {
			return nil, err
		}
	}
	// The rest of the retains: digests this mutation put, whether or not the
	// version won the order. The blob is created if the put lost, so a
	// retain is never a silent no-op (prepare refuses digests that neither
	// exist nor are put here).
	left := map[string]int{}
	for _, d := range m.Retain {
		left[d]++
	}
	for d, n := range left {
		for ; retained[d] < n; retained[d]++ {
			v := puts[d]
			if v == nil {
				return nil, fmt.Errorf("retain of %s: no blob and no version in the mutation", d)
			}
			if err := insertBlob(tx, v); err != nil {
				return nil, err
			}
			if _, err := tx.Exec(`UPDATE blobs SET retains=retains+1 WHERE digest=?`, d); err != nil {
				return nil, err
			}
		}
	}
	for _, r := range m.Removals {
		if err := s.removeVersion(tx, r); err != nil {
			return nil, err
		}
	}
	for _, e := range m.Evicted {
		if err := upsertEvicted(tx, e); err != nil {
			return nil, err
		}
	}
	for _, d := range m.Release {
		// Release only undoes a Retain (prepare refuses one without), and
		// never touches the references of stored versions.
		if err := releaseBlob(tx, d); err != nil {
			return nil, err
		}
	}
	for _, l := range m.Leaves {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO leaves(signer,digest) VALUES(?,?)`, l.Signer, l.Digest); err != nil {
			return nil, err
		}
	}
	for _, e := range m.Equivocations {
		res, err := tx.Exec(`INSERT OR IGNORE INTO equivocations(signer,a,b) VALUES(?,?,?)`, e.Signer, e.A, e.B)
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return nil, err
		} else if n > 0 {
			// A second Leave can lose the version order, but the new proof
			// of equivocation must still be visible to incremental readers.
			rev++
			if _, err := tx.Exec(`UPDATE versions SET rev=? WHERE signer=? AND kind='Leave'`, rev, e.Signer); err != nil {
				return nil, err
			}
		}
	}
	for _, e := range m.Expiries {
		d := 0
		if e.Decided {
			d = 1
		}
		// A decided expiry is never undone.
		if _, err := tx.Exec(`INSERT INTO expiries(endorsement,decided) VALUES(?,?)
			ON CONFLICT(endorsement) DO UPDATE SET decided=MAX(decided, excluded.decided)`, e.Endorsement, d); err != nil {
			return nil, err
		}
	}
	for k, v := range m.Meta {
		if digest, ok := strings.CutPrefix(k, AppliedMetaPrefix); ok {
			// Applied Distribution records travel as meta so that a
			// previous binary can still replay the entry; this
			// binary keeps them in the applied table only.
			if err := applyApplied(tx, digest, v, m.Gen, appliedRetains); err != nil {
				return nil, err
			}
			continue
		}
		if attempt, ok := strings.CutPrefix(k, GuardMetaPrefix); ok {
			if err := applyGuard(tx, attempt, v, m.Gen); err != nil {
				return nil, err
			}
			continue
		}
		if key, ok := strings.CutPrefix(k, RolloutMetaPrefix); ok {
			if err := applyRollout(tx, key, v); err != nil {
				return nil, err
			}
			continue
		}
		if k == "self-update/intent" {
			if err := applyCoreGuard(tx, v, m.Gen); err != nil {
				return nil, err
			}
		}
		if v == "" {
			if _, err := tx.Exec(`DELETE FROM meta WHERE k=?`, k); err != nil {
				return nil, err
			}
		} else if err := setMeta(tx, k, v); err != nil {
			return nil, err
		}
	}
	// The seq counter is never below an own version it has seen, so a restart
	// (replay included) cannot hand the seq out again.
	bound := m.SeqBlock
	if maxOwn > bound {
		bound = maxOwn
	}
	if bound > 0 {
		cur, err := getMetaInt(tx, metaSeqReserved)
		if err != nil {
			return nil, err
		}
		if int64(bound) > cur {
			if err := setMetaInt(tx, metaSeqReserved, int64(bound)); err != nil {
				return nil, err
			}
		}
	}
	if m.HLCFloor != nil {
		if err := setMeta(tx, metaFloor, m.HLCFloor.String()); err != nil {
			return nil, err
		}
	}
	// A regular commit ends "just restored" for unmanaged restores.
	if _, err := tx.Exec(`DELETE FROM meta WHERE k=?`, metaRestored); err != nil {
		return nil, err
	}
	if err := setMetaInt(tx, metaRev, rev); err != nil {
		return nil, err
	}
	if err := setMetaInt(tx, metaApplied, int64(entry)); err != nil {
		return nil, err
	}
	return stored, nil
}

// prunedSkip reports whether the prune marker makes an own-signed version
// disappear silently: at or below the marked seq, or the marked digest.
func prunedSkip(q querier, self string, v *object.Version) (bool, error) {
	if v.Signer != self {
		return false, nil
	}
	var seq uint64
	var digest string
	err := q.QueryRow(`SELECT seq, digest FROM pruned WHERE key=?`, v.Key()).Scan(&seq, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return v.Seq <= seq || v.Digest.String() == digest, nil
}

// putVersion stores v as its signer's version if it wins the order.
func (s *Store) putVersion(tx *sql.Tx, v *object.Version, rev *int64, at int64) (bool, error) {
	key := v.Key()
	var curDigest, curHLC string
	var curSeq uint64
	err := tx.QueryRow(`SELECT digest, seq, hlc FROM versions WHERE key=? AND signer=?`, key, v.Signer).Scan(&curDigest, &curSeq, &curHLC)
	exists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if exists {
		cr, err := rowRank(curSeq, curHLC, curDigest)
		if err != nil {
			return false, err
		}
		if !v.Rank().Beats(cr) {
			return false, nil
		}
	}
	if skip, err := prunedSkip(tx, s.opts.Self, v); err != nil || skip {
		return false, err
	}
	if s.requestSchema && exists && at != 0 {
		if err := s.supersedeRequest(tx, v, at); err != nil {
			return false, err
		}
	}
	d := v.Digest.String()
	created, err := insertVersionBlob(tx, v)
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(`UPDATE blobs SET refs=refs+1 WHERE digest=?`, d); err != nil {
		return false, err
	}
	*rev++
	tomb := 0
	if v.Deleted {
		tomb = 1
	}
	if _, err := tx.Exec(`INSERT INTO versions(key,signer,digest,seq,hlc,rev,kind,tomb) VALUES(?,?,?,?,?,?,?,?)
		ON CONFLICT(key,signer) DO UPDATE SET digest=excluded.digest, seq=excluded.seq, hlc=excluded.hlc,
		rev=excluded.rev, kind=excluded.kind, tomb=excluded.tomb`,
		key, v.Signer, d, v.Seq, v.HLC.String(), *rev, v.Object.Kind, tomb); err != nil {
		return false, err
	}
	if s.requestSchema {
		switch v.Role() {
		case object.RoleCommitted:
			if exists || v.Object.Metadata.Annotations[object.AnnRequest] != "" {
				if err := updateRequestRef(tx, key, v.Object.Metadata.Annotations[object.AnnRequest]); err != nil {
					return false, err
				}
			}
		case object.RoleRequest:
			if created {
				if _, err := tx.Exec(`UPDATE blobs SET retains=retains+1 WHERE digest=? AND
					EXISTS(SELECT 1 FROM request_refs WHERE key=? AND digest=?)`, d, key, d); err != nil {
					return false, err
				}
			}
		}
	}

	if exists {
		if err := decRef(tx, curDigest); err != nil {
			return false, err
		}
	}
	return true, nil
}

func insertBlob(tx *sql.Tx, v *object.Version) error {
	_, err := insertVersionBlob(tx, v)
	return err
}

func insertVersionBlob(tx *sql.Tx, v *object.Version) (bool, error) {
	res, err := tx.Exec(`INSERT INTO blobs(digest,payload,sig,opsig,size,refs) VALUES(?,?,?,?,?,0) ON CONFLICT(digest) DO NOTHING`,
		v.Digest.String(), v.PayloadBytes, v.Sig, nilIfEmpty(v.OpSig), len(v.PayloadBytes))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func nilIfEmpty(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

// decRef drops one reference to a blob and deletes it at zero.
func decRef(tx *sql.Tx, digest string) error {
	if _, err := tx.Exec(`UPDATE blobs SET refs=refs-1 WHERE digest=?`, digest); err != nil {
		return err
	}
	_, err := tx.Exec(`DELETE FROM blobs WHERE digest=? AND refs<=0 AND retains<=0`, digest)
	return err
}

func releaseBlob(tx *sql.Tx, digest string) error {
	if _, err := tx.Exec(`UPDATE blobs SET retains=retains-1 WHERE digest=? AND retains>0`, digest); err != nil {
		return err
	}
	_, err := tx.Exec(`DELETE FROM blobs WHERE digest=? AND refs<=0 AND retains<=0`, digest)
	return err
}

// forgetLeave discards a Leave with its equivocation marker. Preparation
// admits it only as a Forget removal of a never-known signer's proof.
func forgetLeave(tx *sql.Tx, signer, digest string) error {
	digests := []string{digest}
	var a, b string
	err := tx.QueryRow(`SELECT a,b FROM equivocations WHERE signer=?`, signer).Scan(&a, &b)
	if err == nil {
		digests = []string{a, b}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	for _, d := range digests {
		if err := releaseBlob(tx, d); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`DELETE FROM equivocations WHERE signer=?`, signer); err != nil {
		return err
	}
	_, err = tx.Exec(`DELETE FROM leaves WHERE signer=?`, signer)
	return err
}

func (s *Store) removeVersion(tx *sql.Tx, r Removal) error {
	var digest, kind string
	err := tx.QueryRow(`SELECT digest,kind FROM versions WHERE key=? AND signer=?`, r.Key, r.Signer).Scan(&digest, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		digest = ""
	} else if err != nil {
		return err
	}
	if digest != "" {
		if _, err := tx.Exec(`DELETE FROM versions WHERE key=? AND signer=?`, r.Key, r.Signer); err != nil {
			return err
		}
		if s.requestSchema && object.NodeScoped(kind) && strings.Contains(r.Key, "/"+r.Signer+"/") {
			if err := updateRequestRef(tx, r.Key, ""); err != nil {
				return err
			}
		}
		if err := decRef(tx, digest); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM committed WHERE key=? AND digest=?`, r.Key, digest); err != nil {
			return err
		}
		if kind == object.KindLeave {
			if err := forgetLeave(tx, r.Signer, digest); err != nil {
				return err
			}
		}
	}
	if r.Pruned != nil {
		_, err := tx.Exec(`INSERT INTO pruned(key,uid,created,digest,seq) VALUES(?,?,?,?,?)
			ON CONFLICT(key) DO UPDATE SET uid=excluded.uid, created=excluded.created, digest=excluded.digest, seq=excluded.seq`,
			r.Key, r.Pruned.UID, r.Pruned.Created, r.Pruned.Digest, r.Pruned.Seq)
		return err
	}
	return nil
}

// upsertEvicted keeps the highest (seq, hlc, digest) seen per identity.
func upsertEvicted(tx *sql.Tx, e Evicted) error {
	var seq uint64
	var h, d string
	err := tx.QueryRow(`SELECT seq, hlc, digest FROM evicted WHERE key=? AND signer=?`, e.Key, e.Signer).Scan(&seq, &h, &d)
	if err == nil {
		cur, err := rowRank(seq, h, d)
		if err != nil {
			return err
		}
		next, err := rowRank(e.Seq, e.HLC, e.Digest)
		if err != nil {
			return err
		}
		if !next.Beats(cur) {
			return nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	_, err = tx.Exec(`INSERT INTO evicted(key,signer,seq,hlc,digest) VALUES(?,?,?,?,?)
		ON CONFLICT(key,signer) DO UPDATE SET seq=excluded.seq, hlc=excluded.hlc, digest=excluded.digest`,
		e.Key, e.Signer, e.Seq, e.HLC, e.Digest)
	return err
}
