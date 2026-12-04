package store

import (
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// PendingRequests lists the target's undecided best requests in evaluation
// order. Only node-scoped objects can have a signer different from scope.
func (s *Store) PendingRequests(target string) ([]*Stored, error) {
	return s.queryStored(`SELECT `+storedCols+` FROM versions WHERE
		instr(key,'/'||signer||'/')=0 AND instr(key,'/'||?||'/')>0
		AND NOT EXISTS (SELECT 1 FROM requests r WHERE r.digest=versions.digest AND r.outcome NOT IN (?,?))
		ORDER BY hlc,digest`, target, OutcomeHeld, OutcomeWaitingForSigner)
}

// RequestBudget counts digests first evaluated within the last minute. A
// retry of a held digest uses its original slot.
func (s *Store) RequestBudget(signer string) (bool, error) {
	var n int
	err := s.db.QueryRow(`SELECT count(*) FROM requests WHERE signer=? AND charged_at>?`,
		signer, s.opts.Now().Add(-time.Minute).UnixNano()).Scan(&n)
	return n < 10, err
}

// RequestIntake is the receive-time check: evaluated digests and digests
// that were superseded before evaluation both count within the last minute.
func (s *Store) RequestIntake(signer string) (bool, error) {
	w := s.opts.Now().Add(-time.Minute).UnixNano()
	var n int
	query, args := `SELECT count(*) FROM requests WHERE signer=? AND charged_at>?`, []any{signer, w}
	if s.supersededAt {
		query = `SELECT (` + query + `) + (SELECT count(*) FROM requests WHERE signer=? AND superseded_at>?)`
		args = append(args, signer, w)
	}
	err := s.db.QueryRow(query, args...).Scan(&n)
	return n < 10, err
}

// RequestBudgetWake returns when the signer's oldest charge leaves the
// budget window, or zero when the signer has no charge in it.
func (s *Store) RequestBudgetWake(signer string) (time.Time, error) {
	var oldest sql.NullInt64
	err := s.db.QueryRow(`SELECT min(charged_at) FROM requests WHERE signer=? AND charged_at>?`,
		signer, s.opts.Now().Add(-time.Minute).UnixNano()).Scan(&oldest)
	if err != nil || !oldest.Valid {
		return time.Time{}, err
	}
	return time.Unix(0, oldest.Int64).Add(time.Minute), nil
}

// RequestNamed reports whether the target's stored signed version names
// this exact request, including on replicas of the target.
func (s *Store) RequestNamed(key, digest string) (bool, error) {
	var named bool
	err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM request_refs WHERE key=? AND digest=?)`,
		key, digest).Scan(&named)
	return named, err
}

// CollectRequestOutcomes drops detached outcomes after the request window.
func (s *Store) CollectRequestOutcomes(cutoff int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	_, err := s.db.Exec(`DELETE FROM requests WHERE issued<? AND
		NOT EXISTS (SELECT 1 FROM request_refs p WHERE p.key=requests.key AND p.digest=requests.digest)
		AND NOT EXISTS (SELECT 1 FROM versions v WHERE v.digest=requests.digest)`, cutoff)
	return err
}

func (s *Store) supersedeRequest(tx *sql.Tx, v *object.Version, at int64) error {
	if v.Role() != object.RoleRequest || v.Object.Metadata.Scope != s.Self() {
		return nil
	}
	// The store calls this only after the new version wins. The displaced
	// request may never have made it into the evaluation queue, and then it
	// was never evaluated: charged_at stays 0 so it takes no evaluation
	// slot, and superseded_at counts it toward the receive-time limit.
	columns, extra, args := "charged_at", "0", []any{OutcomeSuperseded, at}
	if s.supersededAt {
		columns, extra = "charged_at,superseded_at", "0,?"
		args = append(args, at)
	}
	args = append(args, v.Key(), v.Signer, OutcomeHeld, OutcomeWaitingForSigner)
	_, err := tx.Exec(`INSERT INTO requests(digest,key,signer,outcome,reason,gen,at,issued,`+columns+`)
		SELECT v.digest,v.key,v.signer,?,'',0,?,CAST(substr(v.hlc,1,20) AS INTEGER),`+extra+`
		FROM versions v WHERE v.key=? AND v.signer=?
		ON CONFLICT(digest) DO UPDATE SET outcome=excluded.outcome, reason='', at=excluded.at
		WHERE requests.outcome IN (?,?)`, args...)
	return err
}

// updateRequestRef is called on replacement or removal of the scope
// signer's version. The mapping can arrive before the referenced bytes.
func updateRequestRef(tx *sql.Tx, key, digest string) error {
	var old string
	err := tx.QueryRow(`SELECT digest FROM request_refs WHERE key=?`, key).Scan(&old)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if old == digest {
		return nil
	}
	if old != "" {
		if _, err := tx.Exec(`DELETE FROM request_refs WHERE key=?`, key); err != nil {
			return err
		}
		if err := changeRequestRetain(tx, key, old, -1); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM blobs WHERE digest=? AND refs<=0 AND retains<=0`, old); err != nil {
			return err
		}
	}
	if _, err := object.ParseDigest(digest); err != nil {
		return nil
	}
	if _, err := tx.Exec(`INSERT INTO request_refs(key,digest) VALUES(?,?)`, key, digest); err != nil {
		return err
	}
	return changeRequestRetain(tx, key, digest, 1)
}

func changeRequestRetain(tx *sql.Tx, key, digest string, delta int) error {
	id, err := object.ParseKey(key)
	if err != nil {
		return err
	}
	// A target can pin a request for its own identity only.
	_, err = tx.Exec(`UPDATE blobs SET retains=retains+? WHERE digest=?
		AND json_extract(CAST(payload AS TEXT),'$.signer')<>?
		AND json_extract(CAST(payload AS TEXT),'$.object.kind')||'/'||json_extract(CAST(payload AS TEXT),'$.object.metadata.scope')
			||'/'||json_extract(CAST(payload AS TEXT),'$.object.metadata.name')=?`, delta, digest, id.Scope, key)
	return err
}

func putRequestOutcome(tx *sql.Tx, o Outcome, gen uint64, at int64) error {
	// Keep the signed time and first evaluation time across retries. A
	// successful commit may also follow a pending outcome after a restart.
	_, err := tx.Exec(`INSERT INTO requests(digest,key,signer,outcome,reason,gen,at,issued,charged_at)
		VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(digest) DO UPDATE SET outcome=excluded.outcome,
		reason=excluded.reason, gen=excluded.gen, at=excluded.at, issued=MAX(issued,excluded.issued)
		WHERE requests.outcome IN (?,?)`,
		o.Digest, o.Key, o.Signer, o.Outcome, o.Reason, gen, at, o.Issued, at, OutcomeHeld, OutcomeWaitingForSigner)
	return err
}

func requestIssue(tx *sql.Tx, digest string) (int64, error) {
	var h string
	if err := tx.QueryRow(`SELECT json_extract(CAST(payload AS TEXT),'$.hlc') FROM blobs WHERE digest=?`, digest).Scan(&h); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	t, err := hlc.Parse(h)
	return t.Wall, err
}

const parkedRequestPrefix = "request-incarnation:"

// ParkedRequestIncarnation returns the first active membership incarnation
// under which the target parked a request, if any.
func (s *Store) ParkedRequestIncarnation(digest string) (string, error) {
	var reason string
	err := s.db.QueryRow(`SELECT reason FROM parked WHERE digest=?`, digest).Scan(&reason)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	incarnation, _ := strings.CutPrefix(reason, parkedRequestPrefix)
	return incarnation, err
}

func deleteAppliedBy(tx *sql.Tx, signer string) error {
	where := `dist_signer=? OR (dist_signer='' AND (
		dist_digest IN (SELECT digest FROM blobs WHERE json_extract(CAST(payload AS TEXT),'$.object.kind')='Distribution'
			AND json_extract(CAST(payload AS TEXT),'$.signer')=?)
		OR dist_uid IN (SELECT DISTINCT json_extract(CAST(b.payload AS TEXT),'$.object.metadata.uid')
			FROM versions v JOIN blobs b ON v.digest=b.digest WHERE v.kind='Distribution' AND v.signer=?)))`
	retained, err := appliedRetained(tx, where, signer, signer, signer)
	if err != nil {
		return err
	}
	for _, d := range retained {
		if err := releaseBlob(tx, d); err != nil {
			return err
		}
	}
	_, err = tx.Exec(`DELETE FROM applied WHERE dist_signer=? OR (dist_signer='' AND (
		dist_digest IN (SELECT digest FROM blobs WHERE json_extract(CAST(payload AS TEXT),'$.object.kind')='Distribution'
			AND json_extract(CAST(payload AS TEXT),'$.signer')=?)
		OR dist_uid IN (SELECT DISTINCT json_extract(CAST(b.payload AS TEXT),'$.object.metadata.uid')
			FROM versions v JOIN blobs b ON v.digest=b.digest WHERE v.kind='Distribution' AND v.signer=?)))`,
		signer, signer, signer)
	return err
}

// OldRequestVersions lists stored requests past cutoff that are not named by
// their target's current version.
func (s *Store) OldRequestVersions(cutoff int64) ([]*Stored, error) {
	h := hlc.Time{Wall: cutoff}.String()
	return s.queryStored(`SELECT `+storedCols+` FROM versions v WHERE
		instr(key,'/'||signer||'/')=0
		AND (CASE WHEN instr(key,'/'||signer||'/')=0 THEN hlc ELSE NULL END)<?
		AND NOT EXISTS (SELECT 1 FROM request_refs p WHERE p.key=v.key AND p.digest=v.digest)`, h)
}

// HasOldRequestOutcomes checks for detached rows eligible for collection.
func (s *Store) HasOldRequestOutcomes(cutoff int64) (bool, error) {
	var found bool
	err := s.db.QueryRow(`SELECT EXISTS(SELECT 1 FROM requests r WHERE issued<? AND
		NOT EXISTS (SELECT 1 FROM request_refs p WHERE p.key=r.key AND p.digest=r.digest)
		AND NOT EXISTS (SELECT 1 FROM versions v WHERE v.digest=r.digest))`, cutoff).Scan(&found)
	return found, err
}

// RefusalKeys lists identities with at least one retained non-commit outcome.
func (s *Store) RefusalKeys() ([]string, error) {
	rows, err := s.db.Query(`SELECT DISTINCT key FROM requests WHERE outcome<>? ORDER BY key`, OutcomeCommitted)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}

// LocalRefusalStatuses returns published refusals that can need retraction.
func (s *Store) LocalRefusalStatuses() ([]*Stored, error) {
	return s.queryStored(`SELECT `+storedCols+` FROM versions WHERE signer=? AND kind='Status'
		AND tomb=0 AND key GLOB 'Status/*/refused.*'`, s.Self())
}

// CommittedPlugins lists the live plugin role objects on this node.
func (s *Store) CommittedPlugins() ([]*Stored, error) {
	return s.queryStored(`SELECT `+storedCols+` FROM versions v WHERE tomb=0
		AND kind IN (?,?,?,?) AND EXISTS (SELECT 1 FROM committed c WHERE c.key=v.key AND c.digest=v.digest)
		ORDER BY v.key`, object.KindLink, object.KindAdmission, object.KindSupervisor, object.KindStoreAccess)
}
