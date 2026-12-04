package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Self is the node key pinned to this store.
func (s *Store) Self() string { return s.opts.Self }

// Revision is the local high-water mark, including versions since removed.
func (s *Store) Revision() (int64, error) {
	return getMetaInt(s.db, metaRev)
}

// ByKind returns a snapshot of the stored versions of kind.
func (s *Store) ByKind(kind string) ([]*Stored, error) {
	return s.queryStored(`SELECT `+storedCols+` FROM versions WHERE kind=? ORDER BY signer,key`, kind)
}

// SyncProgress is the last durably consumed page for a peer's current epoch.
type SyncProgress struct {
	Epoch  string
	Cursor int64
}

// SyncProgress returns the last saved progress, or zero for a fresh pull.
func (s *Store) SyncProgress(peer string) (SyncProgress, error) {
	var p SyncProgress
	err := s.db.QueryRow(`SELECT epoch,cursor FROM sync WHERE peer=? ORDER BY touched DESC LIMIT 1`, peer).Scan(&p.Epoch, &p.Cursor)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return p, err
}

// SaveSyncProgress checkpoints a page after its outcomes have reached disk.
// Earlier epochs are kept in a bounded history for diagnostics. A change
// of epoch starts the sender's scan again.
func (s *Store) SaveSyncProgress(peer string, p SyncProgress) error {
	if err := object.CanonicalKey(peer); err != nil || p.Epoch == "" || p.Cursor < 0 {
		return fmt.Errorf("%w: invalid sync progress", ErrBadMutation)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	return s.run(func(tx *sql.Tx) error {
		const keepEpochs = 4
		res, err := tx.Exec(`INSERT INTO sync(peer,epoch,cursor,touched)
			VALUES(?,?,?,(SELECT COALESCE(MAX(touched),0)+1 FROM sync WHERE peer=?))
			ON CONFLICT(peer,epoch) DO UPDATE SET cursor=MAX(sync.cursor,excluded.cursor),touched=excluded.touched
			WHERE sync.cursor<excluded.cursor OR sync.touched<excluded.touched-1`, peer, p.Epoch, p.Cursor, peer)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err
		}
		_, err = tx.Exec(`DELETE FROM sync WHERE peer=? AND epoch IN
			(SELECT epoch FROM sync WHERE peer=? ORDER BY touched DESC LIMIT -1 OFFSET ?)`, peer, peer, keepEpochs)
		return err
	})
}

// PeerClock holds diagnostics from a four-timestamp sync measurement.
type PeerClock struct {
	Offset, RTT time.Duration
	Seen        time.Time
}

// SavePeerClock records diagnostics, independently of authorization.
func (s *Store) SavePeerClock(peer string, p PeerClock) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	_, err := s.db.Exec(`INSERT INTO peers(key,offset_ns,rtt_ns,last_seen) VALUES(?,?,?,?)
		ON CONFLICT(key) DO UPDATE SET offset_ns=excluded.offset_ns,rtt_ns=excluded.rtt_ns,last_seen=excluded.last_seen`,
		peer, p.Offset, p.RTT, p.Seen.UnixNano())
	return err
}

// PeerClock returns the last measurement of a peer's clock.
func (s *Store) PeerClock(peer string) (PeerClock, error) {
	var p PeerClock
	var seen int64
	err := s.db.QueryRow(`SELECT offset_ns,rtt_ns,last_seen FROM peers WHERE key=?`, peer).Scan(&p.Offset, &p.RTT, &seen)
	if err != nil {
		return p, notFound(err)
	}
	p.Seen = time.Unix(0, seen)
	return p, nil
}

// CommitStatus updates ephemeral Status in SQLite, without journaling the
// version. Its sequence block and any HLC floor are reserved separately.
func (s *Store) CommitStatus(put *Put, removals []Removal) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	m := &Mutation{Removals: removals}
	for _, r := range removals {
		id, err := object.ParseKey(r.Key)
		if err != nil || id.Kind != object.KindStatus || r.Pruned != nil {
			return fmt.Errorf("%w: expected a Status removal", ErrBadMutation)
		}
	}
	if put != nil {
		v, err := object.ParseVersion(put.Envelope)
		if err != nil || v.Object.Kind != object.KindStatus ||
			(v.Signer == s.opts.Self && v.Seq > s.seqReserved) {
			return fmt.Errorf("%w: expected a Status with a reserved sequence", ErrBadMutation)
		}
		m.Versions = []Put{*put}
	}
	if err := s.prepare(m); err != nil {
		return err
	}
	return s.run(func(tx *sql.Tx) error {
		rev, err := getMetaInt(tx, metaRev)
		if err != nil {
			return err
		}
		if put != nil {
			v, err := object.ParseStored(put.Envelope)
			if err != nil {
				return err
			}
			if _, err := s.putVersion(tx, v, &rev, 0); err != nil {
				return err
			}
		}
		for _, r := range removals {
			if err := s.removeVersion(tx, r); err != nil {
				return err
			}
		}
		return setMetaInt(tx, metaRev, rev)
	})
}

// Limits returns the configured store limits.
func (s *Store) Limits() Limits { return *s.opts.Limits }

// EvictableSigners returns signers with versions eligible for retention
// cleanup. Durable or pinned rows alone do not trigger another signer scan.
func (s *Store) EvictableSigners() ([]string, error) {
	rows, err := s.db.Query(`SELECT DISTINCT v.signer FROM versions v JOIN blobs b ON b.digest=v.digest
		WHERE v.kind<>'Leave' AND (v.tomb=0 OR v.kind='Status') AND b.refs+b.retains<=1
		ORDER BY v.signer`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		out = append(out, key)
	}
	return out, rows.Err()
}

// LeaveProofRow accounts for every retained signed Leave, including the
// version that lost the row order if there was an equivocation.
type LeaveProofRow struct {
	Signer string
	Count  int
	Bytes  int64
}

func (s *Store) LeaveProofs() ([]LeaveProofRow, error) {
	rows, err := s.db.Query(`SELECT v.signer, 1+(q.signer IS NOT NULL), b.size+COALESCE(other.size,0)
		FROM versions v JOIN blobs b ON b.digest=v.digest
		LEFT JOIN equivocations q ON q.signer=v.signer
		LEFT JOIN blobs other ON other.digest=CASE WHEN q.a=v.digest THEN q.b ELSE q.a END
		WHERE v.kind='Leave'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LeaveProofRow
	for rows.Next() {
		var row LeaveProofRow
		if err := rows.Scan(&row.Signer, &row.Count, &row.Bytes); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// LastFullSync returns the last completed full scan of a peer.
func (s *Store) LastFullSync(peer string) (time.Time, error) {
	at, _, err := s.FullSyncProgress(peer)
	return at, err
}

// FullSyncProgress reports which local resync request the full scan covered.
func (s *Store) FullSyncProgress(peer string) (time.Time, uint64, error) {
	var nanos int64
	var resync uint64
	err := s.db.QueryRow(`SELECT value,
		COALESCE((SELECT value FROM local_status WHERE key=?), '0')
		FROM local_status WHERE key=?`, "full-sync-resync:"+peer, "full-sync:"+peer).Scan(&nanos, &resync)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, 0, nil
	}
	return time.Unix(0, nanos), resync, err
}

// SaveFullSync records completion only after a full pass's final cursor.
func (s *Store) SaveFullSync(peer string, at time.Time, resync uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	_, err := s.db.Exec(`INSERT INTO local_status(key,value) VALUES(?,?),(?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, "full-sync:"+peer, at.UnixNano(), "full-sync-resync:"+peer, resync)
	return err
}

// EndorsementRow holds the membership-specific metadata of a stored endorsement.
type EndorsementRow struct {
	Digest, Signer string
	Size           int64
	Tomb           bool
	BelowWatermark bool
	Expired        bool
}

// Endorsements returns membership rows and their durable decisions together.
// The fixed-width HLC and hex digest preserve the version rank in SQL.
func (s *Store) Endorsements() ([]EndorsementRow, error) {
	rows, err := s.db.Query(`SELECT v.digest, v.signer, b.size, v.tomb,
		COALESCE((v.seq,v.hlc,v.digest)<(e.seq,e.hlc,e.digest),0), COALESCE(x.decided,0)
		FROM versions v JOIN blobs b ON b.digest=v.digest
		LEFT JOIN evicted e ON e.key=v.key AND e.signer=v.signer
		LEFT JOIN expiries x ON x.endorsement=v.digest WHERE v.kind='Endorsement'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EndorsementRow
	for rows.Next() {
		var row EndorsementRow
		if err := rows.Scan(&row.Digest, &row.Signer, &row.Size, &row.Tomb, &row.BelowWatermark, &row.Expired); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// Cursor returns the durable cursor for a particular retained export epoch.
func (s *Store) Cursor(peer, epoch string) (int64, error) {
	var cursor int64
	err := s.db.QueryRow(`SELECT cursor FROM sync WHERE peer=? AND epoch=?`, peer, epoch).Scan(&cursor)
	return cursor, notFound(err)
}

// MetaByPrefix reads application metadata keyed by a fixed prefix.
func (s *Store) MetaByPrefix(prefix string) (map[string]string, error) {
	rows, err := s.db.Query(`SELECT k,v FROM meta WHERE k>=? AND substr(k,1,length(?))=?`, prefix, prefix, prefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		out[key[len(prefix):]] = value
	}
	return out, rows.Err()
}
