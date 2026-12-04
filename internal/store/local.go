package store

import (
	"database/sql"
	"errors"
)

// Local state that is neither signed nor synced: the labels
// this node gives to peer keys and the invites it issued. Like the peers
// table it is written to SQLite directly and is not part of the journal, so a
// restore from a snapshot returns it to the snapshot's content.

// PeerLabels returns the local labels of every labelled key, as the text the
// operator gave (`k=v,k2=v2`).
func (s *Store) PeerLabels() (map[string]string, error) {
	return s.localRows(`SELECT key,labels FROM peer_labels`)
}

// PeerLabel returns the locally assigned labels of one key.
func (s *Store) PeerLabel(key string) (string, error) {
	var labels string
	err := s.db.QueryRow("SELECT labels FROM peer_labels WHERE key=?", key).Scan(&labels)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return labels, err
}

// SetPeerLabels replaces the local labels of key; an empty text removes them.
func (s *Store) SetPeerLabels(key, labels string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	if labels == "" {
		_, err := s.db.Exec(`DELETE FROM peer_labels WHERE key=?`, key)
		return err
	}
	_, err := s.db.Exec(`INSERT INTO peer_labels(key,labels) VALUES(?,?)
		ON CONFLICT(key) DO UPDATE SET labels=excluded.labels`, key, labels)
	return err
}

// Invites returns the issued invites by id.
func (s *Store) Invites() (map[string]string, error) {
	return s.localRows(`SELECT id,data FROM invites`)
}

// SaveInvites replaces the issued invites.
func (s *Store) SaveInvites(rows map[string]string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(); err != nil {
		return err
	}
	return s.run(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`DELETE FROM invites`); err != nil {
			return err
		}
		for id, data := range rows {
			if _, err := tx.Exec(`INSERT INTO invites(id,data) VALUES(?,?)`, id, data); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) localRows(query string) (map[string]string, error) {
	rs, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	out := map[string]string{}
	for rs.Next() {
		var k, v string
		if err := rs.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rs.Err()
}
