package store

import (
	"database/sql"
	"fmt"
	"strconv"
)

// Migration is one forward step of the schema, run in its own transaction
// together with the bump of meta.schema_version.
//
// MinReader is 0 when an older binary can keep using the migrated database
// safely (an added nullable column, a new table it never reads), and
// otherwise the version of this migration: it sets meta.min_reader, and a
// binary whose own schema version is below min_reader refuses to open the
// database. Rolling back is therefore restoring the snapshot taken before
// the migration, not running a down step.
type Migration struct {
	Version   int
	Name      string
	MinReader int
	Up        func(tx *sql.Tx) error
}

// Migrations is the schema history of this binary. Steps 1 to 3 are the
// baseline; step 4 only keeps databases from earlier development builds
// opening.
var Migrations = []Migration{
	{Version: 1, Name: "initial", Up: execAll(schema1)},
	{Version: 2, Name: "sync epochs", Up: execAll(syncEpochs)},
	{Version: 3, Name: "request retention", MinReader: 3, Up: execAll([]string{
		`ALTER TABLE requests ADD COLUMN issued INTEGER NOT NULL DEFAULT 0`,
		`ALTER TABLE requests ADD COLUMN charged_at INTEGER NOT NULL DEFAULT 0`,
		`CREATE INDEX requests_budget ON requests(signer,charged_at)`,
		`CREATE INDEX requests_key_at ON requests(key,at DESC,digest)`,
		`CREATE INDEX versions_request_time ON versions(hlc,digest) WHERE instr(key,'/'||signer||'/')=0`,
		`CREATE TABLE request_refs(key TEXT PRIMARY KEY, digest TEXT NOT NULL) WITHOUT ROWID`,
		`ALTER TABLE applied ADD COLUMN dist_signer TEXT NOT NULL DEFAULT ''`,
	})},
	// Databases from earlier development builds lack the column or already have it.
	{Version: 4, Name: "request supersession count", Up: func(tx *sql.Tx) error {
		var n int
		if err := tx.QueryRow(`SELECT count(*) FROM pragma_table_info('requests') WHERE name='superseded_at'`).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			if _, err := tx.Exec(`ALTER TABLE requests ADD COLUMN superseded_at INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
		}
		_, err := tx.Exec(`CREATE INDEX IF NOT EXISTS requests_superseded ON requests(signer,superseded_at)`)
		return err
	}},
	// An older binary never reads the new columns, so it keeps opening the
	// database (min_reader stays).
	{Version: 5, Name: "applied distribution detail", Up: execAll([]string{
		`ALTER TABLE applied ADD COLUMN detail TEXT NOT NULL DEFAULT ''`,
		`CREATE INDEX applied_uid ON applied(dist_uid)`,
	})},
	// Lockout guard records. An older binary reads guards only by
	// state, so it keeps opening the database.
	{Version: 6, Name: "guard detail", Up: execAll([]string{
		`ALTER TABLE guards ADD COLUMN detail TEXT NOT NULL DEFAULT ''`,
		`CREATE INDEX guards_attempt ON guards(kind,attempt)`,
	})},
}

// SchemaVersion is the newest schema this binary writes.
func SchemaVersion() int { return Migrations[len(Migrations)-1].Version }

func execAll(stmts []string) func(*sql.Tx) error {
	return func(tx *sql.Tx) error {
		for _, s := range stmts {
			if _, err := tx.Exec(s); err != nil {
				return fmt.Errorf("%w in %q", err, s)
			}
		}
		return nil
	}
}

func checkMigrations(ms []Migration) error {
	if len(ms) == 0 {
		return fmt.Errorf("store: no migrations")
	}
	for i, m := range ms {
		if m.Version != i+1 {
			return fmt.Errorf("store: migration %d has version %d", i+1, m.Version)
		}
		if m.MinReader < 0 || m.MinReader > m.Version {
			return fmt.Errorf("store: migration %d min_reader %d", m.Version, m.MinReader)
		}
	}
	return nil
}

var schema1 = []string{
	`CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID`,
	// Retained signed versions by digest; collected when refs reaches zero.
	`CREATE TABLE blobs(
		digest TEXT PRIMARY KEY, payload BLOB NOT NULL, sig BLOB NOT NULL, opsig BLOB,
		size INTEGER NOT NULL, refs INTEGER NOT NULL DEFAULT 0,
		retains INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID`,
	// The best version of each (identity, signer); rev is the local sync counter.
	`CREATE TABLE versions(
		key TEXT NOT NULL, signer TEXT NOT NULL, digest TEXT NOT NULL,
		seq INTEGER NOT NULL, hlc TEXT NOT NULL, rev INTEGER NOT NULL,
		kind TEXT NOT NULL, tomb INTEGER NOT NULL,
		PRIMARY KEY(key, signer)) WITHOUT ROWID`,
	`CREATE INDEX versions_rev ON versions(rev)`,
	`CREATE INDEX versions_signer ON versions(signer)`,
	`CREATE INDEX versions_digest ON versions(digest)`,
	`CREATE TABLE generations(
		gen INTEGER PRIMARY KEY, at INTEGER NOT NULL, principal TEXT NOT NULL,
		reason TEXT NOT NULL, attempt TEXT NOT NULL DEFAULT '', entry INTEGER NOT NULL)`,
	`CREATE TABLE changes(
		gen INTEGER NOT NULL, key TEXT NOT NULL,
		before_digest TEXT NOT NULL, after_digest TEXT NOT NULL,
		owners_before TEXT NOT NULL DEFAULT '', owners_after TEXT NOT NULL DEFAULT '',
		PRIMARY KEY(gen, key)) WITHOUT ROWID`,
	`CREATE TABLE committed(key TEXT PRIMARY KEY, digest TEXT NOT NULL, gen INTEGER NOT NULL) WITHOUT ROWID`,
	`CREATE TABLE requests(
		digest TEXT PRIMARY KEY, key TEXT NOT NULL, signer TEXT NOT NULL,
		outcome TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',
		gen INTEGER NOT NULL DEFAULT 0, at INTEGER NOT NULL) WITHOUT ROWID`,
	`CREATE INDEX requests_signer ON requests(signer, at)`,
	`CREATE TABLE applied(
		dist_uid TEXT NOT NULL, dist_digest TEXT PRIMARY KEY, seq INTEGER NOT NULL DEFAULT 0,
		hlc TEXT NOT NULL DEFAULT '', platform TEXT NOT NULL DEFAULT '', artifact TEXT NOT NULL DEFAULT '',
		gen INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT '', healthy_at INTEGER NOT NULL DEFAULT 0,
		pinned INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID`,
	`CREATE TABLE guards(
		id INTEGER PRIMARY KEY, kind TEXT NOT NULL, principal TEXT NOT NULL DEFAULT '',
		attempt TEXT NOT NULL DEFAULT '', prev_gen INTEGER NOT NULL DEFAULT 0, new_gen INTEGER NOT NULL DEFAULT 0,
		ready_deadline INTEGER NOT NULL DEFAULT 0, confirm_deadline INTEGER NOT NULL DEFAULT 0,
		ready_at INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT '')`,
	`CREATE TABLE leaves(signer TEXT NOT NULL, digest TEXT PRIMARY KEY) WITHOUT ROWID`,
	`CREATE INDEX leaves_signer ON leaves(signer)`,
	`CREATE TABLE equivocations(signer TEXT PRIMARY KEY, a TEXT NOT NULL, b TEXT NOT NULL) WITHOUT ROWID`,
	`CREATE TABLE expiries(endorsement TEXT PRIMARY KEY, decided INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID`,
	// Marker left when an own tombstone is pruned.
	`CREATE TABLE pruned(
		key TEXT PRIMARY KEY, uid TEXT NOT NULL, created TEXT NOT NULL,
		digest TEXT NOT NULL, seq INTEGER NOT NULL) WITHOUT ROWID`,
	// Highest-seen version of an evicted identity, kept for authorization.
	`CREATE TABLE evicted(
		key TEXT NOT NULL, signer TEXT NOT NULL, seq INTEGER NOT NULL, hlc TEXT NOT NULL,
		digest TEXT NOT NULL, PRIMARY KEY(key, signer)) WITHOUT ROWID`,
	`CREATE TABLE parked(
		digest TEXT PRIMARY KEY, signer TEXT NOT NULL, key TEXT NOT NULL, reason TEXT NOT NULL,
		payload BLOB NOT NULL, sig BLOB NOT NULL, opsig BLOB, size INTEGER NOT NULL,
		at INTEGER NOT NULL, known INTEGER NOT NULL) WITHOUT ROWID`,
	`CREATE INDEX parked_signer ON parked(signer)`,
	`CREATE TABLE local_status(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID`,
	`CREATE TABLE peers(key TEXT PRIMARY KEY, offset_ns INTEGER NOT NULL DEFAULT 0,
		rtt_ns INTEGER NOT NULL DEFAULT 0, last_seen INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID`,
	`CREATE TABLE sync(peer TEXT PRIMARY KEY, epoch TEXT NOT NULL DEFAULT '', cursor INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID`,
	`CREATE TABLE peer_labels(key TEXT PRIMARY KEY, labels TEXT NOT NULL DEFAULT '') WITHOUT ROWID`,
	`CREATE TABLE invites(id TEXT PRIMARY KEY, data TEXT NOT NULL DEFAULT '') WITHOUT ROWID`,
	`CREATE TABLE rollouts(
		rollout_uid TEXT NOT NULL, dist_digest TEXT NOT NULL, decision TEXT NOT NULL DEFAULT '',
		evidence TEXT NOT NULL DEFAULT '', PRIMARY KEY(rollout_uid, dist_digest)) WITHOUT ROWID`,
}

// The first schema created the sync table without using it. Preserve any cursor tagged
// with an epoch and give future epochs independent cursor rows.
var syncEpochs = []string{
	`ALTER TABLE sync RENAME TO sync_v1`,
	`CREATE TABLE sync(
		peer TEXT NOT NULL, epoch TEXT NOT NULL, cursor INTEGER NOT NULL,
		touched INTEGER NOT NULL, PRIMARY KEY(peer,epoch)) WITHOUT ROWID`,
	`INSERT INTO sync(peer,epoch,cursor,touched) SELECT peer,epoch,cursor,1 FROM sync_v1 WHERE epoch<>''`,
	`DROP TABLE sync_v1`,
}

// Meta keys.
const (
	metaSchema      = "schema_version"
	metaMinReader   = "min_reader"
	metaEpoch       = "store_epoch"
	metaApplied     = "journal_applied"
	metaSeqReserved = "seq_reserved"
	metaFloor       = "hlc_floor"
	metaSelf        = "self"
	metaRev         = "rev"
	metaRestored    = "restored"
	metaSnapSeq     = "snapshot_seq"
	// MetaMesh and MetaGenesis are set by callers through Mutation.Meta.
	MetaMesh    = "mesh"
	MetaGenesis = "genesis"
)

// managedMeta cannot be set through Mutation.Meta.
var managedMeta = map[string]bool{
	metaSchema: true, metaMinReader: true, metaEpoch: true, metaApplied: true,
	metaSeqReserved: true, metaFloor: true, metaSelf: true, metaRev: true, metaRestored: true, metaSnapSeq: true,
}

type querier interface {
	QueryRow(query string, args ...any) *sql.Row
}

func getMeta(q querier, k string) (string, bool, error) {
	var v string
	err := q.QueryRow(`SELECT v FROM meta WHERE k=?`, k).Scan(&v)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	return v, err == nil, err
}

func getMetaInt(q querier, k string) (int64, error) {
	v, ok, err := getMeta(q, k)
	if err != nil || !ok {
		return 0, err
	}
	return strconv.ParseInt(v, 10, 64)
}

type execer interface {
	Exec(query string, args ...any) (sql.Result, error)
}

func setMeta(e execer, k, v string) error {
	_, err := e.Exec(`INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, k, v)
	return err
}

func setMetaInt(e execer, k string, v int64) error { return setMeta(e, k, strconv.FormatInt(v, 10)) }
