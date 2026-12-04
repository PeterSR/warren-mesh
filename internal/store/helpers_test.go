package store

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

const testMesh = "mmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmm"

func newKey(t testing.TB) *nodekey.Key {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	k, err := nodekey.New(priv)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

type env struct {
	t    testing.TB
	dir  string
	key  *nodekey.Key
	opts Options
	now  time.Time
}

func newEnv(t testing.TB) *env {
	t.Helper()
	e := &env{t: t, dir: filepath.Join(t.TempDir(), "mesh"), key: newKey(t), now: time.Unix(1_700_000_000, 0)}
	e.opts = Options{Self: e.key.Fingerprint(), Now: func() time.Time { return e.now }}
	return e
}

func (e *env) open() *Store {
	e.t.Helper()
	s, err := Open(e.dir, e.opts)
	if err != nil {
		e.t.Fatalf("open: %v", err)
	}
	return s
}

func (e *env) openErr() (*Store, error) { return Open(e.dir, e.opts) }

func ts(n int64) hlc.Time { return hlc.Time{Wall: 1_700_000_000_000_000_000 + n} }

func mkObj(kind, scope, name string, spec any, created int64) object.Object {
	g, _ := object.Group(kind)
	b, _ := json.Marshal(spec)
	o := object.Object{APIVersion: g, Kind: kind, Metadata: object.Metadata{Name: name, Scope: scope, Created: ts(created)}}
	if object.IsFact(kind) {
		o.Body = b
	} else {
		o.Spec = b
	}
	o.Metadata.UID = object.UID(kind, scope, name, o.Metadata.Created)
	return o
}

func tombOf(o object.Object) object.Object {
	o.Spec, o.Body, o.Metadata.Labels, o.Metadata.Owners = nil, nil, nil, nil
	return o
}

func signAs(t testing.TB, k *nodekey.Key, o object.Object, seq uint64, deleted bool) *object.Version {
	t.Helper()
	v, err := object.Sign(k, object.Payload{Object: o, Seq: seq, HLC: ts(int64(seq) + 100), Mesh: testMesh, Deleted: deleted})
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return v
}

func put(v *object.Version) Put { return Put{Envelope: v.Envelope} }

// prog returns a live own Program version.
func (e *env) prog(name string, seq uint64, path string) *object.Version {
	return signAs(e.t, e.key, mkObj(object.KindProgram, e.key.Fingerprint(), name, map[string]any{"path": path}, 1), seq, false)
}

// commitOwn commits a generation that sets one own object.
func commitOwn(t testing.TB, s *Store, key *nodekey.Key, v *object.Version, reason string) *Result {
	t.Helper()
	before, _, err := s.Base(v.Key())
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Commit(&Mutation{
		Principal: "local:test", Reason: reason,
		Versions: []Put{put(v)},
		Changes:  []Change{{Key: v.Key(), Before: before, After: v.Digest.String()}},
	})
	if err != nil {
		t.Fatalf("commit %s: %v", reason, err)
	}
	return r
}

func mustSeq(t testing.TB, s *Store) uint64 {
	t.Helper()
	n, err := s.NextSeq()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// arm is a fault that crashes at one point once armed, so a test can do
// setup (seq blocks, reads) before the dangerous step.
type arm struct {
	point string
	on    bool
	skip  int // let this many hits of the point pass first
}

func (a *arm) faults() *Faults {
	return &Faults{At: func(p string) error {
		if a.on && p == a.point {
			if a.skip > 0 {
				a.skip--
				return nil
			}
			return errors.New("boom")
		}
		return nil
	}}
}

func fileSize(t testing.TB, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

// snapshotState is a comparable summary of the logical content of a store.
func snapshotState(t testing.TB, s *Store) string {
	t.Helper()
	var out []any
	vs, err := s.Since(0, 100000)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range vs {
		out = append(out, []any{v.Key, v.Signer, v.Digest, v.Seq, v.Rev})
	}
	cs, _ := s.ListCommitted()
	for _, c := range cs {
		out = append(out, []any{"c", c.Key, c.Digest, c.Gen})
	}
	g, _ := s.LastGen()
	out = append(out, g, s.Applied(), s.SeqReserved(), s.HLCFloor().String())
	b, _ := json.Marshal(out)
	return string(b)
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	b, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func dropWAL(e *env) {
	os.Remove(e.dir + "/warren.db-wal")
	os.Remove(e.dir + "/warren.db-shm")
}

func c0(s *Store, v *object.Version) string {
	c, _ := s.Committed(v.Key())
	return c.Digest
}

func blobCounts(t *testing.T, s *Store) string {
	rs, err := s.db.Query(`SELECT digest, refs, retains FROM blobs ORDER BY digest`)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var out []string
	for rs.Next() {
		var d string
		var r, q int
		rs.Scan(&d, &r, &q)
		out = append(out, d[:20]+":"+string(rune('0'+r))+","+string(rune('0'+q)))
	}
	return strings.Join(out, " ")
}
