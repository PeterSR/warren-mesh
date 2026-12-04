package object

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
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

func ts(n int64) hlc.Time { return hlc.Time{Wall: 1_700_000_000_000_000_000 + n} }

// obj builds a live object with a correct uid.
func obj(kind, scope, name string, spec any) Object {
	g, _ := Group(kind)
	b, err := json.Marshal(spec)
	if err != nil {
		panic(err)
	}
	o := Object{APIVersion: g, Kind: kind, Metadata: Metadata{Name: name, Scope: scope, Created: ts(1)}}
	if IsFact(kind) {
		o.Body = b
	} else {
		o.Spec = b
	}
	o.Metadata.UID = UID(kind, scope, name, o.Metadata.Created)
	return o
}

func tomb(o Object) Object {
	o.Spec, o.Body, o.Metadata.Labels, o.Metadata.Owners = nil, nil, nil, nil
	return o
}

func sign(t testing.TB, k *nodekey.Key, o Object, seq uint64, deleted bool) *Version {
	t.Helper()
	v, err := Sign(k, Payload{Object: o, Seq: seq, HLC: ts(int64(seq) + 10), Mesh: testMesh, Deleted: deleted})
	if err != nil {
		t.Fatalf("sign %s: %v", o.Kind, err)
	}
	return v
}

func progSpec() map[string]any { return map[string]any{"path": "/bin/true"} }

type (
	am = map[string]any
	al = []any
)

func signErr2(t *testing.T, k interface {
	Fingerprint() string
	Sign([]byte) []byte
}, kind, name string, spec any) (*Version, error) {
	return Sign(k, Payload{Object: obj(kind, k.Fingerprint(), name, spec), Seq: 1, HLC: ts(1), Mesh: testMesh})
}
