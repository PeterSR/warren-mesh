package receive

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// signOnly is a signer that cannot derive.
type signOnly struct{ k *nodekey.Key }

func (s signOnly) Fingerprint() string  { return s.k.Fingerprint() }
func (s signOnly) Sign(b []byte) []byte { return s.k.Sign(b) }

func TestStoreDeriveNeedsADerivingKey(t *testing.T) {
	for name, wrap := range map[string]func(*nodekey.Key) object.Signer{
		"deriving":  func(k *nodekey.Key) object.Signer { return k },
		"sign only": func(k *nodekey.Key) object.Signer { return signOnly{k} },
	} {
		t.Run(name, func(t *testing.T) {
			key, err := nodekey.Load(filepath.Join(t.TempDir(), "node.key"))
			if err != nil {
				t.Fatal(err)
			}
			db, err := store.Open(t.TempDir(), store.Options{Self: key.Fingerprint()})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			now := time.Now()
			e, err := Open(db, wrap(key), Options{Now: func() time.Time { return now }})
			if err != nil {
				t.Fatal(err)
			}
			must(t, e.Genesis("node"))
			g := &gateFixture{t: t, node: e}
			g.commit(object.KindExternalProgram, "link", e.Self(), map[string]any{})
			access := object.Object{APIVersion: object.GroupPlugin, Kind: object.KindStoreAccess,
				Metadata: object.Metadata{Scope: e.Self(), Name: "link"}, Spec: []byte(`{"program":"link","keys":true}`)}
			e.mu.Lock()
			_, err = e.publishAs(access, false, e.Self())
			e.mu.Unlock()
			must(t, err)
			e.mu.Lock()
			v, err := e.committedVersion(object.KindStoreAccess, "link")
			e.mu.Unlock()
			must(t, err)
			role := StoreRole{Name: "link", UID: v.Object.Metadata.UID, Program: "link"}
			got, err := e.StoreDerive(role, "wireguard")
			if name == "deriving" {
				must(t, err)
				if len(got) != 32 {
					t.Fatalf("%d bytes", len(got))
				}
				return
			}
			if !errors.Is(err, ErrNoKey) || got != nil {
				t.Fatalf("got %x, %v", got, err)
			}
		})
	}
}
