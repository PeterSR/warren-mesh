package daemon

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	sdkstore "github.com/warren-mesh/warren-mesh/sdk/go/store"
)

const absentArtifact = "/v1/store/artifacts/sha256:0000000000000000000000000000000000000000000000000000000000000000"

// keysFixture commits a program with every grant a store role has, and
// returns its role and a handler for its socket.
func keysFixture(t *testing.T, d *Daemon, name string, keys bool) (receive.StoreRole, http.Handler) {
	t.Helper()
	apply(t, d,
		man(object.KindExternalProgram, name, map[string]any{}),
		man(object.KindStoreAccess, name, map[string]any{"program": name, "read": []string{"Status"},
			"write": []string{"Status"}, "apply": true, "children": true, "keys": keys, "secrets": true}))
	v, err := d.committed(object.KindStoreAccess, name)
	if err != nil {
		t.Fatal(err)
	}
	role := receive.StoreRole{Name: name, UID: v.Object.Metadata.UID, Program: name}
	return role, d.storeMux(context.Background(), role)
}

func derived(t *testing.T, mux http.Handler, purpose string) string {
	t.Helper()
	w := request(mux, "POST", "/v1/store/keys/derive", `{"purpose":"`+purpose+`"}`)
	if w.Code != 200 {
		t.Fatalf("derive %q: %d %s", purpose, w.Code, w.Body)
	}
	var out struct{ Purpose, Key string }
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || out.Purpose != purpose {
		t.Fatalf("derive answer %s: %v", w.Body, err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(out.Key)
	if err != nil || len(raw) != 32 {
		t.Fatalf("derived key %q: %v", out.Key, err)
	}
	return out.Key
}

func TestStoreSelfAndDerive(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.Node().Init("host"); err != nil {
		t.Fatal(err)
	}
	_, mux := keysFixture(t, d, "link", true)
	_, other := keysFixture(t, d, "other", true)
	_, plain := keysFixture(t, d, "plain", false)

	w := request(mux, "GET", "/v1/store/self", "")
	var self receive.StoreSelf
	if err := json.Unmarshal(w.Body.Bytes(), &self); err != nil || w.Code != 200 {
		t.Fatalf("self: %d %s %v", w.Code, w.Body, err)
	}
	if self != (receive.StoreSelf{Mesh: d.Node().Mesh(), Node: d.Node().Self(), Program: "link", State: "active"}) || len(self.Mesh) != 32 {
		t.Fatalf("self %+v", self)
	}
	if w := request(plain, "GET", "/v1/store/self", ""); w.Code != 200 {
		t.Fatalf("self needs only a role: %d %s", w.Code, w.Body)
	}

	// The key is the node key's derivation for the program behind the socket.
	want := base64.RawURLEncoding.EncodeToString(d.Node().Key().Derive(d.Node().Mesh(), "link", "wireguard"))
	if got := derived(t, mux, "wireguard"); got != want {
		t.Fatalf("derived %s, want %s", got, want)
	}
	if derived(t, mux, "wireguard") != want {
		t.Fatal("derivation is not stable")
	}
	if derived(t, other, "wireguard") == want {
		t.Fatal("two programs share a key")
	}
	if derived(t, mux, "other") == want {
		t.Fatal("two purposes share a key")
	}

	if w := request(plain, "POST", "/v1/store/keys/derive", `{"purpose":"wireguard"}`); w.Code != 403 {
		t.Fatalf("a role without keys derived: %d %s", w.Code, w.Body)
	}
	for _, body := range []string{`{}`, `{"purpose":"1a"}`, `{"purpose":"A"}`, `{"purpose":"` + strings.Repeat("a", 65) + `"}`, `{"purpose":1}`, `[]`} {
		if w := request(mux, "POST", "/v1/store/keys/derive", body); w.Code != 400 {
			t.Fatalf("%s: %d %s", body, w.Code, w.Body)
		}
	}

	// The client reads the same answers over the real socket.
	c := sdkstore.NewSocket(filepath.Join(d.programDir("link"), sdkstore.Socket))
	defer c.Close()
	got, err := c.Self(context.Background())
	if err != nil || got != sdkstore.Self(self) {
		t.Fatalf("client self %+v: %v", got, err)
	}
	key, err := c.DeriveKey(context.Background(), "wireguard")
	if err != nil || base64.RawURLEncoding.EncodeToString(key) != want {
		t.Fatalf("client key: %v", err)
	}
	if _, err := c.DeriveKey(context.Background(), "1"); !sdkstore.IsCode(err, "bad-request") {
		t.Fatalf("client bad purpose: %v", err)
	}

	// Revoking the role ends both.
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindStoreAccess, Name: "link"}}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ method, path, body string }{
		{"GET", "/v1/store/self", ""}, {"POST", "/v1/store/keys/derive", `{"purpose":"wireguard"}`},
	} {
		if w := request(mux, c.method, c.path, c.body); w.Code != 403 {
			t.Fatalf("revoked role, %s: %d %s", c.path, w.Code, w.Body)
		}
	}
}

// storeWrites are the write paths of a store socket, each of which must be
// refused on its own terms: publish, Children, apply, the artifact upload and
// WG-3's secret create and delete. The read of Secret values is refused with
// them, so it is in the table too.
var storeWrites = []struct{ name, method, path, body string }{
	{"publish", "PUT", "/v1/store/objects", `{"apiVersion":"warren/v1","kind":"Status","metadata":{"name":"x.link.ready"},"body":{"state":"ok"}}`},
	{"children put", "PUT", "/v1/store/children/mine", `{"spec":{}}`},
	{"children delete", "DELETE", "/v1/store/children/mine", ``},
	{"apply", "POST", "/v1/store/apply", `{"distribution":"sha256:0000000000000000000000000000000000000000000000000000000000000000"}`},
	{"artifact upload", "PUT", absentArtifact, `bytes`},
	{"secret put", "PUT", "/v1/store/secrets/key", `{"values":{"k":"AAEC"}}`},
	{"secret delete", "DELETE", "/v1/store/secrets/key", ``},
	{"secret get", "GET", "/v1/store/secrets/key", ``},
}

// reads are the read requests, with the status each answers while leaving.
var storeReads = []struct {
	name, method, path string
	status             int
}{
	{"view", "GET", "/v1/store/objects", 200},
	{"watch", "GET", "/v1/store/watch", 200},
	{"self", "GET", "/v1/store/self", 200},
	{"artifact download", "GET", absentArtifact, 404},
}

func TestStoreReadsWhileLeaving(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.Node().Init("host"); err != nil {
		t.Fatal(err)
	}
	_, mux := keysFixture(t, d, "link", true)
	// The real state: the departure is set and this node's own Leave is
	// already stored, so its view says it has left.
	if _, err := d.Node().Engine().PrepareLeave(); err != nil {
		t.Fatal(err)
	}
	if !d.Node().Engine().State().Members.Left(d.Node().Self()) {
		t.Fatal("the view does not say this node has left")
	}
	for _, c := range storeReads {
		t.Run(c.name, func(t *testing.T) {
			if w := request(mux, c.method, c.path, ""); w.Code != c.status {
				t.Fatalf("got %d %s", w.Code, w.Body)
			}
		})
	}
	t.Run("self state", func(t *testing.T) {
		var self receive.StoreSelf
		w := request(mux, "GET", "/v1/store/self", "")
		if err := json.Unmarshal(w.Body.Bytes(), &self); err != nil || self.State != "leaving" {
			t.Fatalf("self %s: %v", w.Body, err)
		}
	})
	t.Run("derive", func(t *testing.T) {
		derived(t, mux, "wireguard")
	})
	for _, c := range storeWrites {
		t.Run(c.name, func(t *testing.T) {
			if w := request(mux, c.method, c.path, c.body); w.Code != 403 {
				t.Fatalf("got %d %s", w.Code, w.Body)
			}
		})
	}
}

// A restored backup taken after the Leave has no departure, yet its view
// says this node has left: everything stays refused.
func TestStoreRefusedOnceLeft(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	if err := d.Node().Init("host"); err != nil {
		t.Fatal(err)
	}
	role, _ := keysFixture(t, d, "link", true)
	self := d.Node().Self()
	if _, err := d.Node().Engine().PrepareLeave(); err != nil {
		t.Fatal(err)
	}
	d.Close()
	db, err := store.Open(filepath.Join(root, "s"), store.Options{Self: self})
	if err != nil {
		t.Fatal(err)
	}
	// The backup holds the Leave but not the journal of the departure.
	if _, err := db.Commit(&store.Mutation{Meta: map[string]string{"departure-inventory": ""}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	d = start(t, root)
	if !d.Node().Engine().State().Members.Left(self) {
		t.Fatal("the restored view does not say this node has left")
	}
	mux := d.storeMux(context.Background(), role)
	for _, c := range storeReads {
		t.Run(c.name, func(t *testing.T) {
			if w := request(mux, c.method, c.path, ""); w.Code != 403 {
				t.Fatalf("got %d %s", w.Code, w.Body)
			}
		})
	}
	t.Run("derive", func(t *testing.T) {
		if w := request(mux, "POST", "/v1/store/keys/derive", `{"purpose":"wireguard"}`); w.Code != 403 {
			t.Fatalf("got %d %s", w.Code, w.Body)
		}
	})
	for _, c := range storeWrites {
		t.Run(c.name, func(t *testing.T) {
			if w := request(mux, c.method, c.path, c.body); w.Code != 403 {
				t.Fatalf("got %d %s", w.Code, w.Body)
			}
		})
	}
}
