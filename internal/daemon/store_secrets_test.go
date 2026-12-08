package daemon

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
	sdkstore "github.com/warren-mesh/warren-mesh/sdk/go/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func putBody(values map[string][]byte) string {
	enc := map[string]string{}
	for n, v := range values {
		enc[n] = b64(v)
	}
	raw, _ := json.Marshal(map[string]any{"values": enc})
	return string(raw)
}

type secretAnswer struct {
	Name, Epoch string
	Values      map[string]string
}

func secretCall(t *testing.T, mux http.Handler, method, name, body string, want int) secretAnswer {
	t.Helper()
	w := request(mux, method, "/v1/store/secrets/"+name, body)
	if w.Code != want {
		t.Fatalf("%s %s: %d %s, want %d", method, name, w.Code, w.Body, want)
	}
	var out secretAnswer
	if want == 200 {
		_ = json.Unmarshal(w.Body.Bytes(), &out)
	}
	return out
}

func secretNode(t *testing.T) *Daemon {
	t.Helper()
	d := start(t, tmp(t))
	if err := d.Node().Init("host"); err != nil {
		t.Fatal(err)
	}
	return d
}

func nodesOf(keys ...string) selector.NodeSelectors { return selector.NodeSelectors{{Keys: keys}} }

func liveSecret(d *Daemon, name string) *object.Version {
	v, _ := d.ownSecret(name)
	return v
}

// A program creates, reads, replaces and deletes a Secret of its own; the
// Secret is sealed to this node alone, lists the program, and is annotated.
func TestProgramSecretLifecycle(t *testing.T) {
	d := secretNode(t)
	_, mux := keysFixture(t, d, "link", false)
	key := bytes.Repeat([]byte{7}, 32)

	put := secretCall(t, mux, "PUT", "wg", putBody(map[string][]byte{"key": key, "other": []byte("x")}), 200)
	if put.Name != "x-link-wg" || put.Epoch == "" {
		t.Fatalf("put answered %+v", put)
	}
	v := liveSecret(d, "x-link-wg")
	if v == nil {
		t.Fatal("no Secret stored")
	}
	if by := v.Object.Metadata.Annotations[object.AnnBy]; by != "local:link" {
		t.Fatalf("annotation %q", by)
	}
	spec, err := receive.ParseSecret(v)
	if err != nil {
		t.Fatal(err)
	}
	if len(spec.Recipients) != 1 || spec.Recipients[0].Key != d.Node().Self() || len(spec.Programs) != 1 || spec.Programs[0] != "link" {
		t.Fatalf("recipients %+v programs %v", spec.Recipients, spec.Programs)
	}
	if len(spec.Nodes) != 1 || len(spec.Nodes[0].Keys) != 1 || spec.Nodes[0].Keys[0] != d.Node().Self() {
		t.Fatalf("nodes %+v", spec.Nodes)
	}
	if strings.Contains(string(v.Object.Spec), b64(key)) {
		t.Fatal("the key is stored in the clear")
	}

	got := secretCall(t, mux, "GET", "wg", "", 200)
	if got.Epoch != put.Epoch || got.Values["key"] != b64(key) || got.Values["other"] != b64([]byte("x")) || len(got.Values) != 2 {
		t.Fatalf("read back %+v", got)
	}

	// A second put replaces every value under a new epoch.
	again := secretCall(t, mux, "PUT", "wg", putBody(map[string][]byte{"key": []byte("two")}), 200)
	if again.Epoch == put.Epoch {
		t.Fatal("the epoch did not change")
	}
	got = secretCall(t, mux, "GET", "wg", "", 200)
	if got.Epoch != again.Epoch || len(got.Values) != 1 || got.Values["key"] != b64([]byte("two")) {
		t.Fatalf("after replace %+v", got)
	}
	// The resealer keeps what a program made.
	d.reconcileOwnSecrets()
	if v2 := liveSecret(d, "x-link-wg"); v2 == nil || v2.Object.Metadata.Annotations[object.AnnBy] != "local:link" {
		t.Fatal("a reseal lost the annotation")
	}

	secretCall(t, mux, "DELETE", "wg", "", 200)
	if liveSecret(d, "x-link-wg") != nil {
		t.Fatal("the Secret is still live")
	}
	secretCall(t, mux, "GET", "wg", "", 404)
	secretCall(t, mux, "DELETE", "wg", "", 404)
	// Put again after a delete.
	secretCall(t, mux, "PUT", "wg", putBody(map[string][]byte{"key": key}), 200)
	if got := secretCall(t, mux, "GET", "wg", "", 200); got.Values["key"] != b64(key) {
		t.Fatalf("after recreate %+v", got)
	}
}

func TestProgramSecretLimits(t *testing.T) {
	d := secretNode(t)
	_, mux := keysFixture(t, d, "link", false)
	many := func(n int) map[string][]byte {
		m := map[string][]byte{}
		for i := 0; i < n; i++ {
			m["v"+string(rune('a'+i))] = []byte{1}
		}
		return m
	}
	secretCall(t, mux, "PUT", "ok", putBody(many(16)), 200)
	secretCall(t, mux, "PUT", "many", putBody(many(17)), 400)
	secretCall(t, mux, "PUT", "empty", `{"values":{}}`, 400)
	secretCall(t, mux, "PUT", "none", `{}`, 400)
	full := bytes.Repeat([]byte{1}, 64<<10)
	secretCall(t, mux, "PUT", "full", putBody(map[string][]byte{"a": full}), 200)
	secretCall(t, mux, "PUT", "over", putBody(map[string][]byte{"a": full, "b": {1}}), 400)
	secretCall(t, mux, "PUT", "split", putBody(map[string][]byte{"a": full[:32<<10], "b": full[:32<<10+1]}), 400)
	secretCall(t, mux, "PUT", "padded", `{"values":{"a":"AAA="}}`, 400)
	secretCall(t, mux, "PUT", "chars", `{"values":{"a":"+/+/"}}`, 400)
	secretCall(t, mux, "PUT", "badvalue", `{"values":{".hidden":"AAEC"}}`, 400)
	secretCall(t, mux, "PUT", "badvalue2", `{"values":{"a/b":"AAEC"}}`, 400)
	secretCall(t, mux, "PUT", "unknownfield", `{"values":{"a":"AAEC"},"extra":1}`, 200)
	// x-link- is 7 bytes: a name of 57 fits in 63, 57 plus one does not.
	secretCall(t, mux, "PUT", strings.Repeat("a", 56), putBody(many(1)), 200)
	secretCall(t, mux, "PUT", strings.Repeat("a", 57), putBody(many(1)), 400)
	for _, bad := range []string{"Upper", "under_score", "a.b", "%20", "b-c", "-lead", "trail-", "a--b"} {
		secretCall(t, mux, "PUT", bad, putBody(many(1)), 400)
		secretCall(t, mux, "GET", bad, "", 400)
	}
	secretCall(t, mux, "GET", "unknownok", "", 404)
	if v := liveSecret(d, "x-link-over"); v != nil {
		t.Fatal("a refused put stored a Secret")
	}
	if v := liveSecret(d, "x-link-many"); v != nil {
		t.Fatal("a refused put stored a Secret")
	}
}

// A program never touches a Secret it did not make: an operator's of the
// same name, or one made by a program whose name makes the same Secret name.
func TestProgramSecretOwnership(t *testing.T) {
	d := secretNode(t)
	_, mux := keysFixture(t, d, "a", false)
	_, longer := keysFixture(t, d, "a-b", false)
	_, plain := keysFixture(t, d, "plain", false)

	// An operator made x-a-ops.
	self := d.Node().Self()
	if _, err := d.WriteSecret("x-a-ops", secretInput{Nodes: nodesOf(self), Data: map[string][]byte{"k": []byte("operator")}}); err != nil {
		t.Fatal(err)
	}
	before := digestOf(liveSecret(d, "x-a-ops"))
	secretCall(t, mux, "PUT", "ops", putBody(map[string][]byte{"k": []byte("program")}), 403)
	secretCall(t, mux, "DELETE", "ops", "", 403)
	secretCall(t, mux, "GET", "ops", "", 404)
	if digestOf(liveSecret(d, "x-a-ops")) != before {
		t.Fatal("a program changed an operator's Secret")
	}
	if got, err := d.RevealSecret("", "x-a-ops"); err != nil || string(got.Data["k"]) != "operator" {
		t.Fatalf("operator Secret: %v", err)
	}

	// Program a with bc and program a-b with c cannot collide: with no hyphen
	// in a name, the last hyphen is the separator. Program a's b-c, the old
	// collision, is a 400.
	secretCall(t, mux, "PUT", "b-c", putBody(map[string][]byte{"k": []byte("x")}), 400)
	if a := secretCall(t, mux, "PUT", "bc", putBody(map[string][]byte{"k": []byte("a's")}), 200); a.Name != "x-a-bc" {
		t.Fatalf("a's Secret is %q", a.Name)
	}
	if ab := secretCall(t, longer, "PUT", "c", putBody(map[string][]byte{"k": []byte("a-b's")}), 200); ab.Name != "x-a-b-c" {
		t.Fatalf("a-b's Secret is %q", ab.Name)
	}
	if got := secretCall(t, mux, "GET", "bc", "", 200); got.Values["k"] != b64([]byte("a's")) {
		t.Fatalf("a's Secret changed: %+v", got)
	}
	if got := secretCall(t, longer, "GET", "c", "", 200); got.Values["k"] != b64([]byte("a-b's")) {
		t.Fatalf("a-b's Secret changed: %+v", got)
	}
	// Neither reaches the other's through its own name.
	secretCall(t, mux, "GET", "c", "", 404)
	secretCall(t, longer, "GET", "bc", "", 404)

	// A role without secrets: true.
	apply(t, d, man(object.KindExternalProgram, "nogrant", map[string]any{}),
		man(object.KindStoreAccess, "nogrant", map[string]any{"program": "nogrant", "read": []string{"Status"}}))
	v, err := d.committed(object.KindStoreAccess, "nogrant")
	if err != nil {
		t.Fatal(err)
	}
	nogrant := d.storeMux(context.Background(), receive.StoreRole{Name: "nogrant", UID: v.Object.Metadata.UID, Program: "nogrant"})
	for _, c := range []struct{ method, body string }{{"PUT", putBody(map[string][]byte{"k": {1}})}, {"GET", ""}, {"DELETE", ""}} {
		secretCall(t, nogrant, c.method, "any", c.body, 403)
	}
	_ = plain

	// Revoking the role ends access.
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindStoreAccess, Name: "a"}}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ method, body string }{{"PUT", putBody(map[string][]byte{"k": {1}})}, {"GET", ""}, {"DELETE", ""}} {
		secretCall(t, mux, c.method, "bc", c.body, 403)
	}
}

// A Secret goes when its Program does, once the node's sweep runs; a Program
// that is only staged keeps its Secret, and so does one that is still there.
func TestProgramSecretSweep(t *testing.T) {
	d := secretNode(t)
	_, mux := keysFixture(t, d, "link", false)
	apply(t, d, prog("other", "/bin/true"))
	apply(t, d, man(object.KindExternalProgram, "ext", map[string]any{}),
		man(object.KindStoreAccess, "ext", map[string]any{"program": "ext", "secrets": true}))
	extRole := func() receive.StoreRole {
		v, err := d.committed(object.KindStoreAccess, "ext")
		if err != nil {
			t.Fatal(err)
		}
		return receive.StoreRole{Name: "ext", UID: v.Object.Metadata.UID, Program: "ext"}
	}()
	extMux := d.storeMux(context.Background(), extRole)
	secretCall(t, mux, "PUT", "one", putBody(map[string][]byte{"k": {1}}), 200)
	secretCall(t, extMux, "PUT", "two", putBody(map[string][]byte{"k": {2}}), 200)
	d.sweepStatus()
	if liveSecret(d, "x-link-one") == nil || liveSecret(d, "x-ext-two") == nil {
		t.Fatal("the sweep removed the Secret of a Program that is there")
	}

	// link's Program and role go: the Secret goes with the next sweep, the
	// other program's stays.
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindStoreAccess, Name: "link"}, {Kind: object.KindExternalProgram, Name: "link"}}); err != nil {
		t.Fatal(err)
	}
	d.sweepStatus()
	if liveSecret(d, "x-link-one") != nil {
		t.Fatal("the Secret of a deleted Program is still live")
	}
	if liveSecret(d, "x-ext-two") == nil {
		t.Fatal("the sweep removed the Secret of another Program")
	}

	// An operator's Secret is not the sweep's, whatever it is called.
	if _, err := d.WriteSecret("x-gone-ops", secretInput{Nodes: nodesOf(d.Node().Self()), Data: map[string][]byte{"k": {3}}}); err != nil {
		t.Fatal(err)
	}
	d.sweepStatus()
	if liveSecret(d, "x-gone-ops") == nil {
		t.Fatal("the sweep removed an operator's Secret")
	}
}

// A Program that is staged, not yet committed, keeps its Secret, and the
// Secret goes once the Program does. Staged or committed does not matter to
// the first half, which is what makes it independent of the daemon's loop
// committing staged objects.
func TestProgramSecretKeptWhileStaged(t *testing.T) {
	d := secretNode(t)
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{}`), Metadata: object.Metadata{Name: "ghost"}}
	if err := d.stage(o, false); err != nil {
		t.Fatal(err)
	}
	d.secretMu.Lock()
	_, err := d.sealSecret("x-ghost-k", &secretInput{Program: "ghost", Data: map[string][]byte{"k": {1}}})
	d.secretMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	d.sweepLocalSecrets()
	d.sweepStatus()
	if liveSecret(d, "x-ghost-k") == nil {
		t.Fatal("the Secret of a Program that is only staged was swept")
	}
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindExternalProgram, Name: "ghost"}}); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the Secret of the deleted Program to be swept", func() bool {
		d.sweepLocalSecrets()
		return liveSecret(d, "x-ghost-k") == nil
	})
}

// The Secrets programs made lapse with the node: they are not in the Leave
// inventory, an operator's are, and a leaving node serves nothing of them.
func TestProgramSecretLeavesNoInventory(t *testing.T) {
	d := secretNode(t)
	_, mux := keysFixture(t, d, "link", false)
	self := d.Node().Self()
	secretCall(t, mux, "PUT", "mine", putBody(map[string][]byte{"k": {1}}), 200)
	secretCall(t, mux, "PUT", "gone", putBody(map[string][]byte{"k": {1}}), 200)
	secretCall(t, mux, "DELETE", "gone", "", 200)
	if _, err := d.WriteSecret("ops", secretInput{Nodes: nodesOf(self), Data: map[string][]byte{"k": {2}}}); err != nil {
		t.Fatal(err)
	}
	opDigest := digestOf(liveSecret(d, "ops"))

	ex, err := d.Node().Engine().PrepareLeave()
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, env := range ex.Inventory {
		v, err := object.ParseStored(env)
		if err != nil {
			t.Fatal(err)
		}
		if v.Object.Kind == object.KindSecret {
			names = append(names, v.Object.Metadata.Name)
			if v.Digest.String() != opDigest {
				t.Fatalf("Secret %s in the inventory", v.Object.Metadata.Name)
			}
		}
	}
	if len(names) != 1 || names[0] != "ops" {
		t.Fatalf("inventory Secrets %v", names)
	}
	// The Secret itself is still stored: it lapses, it is not removed here.
	if liveSecret(d, "x-link-mine") == nil {
		t.Fatal("the Secret was removed by preparing the Leave")
	}
	for _, c := range storeWrites[len(storeWrites)-3:] {
		secretCall(t, mux, c.method, "mine", c.body, 403)
	}
}

// An operator cannot widen a Secret a program made: it would stay marked as
// the program's (swept with it, left out of the Leave inventory) while sealed
// to other members. Revealing, replacing the values and deleting stay allowed.
func TestOperatorCannotWidenProgramSecret(t *testing.T) {
	d := secretNode(t)
	_, mux := keysFixture(t, d, "link", false)
	secretCall(t, mux, "PUT", "key", putBody(map[string][]byte{"k": {1}}), 200)
	other := "ed25519:" + strings.Repeat("A", 43)
	for _, in := range []secretInput{
		{Nodes: nodesOf(d.Node().Self(), other)},
		{Programs: &[]string{"link", "more"}},
	} {
		if _, err := d.WriteSecret("x-link-key", in); err == nil {
			t.Fatalf("widened a program's Secret with %+v", in)
		}
	}
	if v := liveSecret(d, "x-link-key"); v == nil || v.Object.Metadata.Annotations[object.AnnBy] != "local:link" {
		t.Fatal("the Secret changed")
	}
	if _, err := d.WriteSecret("x-link-key", secretInput{Data: map[string][]byte{"k": {2}}}); err != nil {
		t.Fatalf("replacing values: %v", err)
	}
	if got := secretCall(t, mux, "GET", "key", "", 200); got.Values["k"] != b64([]byte{2}) {
		t.Fatalf("after operator replace %+v", got)
	}
}

func TestProgramSecretClient(t *testing.T) {
	d := secretNode(t)
	keysFixture(t, d, "link", false)
	c := sdkstore.NewSocket(filepath.Join(d.programDir("link"), sdkstore.Socket))
	defer c.Close()
	ctx := context.Background()
	name, epoch, err := c.PutSecret(ctx, "wg", map[string][]byte{"key": []byte("k1")})
	if err != nil || name != "x-link-wg" || epoch == "" {
		t.Fatalf("put %q %q %v", name, epoch, err)
	}
	values, got, err := c.GetSecret(ctx, "wg")
	if err != nil || got != epoch || string(values["key"]) != "k1" {
		t.Fatalf("get %v %q %v", values, got, err)
	}
	if _, _, err := c.GetSecret(ctx, "nope"); !sdkstore.IsCode(err, "no-target") {
		t.Fatalf("get missing: %v", err)
	}
	if _, _, err := c.PutSecret(ctx, "Bad", map[string][]byte{"key": []byte("k")}); !sdkstore.IsCode(err, "bad-request") {
		t.Fatalf("put bad name: %v", err)
	}
	if _, err := c.DeleteSecret(ctx, "wg"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteSecret(ctx, "wg"); !sdkstore.IsCode(err, "no-target") {
		t.Fatalf("delete missing: %v", err)
	}
}
