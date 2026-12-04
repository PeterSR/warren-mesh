package daemon

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/burrowproof"
	"github.com/warren-mesh/warren-mesh/internal/object"
)

// The proof endpoint signs only for an active member with its install
// committed, and what it signs verifies against this node's mesh and key.
func TestBurrowProofFromFinishedInstall(t *testing.T) {
	d := start(t, tmp(t))
	mux := d.controlMux()
	nonce, _ := burrowproof.NewNonce()
	inviter := "ed25519:1oKXnZdm46yLPZbIekRVALEnVcbcAjU30jiTI66DmR0"
	post := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/v1/control/burrow-proof", strings.NewReader(body)))
		return w
	}
	good := `{"nonce":"` + nonce + `","target":"admin@host","inviter":"` + inviter + `"}`
	if w := post(good); w.Code != http.StatusConflict {
		t.Fatalf("a node in no mesh proved its key: %d %s", w.Code, w.Body)
	}
	if err := d.node.Init("alpha"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	for _, bad := range []string{
		`{"nonce":"` + strings.ToUpper(nonce) + `","target":"admin@host","inviter":"` + inviter + `"}`,
		`{"nonce":"` + nonce + `","target":"a\nb","inviter":"` + inviter + `"}`,
		`{"nonce":"` + nonce + `","target":"admin@host","inviter":"ed25519:x"}`,
		`{"nonce":"` + nonce + `","target":"admin@host","inviter":"` + inviter + `","extra":1}`,
	} {
		if w := post(bad); w.Code != http.StatusBadRequest {
			t.Errorf("%s: %d", bad, w.Code)
		}
	}
	// An object still staged means the install is not committed. The loop
	// retries committing staged objects (under changeMu) while the node is
	// in a mesh; hold it off until the refusal has been seen.
	func() {
		d.changeMu.Lock()
		defer d.changeMu.Unlock()
		o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{}`), Metadata: object.Metadata{Name: "p"}}
		if err := d.stage(o, false); err != nil {
			t.Fatal(err)
		}
		if st := d.Status(); st.Staged != 1 {
			t.Fatalf("staged %d, want 1", st.Staged)
		}
		if w := post(good); w.Code != http.StatusConflict {
			t.Fatalf("a node with staged objects proved its key: %d %s", w.Code, w.Body)
		}
	}()
	d.joined()
	w := post(good)
	if w.Code != http.StatusOK {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	var answer struct{ Key, Mesh, Signature string }
	if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if answer.Key != d.node.Self() || answer.Mesh != d.node.Mesh() ||
		!burrowproof.Verify(answer.Key, answer.Signature, d.node.Mesh(), "admin@host", inviter, nonce) {
		t.Fatalf("the proof does not verify: %+v", answer)
	}
}
