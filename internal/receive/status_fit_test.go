package receive

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Only a Status Warren publishes is shrunk to be signed. One a local program
// wrote through the store API is published as written when it fits and
// refused when it does not: it is never silently rewritten.
func TestOnlyWarrensOwnStatusIsShrunk(t *testing.T) {
	e := newEngine(t, time.Now())
	if err := e.Genesis("node"); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"state": "running", "pad": strings.Repeat("z", 230<<10)})
	if len(body) <= object.StatusBodyBudget || len(body) >= object.MaxPayload {
		t.Fatalf("the probe is %d bytes", len(body))
	}
	status := func(name string) object.Object {
		return object.Object{APIVersion: object.GroupWarren, Kind: object.KindStatus,
			Metadata: object.Metadata{Scope: e.Self(), Name: name}, Body: body}
	}
	// What a program wrote that is over the signing limit is refused, and
	// nothing of it is published.
	over := status("x.prog.big")
	over.Body, _ = json.Marshal(map[string]string{"state": "running", "pad": strings.Repeat("z", 300<<10)})
	if _, err := e.publishAs(over, false, "local:prog"); err == nil {
		t.Fatal("a program's oversized Status was published (shrunk?)")
	}
	if _, err := e.db.Version(object.Identity{Kind: object.KindStatus, Scope: e.Self(), Name: "x.prog.big"}.Key(), e.Self()); err == nil {
		t.Fatal("a refused Status was stored")
	}
	// A program's Status that fits is published as written, even over the
	// budget Warren holds its own Statuses to.
	fits := body
	o := status("x.prog.fits")
	if _, err := e.publishAs(o, false, "local:prog"); err != nil {
		t.Fatalf("a program's Status that fits: %v", err)
	}
	v, err := e.db.Version(object.Identity{Kind: object.KindStatus, Scope: e.Self(), Name: "x.prog.fits"}.Key(), e.Self())
	if err != nil {
		t.Fatal(err)
	}
	if blob, _ := e.db.Blob(v.Digest); len(blob.Object.Body) != len(fits) {
		t.Fatalf("a program's Status was rewritten: %d bytes became %d", len(fits), len(blob.Object.Body))
	}
	// The refresh that signs old Statuses again keeps a program's Status as it
	// was, byte for byte, and never says it was shrunk.
	shrunk := 0
	e.SetShrunkNote(func(string, int) { shrunk++ })
	if err := e.cleanStatus(e.now().Add(statusRefresh + time.Hour)); err != nil {
		t.Fatal(err)
	}
	v, err = e.db.Version(object.Identity{Kind: object.KindStatus, Scope: e.Self(), Name: "x.prog.fits"}.Key(), e.Self())
	if err != nil {
		t.Fatal(err)
	}
	if blob, _ := e.db.Blob(v.Digest); len(blob.Object.Body) != len(fits) || shrunk != 0 {
		t.Fatalf("the refresh changed a program's Status: %d bytes became %d, %d shrunk notes", len(fits), len(blob.Object.Body), shrunk)
	}
	// Warren's own is shrunk and keeps its state.
	if _, err := e.Publish(status("node.big"), false); err != nil {
		t.Fatalf("Warren's own Status was not published: %v", err)
	}
	v, err = e.db.Version(object.Identity{Kind: object.KindStatus, Scope: e.Self(), Name: "node.big"}.Key(), e.Self())
	if err != nil {
		t.Fatal(err)
	}
	blob, _ := e.db.Blob(v.Digest)
	var got object.StatusBody
	if json.Unmarshal(blob.Object.Body, &got) != nil || got.State != "running" || !strings.Contains(got.Detail, "shrunk") {
		t.Fatalf("%s", blob.Object.Body)
	}
}
