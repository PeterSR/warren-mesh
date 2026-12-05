package receive

import (
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"modernc.org/sqlite"
)

func newEngine(t *testing.T, now time.Time) *Engine {
	t.Helper()
	key, err := nodekey.Load(filepath.Join(t.TempDir(), "node.key"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(t.TempDir(), store.Options{Self: key.Fingerprint()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	e, err := Open(db, key, Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestListedVersionWinsAnyOrder(t *testing.T) {
	now := time.Now()
	sponsor := newEngine(t, now)
	if err := sponsor.Genesis("sponsor"); err != nil {
		t.Fatal(err)
	}
	signer := newEngine(t, now)
	if _, err := sponsor.Sponsor(signer.Self(), "leaver", "invite"); err != nil {
		t.Fatal(err)
	}
	mesh := sponsor.State().Mesh
	stamp := hlc.Time{Wall: now.UnixNano()}
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindServiceName,
		Metadata: object.Metadata{Scope: signer.Self(), Name: "kept"}, Spec: []byte("{}")}
	listed, err := signer.sign(o, false, 10, stamp, mesh)
	if err != nil {
		t.Fatal(err)
	}
	unlisted, err := signer.sign(o, false, 11, stamp, mesh)
	if err != nil {
		t.Fatal(err)
	}
	leave, err := signer.sign(manifest(object.KindLeave, signer.Self(), "node",
		object.LeaveBody{Inventory: []string{listed.Digest.String()}}), false, 1, stamp, mesh)
	if err != nil {
		t.Fatal(err)
	}
	receive := func(v *object.Version, want Outcome) {
		t.Helper()
		wire, err := object.MarshalEnvelope(v.Envelope)
		if err != nil {
			t.Fatal(err)
		}
		outcome, err := sponsor.Receive(wire)
		if err != nil || outcome != want {
			t.Fatalf("received %s: %v, %v, want %s", v.Key(), outcome, err, want)
		}
	}
	receive(unlisted, Stored)
	receive(leave, Stored)
	receive(listed, Stored)
	receive(unlisted, Refused)
	row, err := sponsor.db.Version(listed.Key(), signer.Self())
	if err != nil || row.Digest != listed.Digest.String() || !sponsor.State().Members.Allows(listed) {
		t.Fatalf("listed version did not win: %+v, %v", row, err)
	}
}

var exportTestFunction atomic.Uint64

// A second SQLite connection advances rev while Export is reading rows.
// Its newer revision must not become the cursor for the older row list.
func TestExportRevisionMatchesRowSnapshot(t *testing.T) {
	now := time.Now()
	function := "advance_export_revision_" + strconv.FormatUint(exportTestFunction.Add(1), 10)
	var writer *sql.DB
	var written bool
	if err := sqlite.RegisterScalarFunction(function, 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if !written {
			written = true
			if _, err := writer.Exec("UPDATE meta SET v=CAST(v AS INTEGER)+1 WHERE k='rev'"); err != nil {
				return nil, err
			}
		}
		return args[0], nil
	}); err != nil {
		t.Fatal(err)
	}
	e := newEngine(t, now)
	guest := newEngine(t, now)
	if err := e.Genesis("root"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Sponsor(guest.Self(), "guest", "invite"); err != nil {
		t.Fatal(err)
	}
	rev, err := e.db.Revision()
	if err != nil {
		t.Fatal(err)
	}
	writer, err = sql.Open("sqlite", filepath.Join(e.db.Dir(), "warren.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.Exec("ALTER TABLE versions RENAME TO original_versions"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Exec("CREATE VIEW versions AS SELECT key, signer, digest, seq, hlc, " + function +
		"(rev) AS rev, kind, tomb FROM original_versions"); err != nil {
		t.Fatal(err)
	}
	inc, epoch, _, _ := e.Channel(guest.Self())
	page, _, _, err := e.Export(guest.Self(), true, 0, inc, epoch, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if !written || len(page.Objects) == 0 || page.More || page.Next != rev {
		t.Fatalf("cursor covered a revision outside the row snapshot: got %d, want %d", page.Next, rev)
	}
}

// Pending requests are rescanned only when something relevant changed or a
// scheduled wake time passed.
func TestRequestScansAreIncremental(t *testing.T) {
	now := time.Now()
	e := newEngine(t, now)
	if err := e.Genesis("root"); err != nil {
		t.Fatal(err)
	}
	scans := func() uint64 {
		e.mu.Lock()
		defer e.mu.Unlock()
		return e.requestScans
	}
	if err := e.Sweep(); err != nil {
		t.Fatal(err)
	}
	base := scans()
	for range 3 {
		if err := e.Sweep(); err != nil {
			t.Fatal(err)
		}
	}
	if got := scans(); got != base {
		t.Fatalf("idle sweeps rescanned requests: %d -> %d", base, got)
	}
	if _, err := e.Publish(object.Object{APIVersion: object.GroupWarren, Kind: object.KindServiceName,
		Metadata: object.Metadata{Scope: e.Self(), Name: "svc"}, Spec: []byte("{}")}, false); err != nil {
		t.Fatal(err)
	}
	if err := e.Sweep(); err != nil {
		t.Fatal(err)
	}
	if got := scans(); got != base+1 {
		t.Fatalf("a commit did not schedule one scan: %d -> %d", base, got)
	}
	e.mu.Lock()
	e.requestWake = now.Add(-time.Second)
	e.mu.Unlock()
	if err := e.Sweep(); err != nil {
		t.Fatal(err)
	}
	if got := scans(); got != base+2 {
		t.Fatalf("a passed wake time did not schedule a scan: %d", got)
	}
	if err := e.SetRequestHold("guard"); err != nil {
		t.Fatal(err)
	}
	if got := scans(); got != base+3 {
		t.Fatalf("a hold change did not schedule a scan: %d", got)
	}
}

// A budget wake of zero (every charge left the window between the store's two
// clock reads) must not clear an earlier wake, such as a held request's
// expiry, and must schedule the rescan for now.
func TestBudgetWakeZeroKeepsEarlierWake(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	e := &Engine{now: func() time.Time { return now }}
	expiry := now.Add(time.Hour)
	e.wakeRequests(expiry)
	e.wakeRequests(e.budgetWake(time.Time{}))
	if e.requestWake.IsZero() {
		t.Fatal("a zero budget wake cleared the request wake")
	}
	if !e.requestWake.Equal(now) {
		t.Fatalf("request wake %v, want now %v: the cleared window rescans at once", e.requestWake, now)
	}
	e.wakeRequests(time.Time{})
	if !e.requestWake.Equal(now) {
		t.Fatalf("a zero time changed the wake to %v", e.requestWake)
	}
}
