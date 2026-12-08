package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func TestStagedObjectsSurviveTheirOwnCommit(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	ms := []Manifest{man(object.KindExternalProgram, "tcp", map[string]any{}), man(object.KindLink, "tcp", map[string]any{"program": "tcp"})}
	for i := 0; i < 60; i++ {
		ms = append(ms, man(object.KindExternalProgram, fmt.Sprintf("p%d", i), map[string]any{}))
	}
	apply(t, d, ms...)
	programs := filepath.Join(root, "r", "programs")
	marker := filepath.Join(programs, "p0", "dial.sock")
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	linkSock := filepath.Join(programs, "tcp", "link.sock")
	before, err := os.Stat(linkSock)
	if err != nil {
		t.Fatal(err)
	}
	intact := func() error {
		if _, err := os.Stat(marker); err != nil {
			return fmt.Errorf("a staged program's directory was removed: %v", err)
		}
		if now, err := os.Stat(linkSock); err != nil || !os.SameFile(before, now) {
			return fmt.Errorf("link.sock was recreated or removed: %v", err)
		}
		return nil
	}
	// The node is a member now but its staged objects are not committed yet:
	// whatever the loop reconciles in between must keep them true.
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	if err := intact(); err != nil {
		t.Fatal(err)
	}
	var bad atomic.Value
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := d.reconcile(); err != nil {
				bad.Store(err)
			}
			if err := intact(); err != nil {
				bad.Store(err)
			}
		}
	}()
	err = d.flushStaged()
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if e := bad.Load(); e != nil {
		t.Fatal(e)
	}
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	if err := intact(); err != nil {
		t.Fatal(err)
	}
	if staged, _ := d.staged(); len(staged) != 0 {
		t.Fatalf("%d staged objects left", len(staged))
	}
	if objs, _ := d.Objects(object.KindExternalProgram, "", ""); len(objs) != 61 {
		t.Fatalf("committed %d programs", len(objs))
	}
}

func TestLeftoverStagedObjectStaysGone(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	apply(t, d, man(object.KindExternalProgram, "p", map[string]any{}))
	// A staged leftover of an earlier flush that did not finish.
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{}`), Metadata: object.Metadata{Name: "p"}}
	if err := d.stage(o, false); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindExternalProgram, Name: "p"}}); err != nil {
		t.Fatal(err)
	}
	d.Close()
	d2 := start(t, root)
	if objs, _ := d2.Objects(object.KindExternalProgram, "p", ""); len(objs) != 0 {
		t.Fatalf("a deleted program came back from staging: %+v", objs)
	}
	if staged, _ := d2.staged(); len(staged) != 0 {
		t.Fatalf("staged leftovers: %d", len(staged))
	}
}

func TestApplyBeatsStagedLeftover(t *testing.T) {
	d := start(t, tmp(t))
	apply(t, d, prog("p", "/bin/old"))
	// The node became a member but the flush has not run yet.
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	apply(t, d, prog("p", "/bin/new"))
	if err := d.flushStaged(); err != nil {
		t.Fatal(err)
	}
	v, err := d.committed(object.KindProgram, "p")
	if err != nil || !strings.Contains(string(v.Object.Spec), "/bin/new") {
		t.Fatalf("the staged older version replaced the applied one: %v %v", v, err)
	}
}

func TestLoopRetriesStagedObjects(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{}`), Metadata: object.Metadata{Name: "late"}}
	if err := d.stage(o, false); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the loop to commit the staged object", func() bool {
		_, err := d.committed(object.KindExternalProgram, "late")
		return err == nil
	})
}

func TestRefusedStagedObjectIsIsolated(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	bad := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{"nope":1}`), Metadata: object.Metadata{Name: "a-bad"}}
	good := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{}`), Metadata: object.Metadata{Name: "z-good"}}
	for _, o := range []object.Object{bad, good} {
		if err := d.stage(o, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.flushStaged(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.committed(object.KindExternalProgram, "z-good"); err != nil {
		t.Fatalf("a refused object held up the next one: %v", err)
	}
	if staged, _ := d.staged(); len(staged) != 1 {
		t.Fatalf("the refused object should stay staged: %d", len(staged))
	}
}

func TestStaleStagedRowDropped(t *testing.T) {
	d := start(t, tmp(t))
	apply(t, d, prog("p", "/bin/old"))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	// Something else commits the identity before the flush ran (a request
	// from another member, here a direct publish).
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/newer"}`),
		Metadata: object.Metadata{Name: "p", Scope: d.node.Self()}}
	if _, err := d.node.Engine().Publish(o, false); err != nil {
		t.Fatal(err)
	}
	if err := d.flushStaged(); err != nil {
		t.Fatal(err)
	}
	v, err := d.committed(object.KindProgram, "p")
	if err != nil || !strings.Contains(string(v.Object.Spec), "/bin/newer") {
		t.Fatalf("a staged leftover overrode a newer commit: %v %v", v, err)
	}
	if rows, _ := d.node.Store().MetaByPrefix(stagedPrefix); len(rows) != 0 {
		t.Fatalf("the stale row stayed: %d", len(rows))
	}
}

// A store error while judging a staged row must neither drop the row nor be
// read as "nothing committed": the row stays and the error surfaces.
func TestStoreErrorKeepsStagedChange(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	apply(t, d, prog("p", "/bin/committed"))
	boom := errors.New("injected store fault")
	fault := func(string) (*store.Committed, error) { return nil, boom }
	// The daemon's loop commits a live staged row as soon as it sees one, which
	// is right but would take the row out from under this test. It flushes
	// under changeMu, so holding that from the staging until the fault is in
	// place means the loop meets the row only with the fault, which keeps it.
	d.changeMu.Lock()
	// Staged over a committed version, so the row carries a real base digest.
	err := d.stage(object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/staged"}`),
		Metadata: object.Metadata{Name: "p"}}, false)
	d.committedRow.Store(&fault)
	d.changeMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.staged(); !errors.Is(err, boom) {
		t.Fatalf("staged hid the store error: %v", err)
	}
	if err := d.flushStaged(); !errors.Is(err, boom) {
		t.Fatalf("flushStaged hid the store error: %v", err)
	}
	if err := d.stage(object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/x"}`),
		Metadata: object.Metadata{Name: "q"}}, false); !errors.Is(err, boom) {
		t.Fatalf("stage hid the store error: %v", err)
	}
	// With the fault gone the loop may commit the row, so look before it can.
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	d.committedRow.Store(nil)
	staged, err := d.staged()
	if err != nil || len(staged) != 1 || !strings.Contains(string(staged[0].Spec), "/bin/staged") {
		t.Fatalf("the staged change was lost: %v %v", staged, err)
	}
}

// A row that went stale is dropped by the loop too, even when it is the only
// one: staged() hides stale rows, so the loop must look at the raw rows, or
// the row lingers until a prune makes it look current again.
func TestLoopDropsLoneStaleRow(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	apply(t, d, prog("p", "/bin/one"))
	if err := d.stage(object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/staged"}`),
		Metadata: object.Metadata{Name: "p"}}, false); err != nil {
		t.Fatal(err)
	}
	newer := object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/newer"}`),
		Metadata: object.Metadata{Name: "p", Scope: d.node.Self()}}
	if _, err := d.node.Engine().Publish(newer, false); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the loop to drop the stale row", func() bool {
		rows, err := d.node.Store().MetaByPrefix(stagedPrefix)
		return err == nil && len(rows) == 0
	})
	v, err := d.committed(object.KindProgram, "p")
	if err != nil || !strings.Contains(string(v.Object.Spec), "/bin/newer") {
		t.Fatalf("the newer commit was overridden: %v %v", v, err)
	}
}

// One unreadable staged row beside a stale row and a live one: the stale row
// is dropped, the live one is committed, and the bad one is skipped and kept.
func TestPoisonedStagedRowDoesNotStopTheOthers(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	apply(t, d, prog("stale", "/bin/one"))
	if err := d.stage(object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/staged"}`),
		Metadata: object.Metadata{Name: "stale"}}, false); err != nil {
		t.Fatal(err)
	}
	newer := object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/newer"}`),
		Metadata: object.Metadata{Name: "stale", Scope: d.node.Self()}}
	if _, err := d.node.Engine().Publish(newer, false); err != nil {
		t.Fatal(err)
	}
	poison := stagedPrefix + object.KindProgram + "/poison"
	if _, err := d.node.Store().Commit(&store.Mutation{Meta: map[string]string{poison: "{not json"}}); err != nil {
		t.Fatal(err)
	}
	live := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{}`), Metadata: object.Metadata{Name: "live"}}
	if err := d.stage(live, false); err != nil {
		t.Fatal(err)
	}
	if err := d.flushStaged(); err != nil {
		t.Fatalf("a bad row stopped the flush: %v", err)
	}
	if _, err := d.committed(object.KindExternalProgram, "live"); err != nil {
		t.Fatalf("the live row was not committed: %v", err)
	}
	rows, err := d.node.Store().MetaByPrefix(stagedPrefix)
	if err != nil || len(rows) != 1 || rows[object.KindProgram+"/poison"] == "" {
		t.Fatalf("expected only the poisoned row to remain: %v %v", rows, err)
	}
	if _, err := d.staged(); err != nil {
		t.Fatalf("staged failed on a bad row: %v", err)
	}
	// Status names it apart and does not count it as pending, so nothing
	// that waits for Staged to reach 0 waits on it forever.
	st := d.Status()
	if st.Staged != 0 || len(st.StagedUnreadable) != 1 || st.StagedUnreadable[0] != object.KindProgram+"/poison" {
		t.Fatalf("status: staged %d, unreadable %v", st.Staged, st.StagedUnreadable)
	}
	// A delete that names a missing object too changes nothing.
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindProgram, Name: "poison"}, {Kind: object.KindProgram, Name: "nothing-here"}}); err == nil {
		t.Fatal("a delete of a missing object succeeded")
	}
	if rows, _ := d.node.Store().MetaByPrefix(stagedPrefix); rows[object.KindProgram+"/poison"] == "" {
		t.Fatal("the unreadable row was dropped by a delete that failed")
	}
	// The operator drops it with delete.
	ch, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindProgram, Name: "poison"}})
	if err != nil || len(ch) != 1 || ch[0].Outcome != "dropped" {
		t.Fatalf("delete of the unreadable row: %v %v", ch, err)
	}
	if rows, _ := d.node.Store().MetaByPrefix(stagedPrefix); len(rows) != 0 {
		t.Fatalf("rows left: %v", rows)
	}
	if st := d.Status(); len(st.StagedUnreadable) != 0 {
		t.Fatalf("still reported: %v", st.StagedUnreadable)
	}
}
