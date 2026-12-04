package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

func TestConcurrentLocalAppliesChecked(t *testing.T) {
	d := start(t, tmp(t))
	apply(t, d, man(object.KindExternalProgram, "p", map[string]any{}))
	// Both applies pass their check before either commits, unless changes
	// are serialized.
	d.afterCheck = func() { time.Sleep(150 * time.Millisecond) } // testwait:ok deliberate delay inside the check window; the test measures serialization
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i, name := range []string{"a", "b"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = d.Apply(context.Background(), "", []Manifest{service(name, "p", nil)})
		}()
	}
	wg.Wait()
	if (errs[0] == nil) == (errs[1] == nil) {
		t.Fatalf("exactly one of two Services for one program must be accepted: %v, %v", errs[0], errs[1])
	}
	objs, _ := d.Objects(object.KindService, "", "")
	if len(objs) != 1 {
		t.Fatalf("%d Services for one program", len(objs))
	}
}

func TestApplyReportsCommittedGeneration(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	// A request from another member commits between this apply's last commit
	// and the moment it reports: the last generation is then not its own.
	d.afterCommit = func() {
		o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindExternalProgram, Spec: []byte(`{}`),
			Metadata: object.Metadata{Name: "other", Scope: d.node.Self()}}
		if _, err := d.node.Engine().Publish(o, false); err != nil {
			t.Error(err)
		}
	}
	res := apply(t, d, man(object.KindExternalProgram, "p", map[string]any{}), service("s", "p", nil))
	d.afterCommit = nil
	gens := map[uint64]bool{}
	for _, c := range res {
		id := object.Identity{Kind: c.Kind, Scope: d.node.Self(), Name: c.Name}
		row, err := d.node.Store().Committed(id.Key())
		if err != nil {
			t.Fatal(err)
		}
		if c.Generation != row.Gen {
			t.Errorf("%s/%s reported generation %d, committed in %d", c.Kind, c.Name, c.Generation, row.Gen)
		}
		gens[c.Generation] = true
	}
	if len(gens) != 2 {
		t.Errorf("two commits, generations %v", gens)
	}
}
