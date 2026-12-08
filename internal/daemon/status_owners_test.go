package daemon

import (
	"slices"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// Every Status name prefix the grammar allows has an owner in a running
// node: a publisher of a new prefix must say which of its Statuses should
// exist, or the sweep retires them.
func TestEveryStatusPrefixHasAnOwner(t *testing.T) {
	d := start(t, tmp(t))
	owned := d.node.Engine().StatusOwnerPrefixes()
	for _, prefix := range object.StatusPrefixes() {
		if !slices.Contains(owned, prefix) {
			t.Errorf("Status prefix %q has no owner", prefix)
		}
	}
}

// ownStatusLive reports whether this node's Status name is live.
func ownStatusLive(d *Daemon, name string) bool {
	self := d.node.Self()
	id := object.Identity{Kind: object.KindStatus, Scope: self, Name: name}
	row, err := d.node.Store().Version(id.Key(), self)
	return err == nil && !row.Tomb
}

// A program's Status goes when the program does, also when nothing in
// memory recalls publishing it: a Program deleted while Warren restarted
// leaves `program.<name>` behind, and the next Warren retires it rather
// than refreshing it forever. A program's own Status (`x.<program>...`)
// goes with its program too, and a Status whose prefix has no owner goes.
func TestOwnStatusRetiredFromTheStore(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	apply(t, d, prog("app", "/bin/true"))
	testwait.For(t, "program.app to be published", func() bool { return ownStatusLive(d, "program.app") })
	e := d.node.Engine()
	self := d.node.Self()
	for _, name := range []string{"program.ghost", "x.ghost.note", "x.app.note"} {
		if _, err := e.Publish(statusObject(self, name, object.StatusBody{State: "running"}), false); err != nil {
			t.Fatal(err)
		}
	}
	testwait.For(t, "the Statuses of a program that is gone to be retired", func() bool {
		return !ownStatusLive(d, "program.ghost") && !ownStatusLive(d, "x.ghost.note")
	})
	d.sweepStatus()
	if !ownStatusLive(d, "program.app") || !ownStatusLive(d, "x.app.note") {
		t.Fatal("the Status of a program that is there was retired")
	}
	// Without an owner for its prefix, a Status goes.
	e.SetStatusOwner("x", nil)
	d.sweepStatus()
	if ownStatusLive(d, "x.app.note") {
		t.Fatal("a Status whose prefix has no owner was kept")
	}
}

// A staged Program runs, so its own Status (`x.<program>...`) is wanted
// while the Program is only staged (its commit refused and retried), as the
// `program` owner already did. A program that is neither staged nor
// committed has no wanted Status.
func TestOwnProgramStatusKeptWhileProgramIsStaged(t *testing.T) {
	d := start(t, tmp(t))
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	o := object.Object{APIVersion: "warren/v1", Kind: object.KindProgram, Metadata: object.Metadata{Name: "stagedapp"}}
	if err := d.stage(o, false); err != nil {
		t.Fatal(err)
	}
	names := []string{"x.stagedapp.health", "x.nothere.health"}
	want, err := d.wantedOwnProgramStatus(names)
	if err != nil {
		t.Fatal(err)
	}
	if !want["x.stagedapp.health"] || want["x.nothere.health"] {
		t.Fatalf("wanted %v: the staged program's Status must be kept and the unknown one not", want)
	}
	want, err = d.wantedProgramStatus([]string{"program.stagedapp"})
	if err != nil || !want["program.stagedapp"] {
		t.Fatalf("program owner: %v, %v", want, err)
	}
}
