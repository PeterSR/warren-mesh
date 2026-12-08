package daemon

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

// An instance that ended while Warren was not running leaves its secrets/
// behind (on disk, under the /tmp fallback). The first status report after
// Warren starts removes every instance directory that is neither reported
// nor registered; a registered one stays.
func TestStaleInstanceSecretsRemovedAtFirstStatus(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	apply(t, d, man(object.KindExternalProgram, "kept", map[string]any{}))
	dir := filepath.Join(root, "r", "programs", "kept")
	stale := filepath.Join(dir, "i7", "secrets", "db", "password")
	live := filepath.Join(dir, "i8", "secrets", "db", "password")
	for _, f := range []string{stale, live} {
		if err := os.MkdirAll(filepath.Dir(f), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte("hunter2"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	d.instanceStatus([]supervisor.Status{{ID: "kept", Instance: "i8", State: supervisor.StateRunning}})
	if exists(filepath.Join(dir, "i7")) {
		t.Error("the secrets of an instance that ended while Warren was down survived its first status report")
	}
	if !exists(live) {
		t.Error("the secrets of a reported instance were removed")
	}
}

// An instance directory goes only when the supervisor reports the
// instance ended. Missing from a report (a supervisor that restarted mid
// stop and has not reported it yet) or stopping, it stays: its process may
// still run and need its in.sock and secrets.
func TestInstanceDirRemovedOnlyOnEnded(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	apply(t, d, prog("app", "/bin/true"))
	launch := supervisor.Nonce()
	if _, err := d.registerInstance(supervisor.InstanceRequest{Program: "app", Instance: "i2", Launch: launch}, ""); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "r", "programs", "app", "i2")
	running := supervisor.Status{ID: "app", Instance: "i2", Launch: launch, State: supervisor.StateRunning}
	d.instanceStatus([]supervisor.Status{running})
	d.instanceStatus([]supervisor.Status{{ID: "app", State: supervisor.StateStarting}})
	if !exists(dir) {
		t.Fatal("an instance missing from a report lost its directory")
	}
	stopping := running
	stopping.State = supervisor.StateStopping
	d.instanceStatus([]supervisor.Status{stopping})
	if !exists(dir) {
		t.Fatal("a stopping instance lost its directory")
	}
	// An ended report of another launch is not this instance's.
	other := running
	other.State, other.Launch = supervisor.StateEnded, supervisor.Nonce()
	d.instanceStatus([]supervisor.Status{other})
	if !exists(dir) {
		t.Fatal("the ended report of another launch removed the instance directory")
	}
	ended := running
	ended.State = supervisor.StateEnded
	d.instanceStatus([]supervisor.Status{ended})
	if exists(dir) {
		t.Fatal("an ended instance kept its directory")
	}
	// Reported again (Warren's answer was lost): nothing happens.
	d.instanceStatus([]supervisor.Status{ended})
}

// A deleted program's directory stays while an instance of it is known, so
// a process that takes its stop timeout keeps its instance directory, and
// goes on the reconcile pass after the instance ended.
func TestDeletedProgramDirWaitsForItsInstances(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	apply(t, d, prog("app", "/bin/true"))
	launch := supervisor.Nonce()
	if _, err := d.registerInstance(supervisor.InstanceRequest{Program: "app", Instance: "i1", Launch: launch}, ""); err != nil {
		t.Fatal(err)
	}
	d.instanceStatus([]supervisor.Status{{ID: "app", Instance: "i1", Launch: launch, State: supervisor.StateRunning}})
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{object.KindProgram, "app"}}); err != nil {
		t.Fatal(err)
	}
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "r", "programs", "app")
	if !exists(filepath.Join(dir, "i1")) {
		t.Fatal("the instance directory of a deleted program went while its process was stopping")
	}
	d.instanceStatus([]supervisor.Status{{ID: "app", Instance: "i1", Launch: launch, State: supervisor.StateStopping}})
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(dir, "i1")) {
		t.Fatal("the instance directory of a deleted program went while its process was stopping")
	}
	d.instanceStatus([]supervisor.Status{{ID: "app", Instance: "i1", Launch: launch, State: supervisor.StateEnded}})
	testwait.For(t, "the deleted program's directory to go", func() bool {
		if err := d.reconcile(); err != nil {
			t.Fatal(err)
		}
		return !exists(dir)
	})
}

// An ignored ended report (another launch) leaves no pending entry for an
// instance that was never reported running, and a failed secret write of an
// instance no report lists is dropped instead of retried.
func TestEndedInstanceLeavesNoSecretWrites(t *testing.T) {
	d := start(t, tmp(t))
	apply(t, d, prog("app", "/bin/true"))
	// The first status report sweeps only once a reconcile pass has read the
	// programs; the retry half below needs that sweep.
	testwait.For(t, "a reconcile pass to read the programs", d.programsKnown)
	d.instanceStatus([]supervisor.Status{{ID: "app", State: supervisor.StateStarting}})
	if _, err := d.registerInstance(supervisor.InstanceRequest{Program: "app", Instance: "i7", Launch: supervisor.Nonce()}, ""); err != nil {
		t.Fatal(err)
	}
	d.instanceStatus([]supervisor.Status{{ID: "app", Instance: "i7", Launch: supervisor.Nonce(), State: supervisor.StateEnded}})
	d.instanceMu.Lock()
	pending, swept := len(d.instancePending), d.instancesSwept
	d.instanceMu.Unlock()
	if pending != 0 {
		t.Fatalf("%d pending entries left by an ignored ended report", pending)
	}
	if !swept {
		t.Fatal("the first status report after the programs were read did not sweep")
	}
	key := instanceKey{"app", "i7"}
	d.secrets.files.Lock()
	d.secrets.failed = map[instanceKey]*writeFailure{key: {err: "boom"}}
	d.secrets.files.Unlock()
	d.retrySecretFiles()
	d.secrets.files.Lock()
	left := len(d.secrets.failed)
	d.secrets.files.Unlock()
	if left != 0 {
		t.Fatal("a failed write of an instance no report lists was kept for retry")
	}
}
