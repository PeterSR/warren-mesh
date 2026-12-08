package daemon

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

func stateDirOf(root, name string) string { return filepath.Join(root, "s", "programs", name) }

func programProblem(d *Daemon, name string) (string, string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.programs[name].Problem, d.programs[name].Digest
}

func mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

// A Program, committed or staged, has its state directory before the
// supervisor can be told to start it. An ExternalProgram and Warren itself
// have none.
func TestProgramStateDirIsMadeBeforeStart(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	apply(t, d, prog("app", "/bin/true"), man(object.KindExternalProgram, "ext", map[string]any{}))
	dir := stateDirOf(root, "app")
	if !exists(dir) {
		t.Fatal("a staged Program has no state directory")
	}
	if p, digest := programProblem(d, "app"); p != "" || digest == "" {
		t.Fatalf("the Program is not handed to the supervisor: problem %q digest %q", p, digest)
	}
	if runtime.GOOS != "windows" {
		if m := mode(t, dir); m != 0o700 {
			t.Fatalf("state directory mode %o", m)
		}
		if m := mode(t, filepath.Dir(dir)); m != 0o700 {
			t.Fatalf("programs directory mode %o", m)
		}
	}
	if exists(stateDirOf(root, "ext")) || exists(stateDirOf(root, "warren")) {
		t.Fatal("an ExternalProgram or Warren got a state directory")
	}
	// Committing it keeps the directory and what is in it.
	marker := filepath.Join(dir, "mine")
	if err := os.WriteFile(marker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	if !exists(marker) {
		t.Fatal("committing the Program touched its state")
	}
}

// The directory is checked on every full pass: a loose mode on a directory
// we own is repaired; a symlink is left alone and the Program gets a problem
// and is not started.
func TestProgramStateDirPrivacy(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("modes do not apply")
	}
	root := tmp(t)
	d := start(t, root)
	apply(t, d, prog("app", "/bin/true"), prog("other", "/bin/true"))
	dir := stateDirOf(root, "app")
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	d.passEpoch.Add(1)
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	if m := mode(t, dir); m != 0o700 {
		t.Fatalf("a loose mode was not repaired: %o", m)
	}
	if p, digest := programProblem(d, "app"); p != "" || digest == "" {
		t.Fatalf("after the repair: problem %q digest %q", p, digest)
	}

	// Swap the directory for a link to somewhere else.
	elsewhere := tmp(t)
	other := stateDirOf(root, "other")
	if err := os.RemoveAll(other); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, other); err != nil {
		t.Fatal(err)
	}
	d.passEpoch.Add(1)
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	p, digest := programProblem(d, "other")
	if want := "state directory " + other + " is not private to the user"; p != want || digest != "" {
		t.Fatalf("problem %q (want %q) digest %q", p, want, digest)
	}
	if fi, err := os.Lstat(other); err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatal("the link was replaced")
	}
	if ents, _ := os.ReadDir(elsewhere); len(ents) != 0 {
		t.Fatal("something was made through the link")
	}
	if p, _ := programProblem(d, "app"); p != "" {
		t.Fatalf("another Program's problem spread: %q", p)
	}
	// Put a real directory back: the next full pass starts it.
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}
	d.passEpoch.Add(1)
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	if p, digest := programProblem(d, "other"); p != "" || digest == "" {
		t.Fatalf("after the fix: problem %q digest %q", p, digest)
	}
}

func commitNode(t *testing.T, d *Daemon) {
	t.Helper()
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
}

func deleteProgram(t *testing.T, d *Daemon, name string) {
	t.Helper()
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindProgram, Name: name}}); err != nil {
		t.Fatal(err)
	}
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
}

func retired(root string) []string {
	ents, _ := os.ReadDir(filepath.Join(root, "s", "programs"))
	var out []string
	for _, e := range ents {
		if strings.HasPrefix(e.Name(), ".deleted-") && !strings.HasSuffix(e.Name(), ".wait") {
			out = append(out, e.Name())
		}
	}
	return out
}

// A state directory goes when this node commits the delete, and only once
// the last instance that ran with it has ended; a Program added again starts
// empty and is not held back by the old instances.
func TestProgramStateDirGoesOnAppliedDelete(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	commitNode(t, d)
	apply(t, d, prog("app", "/bin/true"))
	dir := stateDirOf(root, "app")
	if err := os.WriteFile(filepath.Join(dir, "key"), []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	launch := supervisor.Nonce()
	if _, err := d.registerInstance(supervisor.InstanceRequest{Program: "app", Instance: "i1", Launch: launch}, ""); err != nil {
		t.Fatal(err)
	}
	running := supervisor.Status{ID: "app", Instance: "i1", Launch: launch, State: supervisor.StateRunning}
	d.instanceStatus([]supervisor.Status{running})

	deleteProgram(t, d, "app")
	if exists(dir) {
		t.Fatal("the directory kept its name after the delete")
	}
	old := retired(root)
	if len(old) != 1 || !exists(filepath.Join(root, "s", "programs", old[0], "key")) {
		t.Fatalf("the retired directory is missing or lost its content: %v", old)
	}
	d.instanceStatus([]supervisor.Status{running})
	if len(retired(root)) != 1 {
		t.Fatal("removed while the instance still ran")
	}

	// The Program comes back: an empty directory, not the old state.
	apply(t, d, prog("app", "/bin/true"))
	if !exists(dir) || exists(filepath.Join(dir, "key")) {
		t.Fatal("a re-added Program did not start with an empty directory")
	}
	// Its new instance does not hold the old directory back.
	newLaunch := supervisor.Nonce()
	if _, err := d.registerInstance(supervisor.InstanceRequest{Program: "app", Instance: "i2", Launch: newLaunch}, ""); err != nil {
		t.Fatal(err)
	}
	ended := running
	ended.State = supervisor.StateEnded
	d.instanceStatus([]supervisor.Status{ended})
	if got := retired(root); len(got) != 0 {
		t.Fatalf("the old directory waited for the new instance: %v", got)
	}
	if !exists(dir) {
		t.Fatal("the new directory went with the old one")
	}
}

// With no instance alive the first status report after a start removes the
// directory a delete retired.
func TestProgramStateDirGoesAtStartWithNoInstance(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	commitNode(t, d)
	apply(t, d, prog("app", "/bin/true"))
	deleteProgram(t, d, "app")
	if len(retired(root)) != 1 {
		t.Fatalf("not retired: %v", retired(root))
	}
	d.instanceStatus(nil)
	if got := retired(root); len(got) != 0 {
		t.Fatalf("not swept: %v", got)
	}
}

// A rollback (the newest generation moves back), a stage that is dropped, a
// Program deleted and staged again, and an ExternalProgram named alike delete
// nothing.
func TestProgramStateDirKeptWhenNothingWasDeleted(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	// A dropped stage: the node has no mesh yet.
	apply(t, d, prog("staged", "/bin/true"))
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindProgram, Name: "staged"}}); err != nil {
		t.Fatal(err)
	}
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	d.instanceStatus(nil)
	if !exists(stateDirOf(root, "staged")) {
		t.Fatal("dropping a stage removed the directory")
	}

	commitNode(t, d)
	apply(t, d, prog("app", "/bin/true"))
	key := filepath.Join(stateDirOf(root, "app"), "key")
	if err := os.WriteFile(key, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	// From here the passes are driven by hand: the loop is stopped (a pass
	// checks the context first) and any pass in flight is waited out.
	d.stop()
	d.recMu.Lock()
	stopped := d.ctx.Err() != nil
	d.recMu.Unlock()
	if !stopped {
		t.Fatal("the daemon is still running passes")
	}
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindProgram, Name: "app"}}); err != nil {
		t.Fatal(err)
	}
	gen, err := d.node.Store().LastGen()
	if err != nil {
		t.Fatal(err)
	}
	// A rollback: the database is now older than the newest generation this
	// run scanned, so the delete is in a generation below delGen.
	d.stateMu.Lock()
	d.delGen = gen + 10
	d.stateMu.Unlock()
	d.retireDeleted(gen)
	d.stateMu.Lock()
	moved := d.delGen
	d.stateMu.Unlock()
	if moved != gen {
		t.Fatalf("delGen %d did not follow the rollback to %d", moved, gen)
	}
	if !exists(key) || len(retired(root)) != 0 {
		t.Fatal("a pass whose generation was below delGen removed state")
	}
	// The same range scanned from before the delete retires it.
	d.stateMu.Lock()
	d.delGen = gen - 1
	d.stateMu.Unlock()
	d.retireDeleted(gen)
	if exists(key) || len(retired(root)) != 1 {
		t.Fatalf("the delete was not retired: %v", retired(root))
	}
}

// The delete is scanned on a later pass than the one that committed it (here
// delGen is put back), and by then a Program of the name is staged: it keeps
// its directory.
func TestProgramStateDirKeptWhileStagedAgain(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	commitNode(t, d)
	apply(t, d, prog("app", "/bin/true"))
	if _, err := d.Delete(context.Background(), "", []ObjectRef{{Kind: object.KindProgram, Name: "app"}}); err != nil {
		t.Fatal(err)
	}
	d.instanceStatus(nil) // the retired directory goes
	gen, err := d.node.Store().LastGen()
	if err != nil {
		t.Fatal(err)
	}
	o := object.Object{APIVersion: object.GroupWarren, Kind: object.KindProgram, Spec: []byte(`{"path":"/bin/true"}`), Metadata: object.Metadata{Name: "app"}}
	if err := d.stage(o, false); err != nil {
		t.Fatal(err)
	}
	if err := d.reconcile(); err != nil { // makes the directory of the staged Program
		t.Fatal(err)
	}
	key := filepath.Join(stateDirOf(root, "app"), "key")
	if err := os.WriteFile(key, []byte("k"), 0o600); err != nil {
		t.Fatal(err)
	}
	d.stateMu.Lock()
	d.delGen = gen - 1
	d.stateMu.Unlock()
	if err := d.reconcile(); err != nil {
		t.Fatal(err)
	}
	d.instanceStatus(nil)
	if !exists(key) {
		t.Fatal("a Program staged again lost its state")
	}
}
