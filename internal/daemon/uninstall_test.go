package daemon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// uninstallHost is one installed mesh "um" under temporary directories: a
// state directory with a seed and an install ID, a runtime directory, and a
// refs file in a library that also holds a binary only this mesh lists.
type uninstallHost struct {
	base, state, runtime, lib string
	// decoy is the LibDir the options carry: not the seed's, which must win.
	decoy  string
	seed   supervisor.Seed
	binary string
	id     string
	calls  int
}

func newUninstallHost(t *testing.T) *uninstallHost {
	t.Helper()
	root := t.TempDir()
	h := &uninstallHost{base: filepath.Join(root, "state"), lib: filepath.Join(root, "lib"), decoy: filepath.Join(root, "decoy")}
	h.state = filepath.Join(h.base, "um")
	h.runtime = filepath.Join(root, "run", "um")
	for _, d := range []string{h.state, h.runtime} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(h.runtime, "lifecycle.sock"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var err error
	if h.id, err = artifact.EnsureInstallID(h.state); err != nil {
		t.Fatal(err)
	}
	store := &artifact.Store{Dir: h.lib, Mesh: "um", State: h.state}
	content := "the warren of um"
	sum, err := fsutil.SHA256Reader(strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	path, err := store.Put(sum, "warren", strings.NewReader(content), 0)
	if err != nil {
		t.Fatal(err)
	}
	h.binary = path
	bin := supervisor.Binary{Path: path, SHA256: sum}
	h.seed = supervisor.Seed{Mesh: "um", StateDir: h.state, RuntimeDir: h.runtime, LibDir: h.lib, Token: supervisor.Nonce(),
		Supervisor: bin, Warren: supervisor.Warren{Current: bin}}
	if err := supervisor.WriteSeed(h.seed); err != nil {
		t.Fatal(err)
	}
	if err := store.AddRefs("um", "sha256:"+sum); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"node.key": "private", "warren.db": "data"} {
		if err := os.WriteFile(filepath.Join(h.state, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

func (h *uninstallHost) opts(out *bytes.Buffer) UninstallOptions {
	return UninstallOptions{Mesh: "um", StateDir: h.state, RuntimeDir: h.runtime, LibDir: h.decoy, Backup: true, Out: out,
		supervisorCall: func(context.Context, supervisor.Seed, string, string, bool) error { h.calls++; return nil }}
}

func (h *uninstallHost) archives(t *testing.T) []string {
	t.Helper()
	found, _ := filepath.Glob(filepath.Join(h.base, "um-uninstalled-*.tar.gz"))
	return found
}

func TestUninstallRemovesTheInstall(t *testing.T) {
	h := newUninstallHost(t)
	var out bytes.Buffer
	if err := Uninstall(context.Background(), h.opts(&out)); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	for _, p := range []string{h.state, h.runtime, h.binary, filepath.Join(h.lib, "refs", "um"), filepath.Join(h.base, "um.uninstall.json")} {
		if exists(p) {
			t.Errorf("%s is left", p)
		}
	}
	zips := h.archives(t)
	if len(zips) != 1 || !strings.Contains(out.String(), zips[0]) || !strings.Contains(out.String(), "private key") {
		t.Fatalf("archive %v, output:\n%s", zips, out.String())
	}
	if h.calls != 1 {
		t.Fatalf("supervisor called %d times", h.calls)
	}
	if entries, _ := os.ReadDir(h.base); len(entries) != 1 {
		t.Fatalf("base holds %v, want the archive only", entries)
	}
}

// The mesh was installed under another state directory (a different
// WARREN_STATE_DIR): asked about the default one, which has nothing, uninstall
// must not reach the live mesh through the shared library, its runtime
// directory or its binaries. A stale record of that name is all it removes.
func TestUninstallWithoutAStateDirectoryTouchesOnlyItsRecord(t *testing.T) {
	h := newUninstallHost(t)
	other := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(other, 0o700); err != nil {
		t.Fatal(err)
	}
	record := filepath.Join(other, "um.uninstall.json")
	if err := os.WriteFile(record, []byte(`{"Backup":"","Install":"abc"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	opt := h.opts(new(bytes.Buffer))
	opt.StateDir = filepath.Join(other, "um")
	if err := Uninstall(context.Background(), opt); err != nil {
		t.Fatal(err)
	}
	if exists(record) {
		t.Error("the record stays")
	}
	for _, p := range []string{h.state, h.runtime, h.binary, filepath.Join(h.lib, "refs", "um"), filepath.Join(h.lib, "refs", "um.claims"), filepath.Join(h.state, "seed.yaml")} {
		if !exists(p) {
			t.Errorf("%s was removed", p)
		}
	}
	if h.calls != 0 {
		t.Error("the supervisor was run")
	}
}

// The same mesh name installed twice under one state path (a reinstall that
// got a new ID) with the refs still the first install's: they belong to
// another install. Uninstalling this one must not fail
// after the node was stopped and the state archived, over and over. The plan
// sees it first, so the install is removed completely, the other install's
// refs and binaries stay, and the supervisor is called once.
func TestUninstallSkipsRefsOfAnotherInstall(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.Remove(artifact.InstallIDPath(h.state)); err != nil {
		t.Fatal(err)
	}
	if _, err := artifact.EnsureInstallID(h.state); err != nil { // a reinstall: a new ID
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := Uninstall(context.Background(), h.opts(&out)); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if !exists(h.binary) || !exists(filepath.Join(h.lib, "refs", "um")) {
		t.Fatal("something of the other install was removed")
	}
	if exists(h.state) || exists(h.runtime) || h.calls != 1 || len(h.archives(t)) != 1 {
		t.Fatalf("state gone=%v runtime gone=%v calls=%d archives=%v", !exists(h.state), !exists(h.runtime), h.calls, h.archives(t))
	}
	if !strings.Contains(out.String(), "belong to another install") {
		t.Fatalf("no note:\n%s", out.String())
	}
}

// A refs directory that cannot be read at all is refused by the plan, before
// the supervisor is called or anything is archived.
func TestUninstallRefusesUnreadableRefsBeforeActing(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.WriteFile(filepath.Join(h.lib, "refs", "other"), []byte("not a refs file\x00"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(h.lib, "refs", "dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := Uninstall(context.Background(), h.opts(new(bytes.Buffer))); err == nil {
		t.Fatal("no error")
	}
	if h.calls != 0 || len(h.archives(t)) != 0 || !exists(h.state) || exists(filepath.Join(h.base, "um.uninstall.json")) {
		t.Fatalf("a refused uninstall acted: calls=%d", h.calls)
	}
}

// A directory nothing marks as Warren's is never removed, locked or written
// to, however it is named: here a private directory of someone's own files.
func TestUninstallRefusesADirectoryNothingMarks(t *testing.T) {
	h := newUninstallHost(t)
	own := filepath.Join(h.base, "projects")
	if err := os.Mkdir(own, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(own, "notes.txt"), []byte("mine"), 0o600); err != nil {
		t.Fatal(err)
	}
	opt := h.opts(new(bytes.Buffer))
	opt.Mesh, opt.StateDir = "projects", own
	if err := Uninstall(context.Background(), opt); err == nil || !strings.Contains(err.Error(), "left alone") {
		t.Fatalf("err = %v", err)
	}
	entries, _ := os.ReadDir(own)
	if len(entries) != 1 || h.calls != 0 || len(h.archives(t)) != 0 {
		t.Fatalf("the directory was touched: %v", entries)
	}
	// An install ID alone is not enough either: it needs a node's marker.
	if _, err := artifact.EnsureInstallID(own); err != nil {
		t.Fatal(err)
	}
	if err := Uninstall(context.Background(), opt); err == nil || !strings.Contains(err.Error(), "left alone") {
		t.Fatalf("with an ID: err = %v", err)
	}
	if entries, _ = os.ReadDir(own); len(entries) != 2 {
		t.Fatalf("the directory was touched: %v", entries)
	}
}

func TestUninstallDryRunChangesNothing(t *testing.T) {
	h := newUninstallHost(t)
	var out bytes.Buffer
	opt := h.opts(&out)
	opt.DryRun = true
	stray := filepath.Join(h.base, ".um.removing-abc")
	if err := os.Mkdir(stray, 0o700); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadDir(h.base)
	if err := Uninstall(context.Background(), opt); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadDir(h.base)
	if len(before) != len(after) || h.calls != 0 || !exists(h.state) || !exists(h.runtime) || !exists(h.binary) || !exists(stray) {
		t.Fatalf("a dry run changed something: %v -> %v", before, after)
	}
	if exists(filepath.Join(h.state, "install.lock")) {
		t.Fatal("a dry run took the install lock")
	}
	for _, want := range []string{"stop the programs", "archive the state directory", "remove " + h.state} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("plan lacks %q:\n%s", want, out.String())
		}
	}
}

// A record left by an earlier install of this mesh name does not stand in for
// the refusal check or the archive of this one.
func TestUninstallIgnoresARecordOfAnotherInstall(t *testing.T) {
	h := newUninstallHost(t)
	record := filepath.Join(h.base, "um.uninstall.json")
	if err := os.WriteFile(record, []byte(`{"Backup":"/nowhere/old.tar.gz","Install":"00000000000000000000000000000000"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var resumed []bool
	opt := h.opts(new(bytes.Buffer))
	opt.Admit = func(_ context.Context, r bool) error { resumed = append(resumed, r); return nil }
	if err := Uninstall(context.Background(), opt); err != nil {
		t.Fatal(err)
	}
	if len(resumed) != 1 || resumed[0] {
		t.Fatalf("Admit calls %v, want one fresh ask", resumed)
	}
	if len(h.archives(t)) != 1 {
		t.Fatal("the stale record skipped the archive")
	}
}

// The refusal fires before the record is made, and a refusal leaves nothing.
func TestUninstallRefusalLeavesNothing(t *testing.T) {
	h := newUninstallHost(t)
	opt := h.opts(new(bytes.Buffer))
	opt.Admit = func(context.Context, bool) error { return errors.New("members") }
	if err := Uninstall(context.Background(), opt); err == nil || err.Error() != "members" {
		t.Fatalf("err = %v", err)
	}
	if exists(filepath.Join(h.base, "um.uninstall.json")) || h.calls != 0 || len(h.archives(t)) != 0 || !exists(h.runtime) {
		t.Fatal("a refused uninstall changed something")
	}
}

// The seed is checked first: a seed of other directories asks nothing and
// records nothing.
func TestUninstallChecksTheSeedBeforeAnythingElse(t *testing.T) {
	h := newUninstallHost(t)
	opt := h.opts(new(bytes.Buffer))
	opt.RuntimeDir = filepath.Join(filepath.Dir(h.runtime), "elsewhere")
	asked := false
	opt.Admit = func(context.Context, bool) error { asked = true; return nil }
	if err := Uninstall(context.Background(), opt); err == nil || !strings.Contains(err.Error(), "different mesh or directories") {
		t.Fatalf("err = %v", err)
	}
	if asked || exists(filepath.Join(h.base, "um.uninstall.json")) {
		t.Fatal("the seed mismatch came after the check or the record")
	}
}

// A retry after a failure past the archive does not archive again, and asks
// the refusal check as a retry.
func TestUninstallRetryArchivesOnceAndAsksAsARetry(t *testing.T) {
	h := newUninstallHost(t)
	var asked []bool
	opt := h.opts(new(bytes.Buffer))
	opt.Admit = func(_ context.Context, r bool) error { asked = append(asked, r); return nil }
	opt.afterArchive = func() error { return errors.New("disk full") }
	if err := Uninstall(context.Background(), opt); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("first run: %v", err)
	}
	if len(h.archives(t)) != 1 || !exists(h.state) {
		t.Fatal("the failed run archived wrongly or lost the state")
	}
	opt.afterArchive = nil
	var out bytes.Buffer
	opt.Out = &out
	if err := Uninstall(context.Background(), opt); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if len(h.archives(t)) != 1 {
		t.Fatalf("archives after the retry: %v", h.archives(t))
	}
	if len(asked) != 2 || asked[0] || !asked[1] {
		t.Fatalf("Admit calls %v, want a fresh ask and then a retry", asked)
	}
	if exists(h.state) || exists(filepath.Join(h.base, "um.uninstall.json")) {
		t.Fatal("the retry left the state or the record")
	}
}

// Warren holds store.lock while it runs: uninstall refuses, whatever the
// supervisor said, and neither archives nor removes.
func TestUninstallRefusesWhileWarrenHoldsTheStore(t *testing.T) {
	h := newUninstallHost(t)
	held, err := fsutil.TryLockFile(filepath.Join(h.state, "store.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := Uninstall(context.Background(), h.opts(new(bytes.Buffer))); err == nil || !strings.Contains(err.Error(), "still running") {
		t.Fatalf("err = %v", err)
	}
	if len(h.archives(t)) != 0 || !exists(h.state) || !exists(h.binary) {
		t.Fatal("a running node's state was touched")
	}
	// Without a seed too: nothing else stops it.
	if err := os.Remove(supervisor.SeedPath(h.state)); err != nil {
		t.Fatal(err)
	}
	if err := Uninstall(context.Background(), h.opts(new(bytes.Buffer))); err == nil || !strings.Contains(err.Error(), "still running") {
		t.Fatalf("no seed: err = %v", err)
	}
	if len(h.archives(t)) != 0 {
		t.Fatal("a live database was archived")
	}
}

func TestUninstallRefusesWhileASwitchIsOpen(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.WriteFile(filepath.Join(h.state, "supervisor-switch.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Uninstall(context.Background(), h.opts(new(bytes.Buffer))); err == nil || !strings.Contains(err.Error(), "supervisor switch is open") {
		t.Fatalf("err = %v", err)
	}
	if h.calls != 0 || exists(filepath.Join(h.base, "um.uninstall.json")) {
		t.Fatal("a refused uninstall acted")
	}
}

// Without a seed no supervisor ran and nothing proves the runtime directory,
// so it stays; the state goes.
func TestUninstallWithoutASeedKeepsTheRuntimeDirectory(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.Remove(supervisor.SeedPath(h.state)); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := Uninstall(context.Background(), h.opts(&out)); err != nil {
		t.Fatal(err)
	}
	if !exists(h.runtime) || exists(h.state) || !strings.Contains(out.String(), "no supervisor seed") {
		t.Fatalf("runtime kept=%v state gone=%v\n%s", exists(h.runtime), !exists(h.state), out.String())
	}
}

func TestUninstallCleansStrayTombstones(t *testing.T) {
	h := newUninstallHost(t)
	stray := filepath.Join(h.base, ".um.removing-abc")
	if err := os.MkdirAll(filepath.Join(stray, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	// Reached through an uninstall of a mesh that is gone as well.
	gone := h.opts(new(bytes.Buffer))
	gone.StateDir = filepath.Join(h.base, "gone")
	gone.Mesh = "um"
	if err := Uninstall(context.Background(), gone); err != nil || exists(stray) {
		t.Fatalf("tombstone left after an uninstall of nothing: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(stray, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := Uninstall(context.Background(), h.opts(new(bytes.Buffer))); err != nil || exists(stray) {
		t.Fatalf("tombstone left: %v", err)
	}
}

// The mesh name is also installed under another state base that shares the
// library: its refs file records that other state path. This install's
// uninstall removes its own state and leaves the other's refs and binaries.
func TestUninstallSkipsRefsRecordingAnotherStatePath(t *testing.T) {
	h := newUninstallHost(t)
	otherState := filepath.Join(t.TempDir(), "um")
	if err := os.Mkdir(otherState, 0o700); err != nil {
		t.Fatal(err)
	}
	otherID, err := artifact.EnsureInstallID(otherState)
	if err != nil {
		t.Fatal(err)
	}
	other := &artifact.Store{Dir: h.lib, Mesh: "um", State: otherState, Install: otherID}
	if err := other.WriteRefs("um", []string{"sha256:" + h.seed.Supervisor.SHA256}); err != nil {
		t.Fatal(err)
	}
	refs := filepath.Join(h.lib, "refs", "um")
	before, _ := os.ReadFile(refs)
	if !strings.Contains(string(before), "# state "+otherState) {
		t.Fatalf("refs do not record the other state:\n%s", before)
	}
	var out bytes.Buffer
	if err := Uninstall(context.Background(), h.opts(&out)); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	after, _ := os.ReadFile(refs)
	if !bytes.Equal(before, after) || !exists(h.binary) {
		t.Fatal("the other install's refs or binary were touched")
	}
	if exists(h.state) || exists(h.runtime) || h.calls != 1 || !strings.Contains(out.String(), "belong to another install") {
		t.Fatalf("state gone=%v calls=%d\n%s", !exists(h.state), h.calls, out.String())
	}
}

// An install from before IDs has none, and its refs file has no install
// line: it is removed on the exact state path.
func TestUninstallOfAnInstallWithoutAnID(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.Remove(artifact.InstallIDPath(h.state)); err != nil {
		t.Fatal(err)
	}
	refs := filepath.Join(h.lib, "refs", "um")
	raw, _ := os.ReadFile(refs)
	var kept []string
	for _, l := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(l, "# install ") {
			kept = append(kept, l)
		}
	}
	if err := os.WriteFile(refs, []byte(strings.Join(kept, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := Uninstall(context.Background(), h.opts(&out)); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	for _, p := range []string{h.state, h.runtime, h.binary, refs} {
		if exists(p) {
			t.Errorf("%s is left", p)
		}
	}
	if h.calls != 1 {
		t.Fatalf("supervisor called %d times", h.calls)
	}
}

// A supervisor that cannot be run is found by the plan, before anything is
// recorded: the refusal names the boot entry, and --force skips the step.
func TestUninstallWithAnUnrunnableSupervisor(t *testing.T) {
	for name, damage := range map[string]func(string) error{
		"missing": os.Remove,
		"altered": func(p string) error { return os.WriteFile(p, []byte("not the supervisor"), 0o700) },
	} {
		t.Run(name, func(t *testing.T) {
			h := newUninstallHost(t)
			if err := damage(h.seed.Supervisor.Path); err != nil {
				t.Fatal(err)
			}
			err := Uninstall(context.Background(), h.opts(new(bytes.Buffer)))
			if err == nil || !strings.Contains(err.Error(), "by hand") || !strings.Contains(err.Error(), "--force") {
				t.Fatalf("err = %v", err)
			}
			if h.calls != 0 || len(h.archives(t)) != 0 || !exists(h.state) || exists(filepath.Join(h.base, "um.uninstall.json")) {
				t.Fatal("the refused uninstall acted or left a record")
			}
			opt := h.opts(new(bytes.Buffer))
			var out bytes.Buffer
			opt.Out, opt.Force = &out, true
			if err := Uninstall(context.Background(), opt); err != nil {
				t.Fatalf("forced: %v", err)
			}
			if h.calls != 0 || exists(h.state) || exists(h.runtime) || exists(filepath.Join(h.base, "um.uninstall.json")) {
				t.Fatalf("calls=%d state=%v runtime=%v", h.calls, exists(h.state), exists(h.runtime))
			}
			if !strings.Contains(out.String(), "boot entry may remain") || !strings.Contains(out.String(), "by hand") {
				t.Fatalf("no note:\n%s", out.String())
			}
		})
	}
}

// A supervisor binary that changed while the old supervisor still runs is
// not skipped, even with --force: the running one would start a fresh node
// once the state is gone.
func TestUninstallForceRefusesWhileASupervisorAnswers(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.WriteFile(h.seed.Supervisor.Path, []byte("not the supervisor"), 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(h.runtime, "lifecycle.sock")
	if err := os.Remove(sock); err != nil {
		t.Fatal(err)
	}
	ln, err := fsutil.ListenUnix(sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	opt := h.opts(new(bytes.Buffer))
	opt.Force = true
	if err := Uninstall(context.Background(), opt); err == nil || !strings.Contains(err.Error(), "still answers") {
		t.Fatalf("err = %v", err)
	}
	if h.calls != 0 || len(h.archives(t)) != 0 || !exists(h.state) || !exists(h.runtime) {
		t.Fatal("the refused uninstall acted")
	}
}

// A library whose sha256 directory is a symlink would fail the release on
// every retry: the plan refuses it first.
func TestUninstallRefusesABadLibraryRootBeforeActing(t *testing.T) {
	h := newUninstallHost(t)
	root := filepath.Join(h.lib, "sha256")
	if err := os.Rename(root, root+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(root+".real", root); err != nil {
		t.Fatal(err)
	}
	if err := Uninstall(context.Background(), h.opts(new(bytes.Buffer))); err == nil {
		t.Fatal("no error")
	}
	if h.calls != 0 || len(h.archives(t)) != 0 || !exists(h.state) || exists(filepath.Join(h.base, "um.uninstall.json")) {
		t.Fatal("a refused uninstall acted")
	}
}

// listing is every path under root with its mode and size.
func listing(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.Walk(root, func(p string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		out = append(out, fmt.Sprintf("%s %v %d", p, fi.Mode(), fi.Size()))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// A dry run creates nothing anywhere, the library's lock file included.
func TestUninstallDryRunCreatesNoFile(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.Remove(filepath.Join(h.lib, "lock")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(h.base, ".um.removing-abc"), 0o700); err != nil {
		t.Fatal(err)
	}
	root := filepath.Dir(h.base)
	before := listing(t, root)
	opt := h.opts(new(bytes.Buffer))
	opt.DryRun = true
	if err := Uninstall(context.Background(), opt); err != nil {
		t.Fatal(err)
	}
	if after := listing(t, root); !slices.Equal(before, after) {
		t.Fatalf("a dry run changed the tree:\nbefore %v\nafter  %v", before, after)
	}
}

// A runtime directory with no Warren socket is not Warren's: it stays.
func TestUninstallKeepsAnUnmarkedRuntimeDirectory(t *testing.T) {
	h := newUninstallHost(t)
	if err := os.Remove(filepath.Join(h.runtime, "lifecycle.sock")); err != nil {
		t.Fatal(err)
	}
	mine := filepath.Join(h.runtime, "mine.txt")
	if err := os.WriteFile(mine, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := Uninstall(context.Background(), h.opts(&out)); err != nil {
		t.Fatal(err)
	}
	if !exists(mine) || exists(h.state) || !strings.Contains(out.String(), "left alone") {
		t.Fatalf("runtime kept=%v state gone=%v\n%s", exists(mine), !exists(h.state), out.String())
	}
}

// A seed that changed between the plan and the lock (a concurrent install)
// fails the action instead of acting on the old picture.
func TestUninstallActRefusesAnInstallThatChanged(t *testing.T) {
	h := newUninstallHost(t)
	opt := h.opts(new(bytes.Buffer))
	plan, err := PlanUninstall(context.Background(), opt, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(artifact.InstallIDPath(h.state), []byte(strings.Repeat("ab", 16)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := plan.act(context.Background(), opt, new(bytes.Buffer)); err == nil || !strings.Contains(err.Error(), "changed while planning") {
		t.Fatalf("err = %v", err)
	}
	if h.calls != 0 || !exists(h.state) {
		t.Fatal("it acted")
	}
}

// A leftover tombstone with a read-only subdirectory is removed, and one that
// cannot be removed warns without failing.
func TestCleanTombstonesRemovesReadOnlyDirectories(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs permission bits that bind")
	}
	base := t.TempDir()
	ro := filepath.Join(base, ".um.removing-abc", "sub")
	if err := os.MkdirAll(ro, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ro, "f"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(ro, 0o500); err != nil {
		t.Fatal(err)
	}
	if err := CleanTombstones(base, "um"); err != nil {
		t.Fatal(err)
	}
	if exists(filepath.Join(base, ".um.removing-abc")) {
		t.Fatal("the tombstone is left")
	}
}
