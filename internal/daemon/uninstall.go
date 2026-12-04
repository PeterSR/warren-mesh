package daemon

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/supervisor"
)

// UninstallOptions is what Uninstall needs to know about the mesh.
type UninstallOptions struct {
	Mesh, StateDir, RuntimeDir string
	// LibDir is the binary store used when the install has no seed; a seed's
	// own library is preferred, since that is where the install put its binaries.
	LibDir string
	// Force goes on when the installed supervisor cannot be run (its binary is
	// missing or altered): the supervisor step is skipped, with a note that the
	// boot entry may remain.
	Force bool
	// Backup archives the state directory before it is removed.
	Backup bool
	// DryRun prints the plan and changes nothing.
	DryRun bool
	// Admit is asked before anything is touched, and refuses by returning an
	// error. resumed says that an earlier uninstall of this same install
	// passed it and then failed, so the node may be stopped by now: Admit
	// asks it again only if the node answers. Nil admits.
	Admit func(ctx context.Context, resumed bool) error
	// Out receives one line per thing removed.
	Out io.Writer
	// supervisorCall runs the installed supervisor's command; tests replace it.
	supervisorCall func(context.Context, supervisor.Seed, string, string, bool) error
	// afterArchive runs once the archive exists and is recorded; tests make
	// it fail to see what a retry does.
	afterArchive func() error
}

// uninstallRecord is kept beside the mesh's state directory (not in it, since
// it must outlive it) while an uninstall is open. It says that the refusal
// check passed and where the archive went, so a retry after a partial failure
// neither asks again, when the node may already be stopped, nor archives a
// half-removed directory. Install is the install ID of the state it was made
// for: a record of another install (an earlier one of the same mesh name that
// failed after the record was written) is ignored, so it can never stand in
// for the refusal check of this one.
type uninstallRecord struct {
	Backup  string
	Install string
}

// UninstallPlan is what an uninstall of one mesh will do, found without
// changing anything. Every check that could fail for good is made while it
// is built, so carrying it out can fail only for a reason that may pass (a
// supervisor that errs, a full disk, a node still running), and a retry
// finishes the job.
type UninstallPlan struct {
	Mesh, State string
	// Absent: there is no state directory, so there is nothing to remove but
	// a stale retry record.
	Absent bool
	// ID is the install ID of the state directory ("" before IDs existed).
	ID string
	// Seed is the installed supervisor's seed, nil when the install has none.
	Seed *supervisor.Seed
	// SkipSupervisor: the seed's supervisor cannot be run and --force was
	// given, so no boot entry is removed.
	SkipSupervisor bool
	// Resumed: an earlier uninstall of this install passed the refusal check.
	Resumed bool
	// Archive is the archive to write, or the one an earlier try wrote
	// (ArchiveDone); "" when no backup is asked for.
	Archive     string
	ArchiveDone bool
	// LibDir is the binary store, and ReleaseRefs says whether this install
	// owns its mesh's refs there. When it does not, Release is skipped.
	LibDir      string
	ReleaseRefs bool
	// RemoveRuntime is the runtime directory to remove, "" for none.
	RemoveRuntime string
	// Notes are warnings the plan carries.
	Notes []string

	record  uninstallRecord
	recPath string
	unlock  func()
}

// Print writes the plan as the list of what an uninstall does.
func (p *UninstallPlan) Print(w io.Writer) {
	if p.Absent {
		fmt.Fprintf(w, "nothing of mesh %q is installed under %s\n", p.Mesh, filepath.Dir(p.State))
		return
	}
	for _, n := range p.Notes {
		fmt.Fprintf(w, "note: %s\n", n)
	}
	if p.Seed != nil && !p.SkipSupervisor {
		fmt.Fprintf(w, "stop the programs and Warren and remove the boot entry (supervisor %s)\n", p.Seed.Supervisor.Path)
	}
	switch {
	case p.ArchiveDone:
		fmt.Fprintf(w, "keep the state archive made earlier: %s\n", p.Archive)
	case p.Archive != "":
		fmt.Fprintf(w, "archive the state directory to %s\n", p.Archive)
	}
	if p.ReleaseRefs {
		fmt.Fprintf(w, "remove the refs of mesh %q and the binaries only it used from %s\n", p.Mesh, p.LibDir)
	}
	if p.RemoveRuntime != "" {
		fmt.Fprintf(w, "remove %s\n", p.RemoveRuntime)
	}
	fmt.Fprintf(w, "remove %s\n", p.State)
}

// stateMarkers are what a Warren node leaves in its state directory besides
// the seed and the install ID. One of them must be there before uninstall
// believes a directory is Warren's.
var stateMarkers = []string{"node.key", "warren.db", "install.json", "store.lock"}

// runtimeMarkers are the sockets a running Warren node or its supervisor
// makes in the runtime directory; one must be there before it is removed.
var runtimeMarkers = []string{"control.sock", "lifecycle.sock"}

// hasAny reports whether dir holds one of names.
func hasAny(dir string, names []string) (bool, error) {
	for _, m := range names {
		if _, err := os.Lstat(filepath.Join(dir, m)); err == nil {
			return true, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}

// Uninstall undoes an install through the owners of what it made: the
// installed supervisor removes its boot entry and stops the node's programs
// and Warren (its `uninstall --mesh` command, which the supervisor switch
// uses too), then Warren's own code removes the artifacts and refs only this
// mesh kept, the runtime directory and the state directory. Every step can be
// repeated: a retry finishes the job, and an uninstall of nothing says so.
//
// It works in two parts. PlanUninstall proves, without changing anything,
// that the directory is this mesh's install (a seed or an install ID, and at
// least one Warren marker in it), that seed and directory agree, that no
// supervisor switch is open, that the refusal check passes, and whether the
// refs in the library belong to this install. The plan is then carried out.
// A directory that is not proven is never touched, not even locked.
//
// Refs of another install (the same mesh name under another state directory
// sharing the library) are skipped with a note rather than refused: refusing
// would make this install impossible to remove for as long as the other
// exists, and its binaries are kept by the other install's refs anyway.
//
// It refuses while a supervisor switch is open (finish or roll it back first,
// so no boot entry of the other backend is left), and while Warren still holds
// the store lock. The state directory goes by a rename to a tombstone made
// under the install lock, so a concurrent install starts afresh instead of
// resuming into it. A crash after the rename leaves the node key in the
// hidden tombstone until the next install or uninstall of that mesh removes it.
func Uninstall(ctx context.Context, opt UninstallOptions) error {
	out := opt.Out
	if out == nil {
		out = io.Discard
	}
	plan, err := PlanUninstall(ctx, opt, !opt.DryRun)
	if err != nil {
		return err
	}
	if opt.DryRun {
		plan.Print(out)
		return nil
	}
	return plan.act(ctx, opt, out)
}

// readIdentity reads the install ID ("" if none) and the seed (nil if none)
// of a state directory.
func readIdentity(state string) (string, *supervisor.Seed, error) {
	id, err := artifact.ReadInstallID(state)
	if err != nil {
		return "", nil, err
	}
	seed, err := supervisor.ReadSeed(supervisor.SeedPath(state))
	switch {
	case err == nil:
		return id, &seed, nil
	case errors.Is(err, os.ErrNotExist):
		return id, nil, nil
	}
	return "", nil, err
}

// bootEntryHint says how to remove a mesh's boot entry without its supervisor.
func bootEntryHint(mesh string) string {
	return fmt.Sprintf("remove the boot entry of mesh %q by hand: systemd units named warren-%s-*.service (systemctl --user disable --now, then delete the unit files), the launchd agent of the mesh under ~/Library/LaunchAgents (launchctl bootout, then delete its plist), or the Windows task Warren-%s (schtasks /Delete /F)", mesh, mesh, mesh)
}

// PlanUninstall builds the plan, read-only. With lock set it also takes the
// install lock once the directory is proven, and the plan holds it until act
// finishes; a caller that only looks passes false.
func PlanUninstall(ctx context.Context, opt UninstallOptions, lock bool) (p *UninstallPlan, err error) {
	state := opt.StateDir
	built := &UninstallPlan{Mesh: opt.Mesh, State: state, recPath: filepath.Join(filepath.Dir(state), opt.Mesh+".uninstall.json")}
	defer func() {
		if err != nil && built.unlock != nil {
			built.unlock()
		}
	}()
	p = built
	rec, haveRec, err := readUninstallRecord(p.recPath)
	if err != nil {
		return nil, err
	}
	if _, err := os.Lstat(state); errors.Is(err, os.ErrNotExist) {
		p.Absent = true
		p.record = rec
		p.Resumed = haveRec
		return p, nil
	} else if err != nil {
		return nil, err
	}
	if err := fsutil.CheckPrivateDir(state); err != nil {
		return nil, err
	}
	// What proves the directory is this mesh's, before anything is locked,
	// recorded or removed.
	if p.ID, p.Seed, err = readIdentity(state); err != nil {
		return nil, err
	}
	if p.Seed == nil && p.ID == "" {
		return nil, fmt.Errorf("%s has neither a supervisor seed nor an install ID: nothing marks it as an install of mesh %q, so it is left alone", state, opt.Mesh)
	}
	marked, err := hasAny(state, stateMarkers)
	if err != nil {
		return nil, err
	}
	if !marked {
		return nil, fmt.Errorf("%s holds none of %s: nothing marks it as the state of a Warren node, so it is left alone", state, strings.Join(stateMarkers, ", "))
	}
	if p.Seed != nil && (p.Seed.Mesh != opt.Mesh || p.Seed.StateDir != state || p.Seed.RuntimeDir != opt.RuntimeDir) {
		return nil, fmt.Errorf("installed seed uses different mesh or directories: it is for mesh %q, state %s, runtime %s; asked for mesh %q, state %s, runtime %s",
			p.Seed.Mesh, p.Seed.StateDir, p.Seed.RuntimeDir, opt.Mesh, state, opt.RuntimeDir)
	}
	if p.Seed != nil {
		if err := p.Seed.Supervisor.Verify(); err != nil {
			if !opt.Force {
				return nil, fmt.Errorf("the installed supervisor %s cannot be run (%w), so it cannot remove the boot entry: %s; or pass --force to uninstall without it", p.Seed.Supervisor.Path, err, bootEntryHint(opt.Mesh))
			}
			// A supervisor whose binary changed may still be running the old
			// one: removing the state under it would let it start a fresh,
			// unwanted node. Only a supervisor that is gone may be skipped.
			if supervisorAnswers(p.Seed.RuntimeDir) {
				return nil, fmt.Errorf("the installed supervisor %s cannot be run (%w), but a supervisor still answers on %s: stop it first (%s), then uninstall", p.Seed.Supervisor.Path, err, filepath.Join(p.Seed.RuntimeDir, "lifecycle.sock"), bootEntryHint(opt.Mesh))
			}
			p.SkipSupervisor = true
			p.Notes = append(p.Notes, fmt.Sprintf("the installed supervisor %s cannot be run (%v), so its step is skipped and the boot entry may remain: %s", p.Seed.Supervisor.Path, err, bootEntryHint(opt.Mesh)))
		}
	}
	if lock {
		if p.unlock, err = fsutil.TryLockPath(filepath.Join(state, "install.lock")); err != nil {
			return nil, err
		}
	}
	if _, err := os.Lstat(filepath.Join(state, "supervisor-switch.json")); err == nil {
		return nil, errors.New("a supervisor switch is open: finish it with `warren install --supervisor`, then uninstall (an uninstall now would leave the other supervisor's boot entry)")
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if haveRec && rec.Install != p.ID {
		p.Notes = append(p.Notes, fmt.Sprintf("ignoring %s: it belongs to another install of mesh %q", p.recPath, opt.Mesh))
		rec, haveRec = uninstallRecord{}, false
	}
	p.record, p.Resumed = rec, haveRec
	if opt.Admit != nil {
		if err := opt.Admit(ctx, haveRec); err != nil {
			return nil, err
		}
	}
	p.LibDir = opt.LibDir
	if p.Seed != nil && p.Seed.LibDir != "" {
		p.LibDir = p.Seed.LibDir
	}
	if p.LibDir != "" {
		store := &artifact.Store{Dir: p.LibDir, Mesh: opt.Mesh, State: state, Install: p.ID}
		switch err := store.CheckRelease(opt.Mesh); {
		case err == nil:
			p.ReleaseRefs = true
		case errors.Is(err, artifact.ErrNotOwner):
			p.Notes = append(p.Notes, fmt.Sprintf("the refs of mesh %q in %s belong to another install (%v): they and their binaries stay until that install is removed", opt.Mesh, p.LibDir, err))
		default:
			return nil, err
		}
	}
	if p.Seed != nil {
		if err := fsutil.CheckPrivateRuntime(opt.RuntimeDir); err != nil {
			return nil, err
		}
		if _, err := os.Lstat(opt.RuntimeDir); err == nil {
			marked, err := hasAny(opt.RuntimeDir, runtimeMarkers)
			if err != nil {
				return nil, err
			}
			if marked {
				p.RemoveRuntime = opt.RuntimeDir
			} else {
				p.Notes = append(p.Notes, fmt.Sprintf("%s holds none of %s: nothing marks it as a Warren runtime directory, so it is left alone", opt.RuntimeDir, strings.Join(runtimeMarkers, ", ")))
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else {
		p.Notes = append(p.Notes, fmt.Sprintf("%s has no supervisor seed, so no supervisor removes a boot entry and the runtime directory stays", state))
	}
	switch {
	case !opt.Backup:
	case rec.Backup != "":
		p.Archive, p.ArchiveDone = rec.Backup, true
	default:
		p.Archive = backupPath(state, opt.Mesh)
	}
	return p, nil
}

// act carries the plan out. Nothing in it is a check that a retry could not
// pass: it fails only transiently.
func (p *UninstallPlan) act(ctx context.Context, opt UninstallOptions, out io.Writer) error {
	if p.unlock != nil {
		defer p.unlock()
	}
	if !p.Absent {
		// The plan read the seed and ID before the install lock was held.
		id, seed, err := readIdentity(p.State)
		if err != nil {
			return err
		}
		if id != p.ID || !reflect.DeepEqual(seed, p.Seed) {
			return errors.New("the install changed while planning, run again")
		}
	}
	if err := CleanTombstones(filepath.Dir(p.State), p.Mesh); err != nil {
		return err
	}
	if p.Absent {
		if p.Resumed && p.record.Backup != "" {
			fmt.Fprintf(out, "the state was archived earlier to %s\n", p.record.Backup)
		} else {
			p.Print(out)
		}
		return removeUninstallRecord(p.recPath)
	}
	say := func(format string, a ...any) { fmt.Fprintf(out, format+"\n", a...) }
	for _, n := range p.Notes {
		fmt.Fprintf(out, "note: %s\n", n)
	}
	state := p.State
	rec := p.record
	if !p.Resumed {
		rec = uninstallRecord{Install: p.ID}
		if err := saveUninstallRecord(p.recPath, rec); err != nil {
			return err
		}
	}
	if p.Seed != nil && !p.SkipSupervisor {
		if err := supervisorOf(opt)(ctx, *p.Seed, "uninstall", "", false); err != nil {
			return fmt.Errorf("supervisor %s: %w", p.Seed.Supervisor.Path, err)
		}
		say("stopped the programs and Warren, and removed the boot entry (supervisor %s)", p.Seed.Supervisor.Path)
	}
	// Warren holds the store lock for as long as it runs: with it taken the
	// node is stopped, and nothing writes the database while it is archived.
	storeLock, err := fsutil.TryLockFile(filepath.Join(state, "store.lock"))
	if errors.Is(err, fsutil.ErrLocked) {
		return errors.New("Warren is still running for this mesh (its store is locked): stop it, then retry")
	} else if err != nil {
		return err
	}
	defer storeLock.Close()
	if p.Archive != "" && !p.ArchiveDone {
		if err := backupState(state, p.Archive); err != nil {
			return fmt.Errorf("archive the state (nothing else of the state was removed; --no-backup skips it): %w", err)
		}
		rec.Backup = p.Archive
		if err := saveUninstallRecord(p.recPath, rec); err != nil {
			return err
		}
		say("archived the state directory to %s (it holds this node's private key: keep it safe, or delete it when it is not needed)", p.Archive)
		if opt.afterArchive != nil {
			if err := opt.afterArchive(); err != nil {
				return err
			}
		}
	}
	if p.ReleaseRefs {
		store := &artifact.Store{Dir: p.LibDir, Mesh: p.Mesh, State: state, Install: p.ID}
		removed, err := store.Release(p.Mesh)
		if len(removed) > 0 {
			say("removed %d binaries only this mesh used from %s", len(removed), p.LibDir)
		}
		if err != nil {
			return err
		}
	}
	if p.RemoveRuntime != "" {
		if err := os.RemoveAll(p.RemoveRuntime); err != nil {
			return err
		}
		say("removed %s", p.RemoveRuntime)
	}
	base := filepath.Dir(state)
	// Windows cannot rename a directory with files open in it: both locks
	// go first there, and a concurrent install is not kept out of the window.
	// Elsewhere they are held across the rename.
	if runtime.GOOS == "windows" {
		storeLock.Close()
		p.unlock()
		p.unlock = nil
	}
	tomb := filepath.Join(base, fmt.Sprintf(".%s.removing-%s", p.Mesh, supervisor.Nonce()[:16]))
	if err := os.Rename(state, tomb); err != nil {
		return err
	}
	if err := fsutil.SyncDir(base); err != nil {
		return err
	}
	storeLock.Close()
	if p.unlock != nil {
		p.unlock()
		p.unlock = nil
	}
	if err := removeTree(tomb); err != nil {
		return err
	}
	say("removed %s", state)
	return removeUninstallRecord(p.recPath)
}

func supervisorOf(opt UninstallOptions) func(context.Context, supervisor.Seed, string, string, bool) error {
	if opt.supervisorCall != nil {
		return opt.supervisorCall
	}
	return supervisorCommand
}

// CleanTombstones removes what an uninstall that stopped after renaming a
// state directory left in base. Install and uninstall both call it.
// One that cannot be removed is warned about on stderr, not failed on: it
// holds nothing the install needs, and must not block it.
func CleanTombstones(base, mesh string) error {
	stray, err := filepath.Glob(filepath.Join(base, "."+mesh+".removing-*"))
	if err != nil {
		return err
	}
	for _, p := range stray {
		if err := removeTree(p); err != nil {
			fmt.Fprintf(os.Stderr, "warning: cannot remove the leftover %s (it may hold a node key; remove it by hand): %v\n", p, err)
		}
	}
	return nil
}

// removeTree is os.RemoveAll that, if that fails, makes the directories
// under path writable (a read-only subdirectory blocks deleting its entries)
// and tries once more.
func removeTree(path string) error {
	err := os.RemoveAll(path)
	if err == nil {
		return nil
	}
	_ = filepath.WalkDir(path, func(p string, d fs.DirEntry, err error) error {
		if d != nil && d.IsDir() {
			_ = os.Chmod(p, 0o700)
		}
		return nil
	})
	return os.RemoveAll(path)
}

// RemoveUninstallRecord drops the retry record of mesh in base: a fresh
// install makes the record of an earlier install void.
func RemoveUninstallRecord(base, mesh string) error {
	return removeUninstallRecord(filepath.Join(base, mesh+".uninstall.json"))
}

func readUninstallRecord(path string) (rec uninstallRecord, ok bool, err error) {
	raw, err := fsutil.ReadSmall(path, 64<<10)
	if errors.Is(err, os.ErrNotExist) {
		return rec, false, nil
	}
	if err != nil {
		return rec, false, err
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, false, fmt.Errorf("uninstall record %s: %w", path, err)
	}
	return rec, true, nil
}

func removeUninstallRecord(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := fsutil.SyncDir(filepath.Dir(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func saveUninstallRecord(path string, rec uninstallRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(path, raw, 0o600)
}

// backupPath is where the archive of a mesh's state goes: beside it.
func backupPath(state, mesh string) string {
	return filepath.Join(filepath.Dir(state), fmt.Sprintf("%s-uninstalled-%s.tar.gz", mesh, time.Now().UTC().Format("20060102T150405Z")))
}

// backupState writes the state directory as a gzipped tar to path,
// readable by its owner only. Only directories and
// regular files go in; a socket or a link is skipped.
func backupState(state, path string) error {
	return fsutil.WriteAtomicFunc(path, 0o600, func(w io.Writer) error {
		gz := gzip.NewWriter(w)
		tw := tar.NewWriter(gz)
		err := filepath.WalkDir(state, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && !d.Type().IsRegular() {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(filepath.Dir(state), p)
			if err != nil {
				return err
			}
			hdr, err := tar.FileInfoHeader(info, "")
			if err != nil {
				return err
			}
			hdr.Name = filepath.ToSlash(rel)
			if d.IsDir() {
				hdr.Name += "/"
			}
			hdr.Uid, hdr.Gid, hdr.Uname, hdr.Gname = 0, 0, "", ""
			if err := tw.WriteHeader(hdr); err != nil || d.IsDir() {
				return err
			}
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			defer f.Close()
			// A file that grew since it was listed is cut at its header size.
			_, err = io.CopyN(tw, f, hdr.Size)
			if errors.Is(err, io.EOF) {
				err = fmt.Errorf("%s shrank while it was archived", p)
			}
			return err
		})
		return errors.Join(err, tw.Close(), gz.Close())
	})
}

// supervisorAnswers reports whether something accepts connections on the
// runtime directory's lifecycle socket.
func supervisorAnswers(runtimeDir string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(runtimeDir, "lifecycle.sock"))
	if err != nil {
		return false
	}
	c.Close()
	return true
}
