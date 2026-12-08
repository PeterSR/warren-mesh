package daemon

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Cleanup of what Distributions leave behind: extracted bundles
// are kept while a committed Program or an applied (current or pinned)
// version names them; artifacts while this mesh or another lists them in
// <lib>/refs/<mesh>, or for 7 days, under a 5 GiB cap. Tombstones, Status
// and snapshots have their own retention in the engine and the store.

// gcInterval is how often the loop collects.
const gcInterval = time.Hour

// GCResult is what `warren node gc` reports.
type GCResult struct {
	Bundles   []string `json:"bundles"`
	Artifacts []string `json:"artifacts"`
	Kept      int      `json:"kept"`
	Bytes     int64    `json:"bytes"`
}

// collectGarbage runs hourly from the loop, or at once when forced.
func (d *Daemon) collectGarbage(force bool) (GCResult, error) {
	var res GCResult
	now := time.Now()
	d.dists.mu.Lock()
	due := force || d.dists.gcAt.IsZero() || now.Sub(d.dists.gcAt) >= gcInterval
	if due {
		d.dists.gcAt = now
	}
	d.dists.mu.Unlock()
	if !due || d.node.Mesh() == "" {
		return res, nil
	}
	d.dists.runMu.Lock()
	defer d.dists.runMu.Unlock()
	bundles, refs, err := d.references()
	if err != nil {
		return res, err // fail closed: something that names what to keep was unreadable
	}
	root := d.bundlesRoot()
	bundle.CleanStaging(root)
	ents, _ := os.ReadDir(root)
	for _, e := range ents {
		if _, err := artifact.ParseRef(e.Name()); err != nil || bundles[e.Name()] {
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
			return res, err
		}
		res.Bundles = append(res.Bundles, e.Name())
	}
	s := d.artifacts()
	// Rewrite even when unchanged: the file may have been damaged or
	// removed since, and a collection of any mesh reads it.
	d.dists.mu.Lock()
	d.dists.refsWritten = false
	d.dists.mu.Unlock()
	if err := d.writeRefs(refs); err != nil {
		return res, err
	}
	var extra []string
	for h := range d.wants() {
		extra = append(extra, "sha256:"+h)
	}
	r, err := s.GC(now, artifact.Cap, extra...)
	if err != nil {
		return res, err
	}
	res.Artifacts, res.Kept, res.Bytes = r.Removed, r.Kept, r.Bytes
	if len(res.Bundles)+len(res.Artifacts) > 0 {
		d.log.Info("collected garbage", "bundles", len(res.Bundles), "artifacts", len(res.Artifacts))
	}
	return res, nil
}

// writeRefs rewrites <lib>/refs/<mesh> when the references changed since the
// last write, so another mesh's collection sees them without waiting for
// this one's hourly pass.
func (d *Daemon) writeRefs(refs map[string]bool) error {
	list := make([]string, 0, len(refs))
	for h := range refs {
		list = append(list, "sha256:"+h)
	}
	slices.Sort(list)
	sig := strings.Join(list, "\n")
	d.dists.mu.Lock()
	same := d.dists.refsWritten && d.dists.refsSig == sig
	d.dists.mu.Unlock()
	if same {
		return nil
	}
	if err := d.artifacts().WriteRefs(d.meshName(), list); err != nil {
		return err
	}
	d.dists.mu.Lock()
	d.dists.refsWritten, d.dists.refsSig = true, sig
	d.dists.mu.Unlock()
	return nil
}

// refsInputs fingerprints what references() reads besides the committed
// objects: the store generation, the applied records (a meta-only commit
// changes them without a generation of objects) and the staged edits.
func (d *Daemon) refsInputs() (string, error) {
	gen, err := d.node.Store().LastGen()
	if err != nil {
		return "", err
	}
	h := sha256.New()
	fmt.Fprintf(h, "gen %d\n", gen)
	applied, err := d.node.Engine().AppliedDistributions()
	if err != nil {
		return "", err
	}
	for _, a := range applied {
		fmt.Fprintf(h, "%s %s %s %d %s\n", a.Digest, a.State, a.Bundle, a.Gen, a.HLC)
	}
	for _, prefix := range []string{stagedPrefix, stagedBasePrefix} {
		rows, err := d.node.Store().MetaByPrefix(prefix)
		if err != nil {
			return "", err
		}
		keys := make([]string, 0, len(rows))
		for k := range rows {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Fprintf(h, "%s %s\n", k, rows[k])
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// syncRefs recomputes the references and rewrites them when they changed.
func (d *Daemon) syncRefs() {
	gen, err := d.refsInputs()
	gen += " pass " + d.passKey()
	d.dists.mu.Lock()
	same := err == nil && d.dists.refsWritten && d.dists.refsGen == gen
	d.dists.mu.Unlock()
	if same {
		return
	}
	_, refs, err := d.references()
	if refs == nil {
		return
	}
	if err != nil {
		// Part of what is referenced could not be read, so the set is
		// incomplete: entries only the unreadable manifest, seed or pinned
		// object names are missing from it. Replacing the list with it
		// would drop them, and another mesh sharing the library could then
		// collect them. Add what is known without dropping anything, and
		// leave the written marker clear so the next clean pass rewrites
		// the exact list.
		d.log.Warn("artifact refs extended without what could not be read", "err", err)
		list := make([]string, 0, len(refs))
		for h := range refs {
			list = append(list, "sha256:"+h)
		}
		slices.Sort(list)
		if aerr := d.artifacts().AddRefs(d.meshName(), list...); aerr != nil {
			d.log.Debug("add artifact refs", "err", aerr)
		}
		d.dists.mu.Lock()
		d.dists.refsWritten, d.dists.refsSig = false, ""
		d.dists.mu.Unlock()
		return
	}
	if err := d.writeRefs(refs); err != nil {
		d.log.Debug("write artifact refs", "err", err)
		return
	}
	d.dists.mu.Lock()
	d.dists.refsGen = gen
	d.dists.mu.Unlock()
}

// claimProgramArtifacts claims, for this mesh, the stored artifacts that
// Programs about to be committed name, so that no collection can remove one
// between the commit and the refs file that lists it.
func (d *Daemon) claimProgramArtifacts(objs []object.Object) {
	for _, o := range objs {
		if o.Kind != object.KindProgram {
			continue
		}
		var spec struct {
			Artifact string `json:"artifact"`
		}
		if json.Unmarshal(o.Spec, &spec) != nil {
			continue
		}
		if h, err := artifact.ParseRef(spec.Artifact); err == nil {
			_, _ = d.artifacts().Use(h)
		}
	}
}

// resetRefs lists only the seed's binaries (or nothing, for an unmanaged
// node) after the mesh state was wiped.
func (d *Daemon) resetRefs() {
	refs := map[string]bool{}
	if d.managed != nil {
		for _, b := range []string{d.managed.seed.Warren.Current.SHA256, d.managed.seed.Warren.Previous.SHA256, d.managed.seed.Supervisor.SHA256} {
			if h, err := artifact.ParseRef(b); err == nil {
				refs[h] = true
			}
		}
	}
	d.dists.mu.Lock()
	d.dists.refsWritten = false
	d.dists.mu.Unlock()
	if err := d.writeRefs(refs); err != nil {
		d.log.Warn("reset artifact refs", "err", err)
	}
}

func (d *Daemon) meshName() string {
	if d.cfg.Mesh != "" {
		return d.cfg.Mesh
	}
	return filepath.Base(d.cfg.StateDir)
}

// references are the bundles this node keeps and the artifacts it lists:
// committed Programs' artifacts and bundles, the bundles of applied versions
// (current and pinned) with what their manifests name, the artifacts of the
// pinned predecessor's Programs, and the binaries of the supervisor seed and
// of an open supervisor switch.
//
// When it cannot read something that names what to keep (a pinned object, an
// extracted bundle's manifest, the seed), it still returns the sets it could
// build, with the read errors joined in err; only a failure to read the
// committed state at all returns nil sets. The caller decides: the collection
// fails closed and removes nothing that round, while serving and writing the
// refs file use the partial set, so one damaged bundle does not take every
// artifact offline. Only a thing that is plainly absent (no such object, a
// bundle not extracted or without a manifest, no seed file) names nothing
// and is skipped.
func (d *Daemon) references() (bundles, refs map[string]bool, err error) {
	bundles, refs = map[string]bool{}, map[string]bool{}
	var unread error
	defer func() {
		if bundles != nil {
			err = unread
		}
	}()
	add := func(set map[string]bool, ref string) {
		if h, err := artifact.ParseRef(ref); err == nil {
			set[h] = true
		}
	}
	objs, _, _, err := d.current()
	if err != nil {
		return nil, nil, err
	}
	for _, o := range objs {
		if o.Kind != object.KindProgram {
			continue
		}
		add(bundles, o.Metadata.Annotations[object.AnnBundle])
		var spec struct {
			Artifact string `json:"artifact"`
		}
		if json.Unmarshal(o.Spec, &spec) == nil {
			add(refs, spec.Artifact)
		}
	}
	// A locally edited Program drops its bundle annotation but still runs
	// from the extracted directory: keep the bundle its path or workdir
	// lies under.
	for _, o := range objs {
		if o.Kind != object.KindProgram {
			continue
		}
		var spec struct {
			Path    string `json:"path"`
			Workdir string `json:"workdir"`
		}
		if json.Unmarshal(o.Spec, &spec) != nil {
			continue
		}
		for _, p := range []string{spec.Path, spec.Workdir} {
			if h := d.bundleOfPath(p); h != "" {
				bundles[h] = true
			}
		}
	}
	applied, err := d.node.Engine().AppliedDistributions()
	if err != nil {
		return nil, nil, err
	}
	for _, a := range applied {
		if a.State != store.AppliedCurrent && a.State != store.AppliedPinned {
			continue
		}
		add(bundles, a.Bundle)
		if a.State != store.AppliedPinned {
			continue // what the current version owns is committed
		}
		// A rollback recommits the pinned predecessor's versions: keep the
		// artifacts its Programs name, also those of an inline version.
		for _, digest := range a.Objects {
			v, err := d.node.Store().Blob(digest)
			if errors.Is(err, store.ErrNotFound) {
				continue // no such object: it names nothing to keep
			}
			if err != nil {
				unread = errors.Join(unread, fmt.Errorf("read the pinned object %s: %w", digest, err))
				continue
			}
			if v.Deleted || v.Object.Kind != object.KindProgram {
				continue
			}
			if h := programArtifact(v.Object.Spec); h != "" {
				refs[h] = true
			}
		}
	}
	platform := platformName()
	for h := range bundles {
		refs[h] = true
		m, err := readExtracted(filepath.Join(d.bundlesRoot(), h))
		if errors.Is(err, fs.ErrNotExist) {
			continue // not extracted (yet): it names nothing on disk to keep
		}
		if err != nil {
			unread = errors.Join(unread, fmt.Errorf("read bundle %s: %w", h, err))
			continue
		}
		for _, a := range m.Header.Artifacts {
			if a.Platform == platform {
				refs[a.SHA256] = true
			}
		}
		for _, o := range m.Objects {
			var spec struct {
				Artifact string `json:"artifact"`
			}
			if o.Kind == object.KindProgram && json.Unmarshal(o.Spec, &spec) == nil {
				add(refs, spec.Artifact)
			}
		}
	}
	if d.managed != nil {
		seed := d.managed.seed
		// The seed on disk is newer than the one this process started with:
		// an open attempt names the candidate binary.
		live, err := supervisor.ReadSeed(supervisor.SeedPath(d.managed.seed.StateDir))
		switch {
		case err == nil:
			seed = live
		case !errors.Is(err, fs.ErrNotExist):
			unread = errors.Join(unread, fmt.Errorf("read the supervisor seed: %w", err))
		}
		names := []string{seed.Warren.Current.SHA256, seed.Warren.Previous.SHA256, seed.Supervisor.SHA256}
		if a := seed.Attempt; a != nil {
			names = append(names, a.Old.SHA256, a.New.SHA256)
		}
		for _, b := range names {
			add(refs, b)
		}
	}
	// What the collection keeps for this mesh's state directory: the seed
	// as the supervisor rewrites it, and the old and new binaries of an
	// open supervisor switch, so both stay served while the switch is in
	// flight.
	if d.cfg.StateDir != "" {
		if names, err := artifact.SeedBinaries(d.cfg.StateDir); err == nil {
			for _, b := range names {
				add(refs, b)
			}
		}
	}
	return bundles, refs, nil
}

// bundleOfPath is the hash of the extracted bundle directory p lies under,
// or "". It checks the path as written and, best effort, with symlinks
// resolved, comparing case-insensitively on darwin and windows.
func (d *Daemon) bundleOfPath(p string) string {
	if p == "" {
		return ""
	}
	roots := []string{d.bundlesRoot()}
	if r, err := filepath.EvalSymlinks(roots[0]); err == nil {
		roots = append(roots, r)
	}
	paths := []string{p}
	if r, err := filepath.EvalSymlinks(p); err == nil {
		paths = append(paths, r)
	}
	for _, root := range roots {
		for _, path := range paths {
			if h := bundleUnder(root, path, runtime.GOOS); h != "" {
				return h
			}
		}
	}
	return ""
}

// bundleUnder is the bundle hash directory of root that path lies under.
func bundleUnder(root, path, goos string) string {
	root, err := filepath.Abs(root)
	if err != nil {
		return ""
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return ""
	}
	if goos == "darwin" || goos == "windows" {
		root, abs = strings.ToLower(root), strings.ToLower(abs)
	}
	rel, err := filepath.Rel(root, abs)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return ""
	}
	first, _, _ := strings.Cut(rel, string(filepath.Separator))
	if _, err := artifact.ParseRef(first); err != nil {
		return ""
	}
	return first
}

// readExtracted parses the manifests of an extracted bundle directory.
func readExtracted(dir string) (*bundle.Manifest, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	files := map[string][]byte{}
	for _, e := range ents {
		if !e.Type().IsRegular() || !bundle.IsManifest(e.Name()) {
			continue
		}
		b, err := fsutil.ReadSmall(filepath.Join(dir, e.Name()), bundle.MaxManifest)
		if err != nil {
			return nil, err
		}
		files[e.Name()] = b
	}
	if _, ok := files[bundle.ManifestName]; !ok {
		// A directory with no warren.yaml (none, or only warren.<x>.yaml)
		// names nothing, as an absent one.
		return nil, fmt.Errorf("%s has no manifest: %w", dir, fs.ErrNotExist)
	}
	return bundle.ParseManifest(files)
}

// GC is `warren node gc`: collect now.
func (d *Daemon) GC() (GCResult, error) {
	res, err := d.collectGarbage(true)
	if res.Bundles == nil {
		res.Bundles = []string{}
	}
	if res.Artifacts == nil {
		res.Artifacts = []string{}
	}
	return res, err
}
