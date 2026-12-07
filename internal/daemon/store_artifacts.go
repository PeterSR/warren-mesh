package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// ApplyResult answers POST /v1/store/apply: the decision about the
// Distribution on this node, and every artifact the node still needs (the
// Distribution's bundle, the artifacts its bundle names, those of committed
// Programs), which the update plugin fetches and uploads.
type ApplyResult struct {
	Distribution receive.DistTarget `json:"distribution"`
	State        string             `json:"state"`
	Detail       string             `json:"detail,omitempty"`
	Conflicts    []string           `json:"conflicts,omitempty"`
	Generation   uint64             `json:"generation,omitempty"`
	Artifacts    []Want             `json:"artifacts"`
}

// storeApply reconciles Distributions, unless nothing changed since the
// last reconcile, and reports the decision about digest.
func (d *Daemon) storeApply(digest string) (ApplyResult, error) {
	if _, err := object.ParseDigest(digest); err != nil {
		return ApplyResult{}, err
	}
	t, ok, err := d.node.Engine().DistributionTarget(digest, platformName())
	if err != nil {
		return ApplyResult{}, err
	}
	if !ok {
		return ApplyResult{}, fmt.Errorf("%w: no Distribution %s", store.ErrNotFound, digest)
	}
	d.reconcileDistributionsIfChanged()
	out := ApplyResult{Distribution: t, State: "not-selected", Artifacts: []Want{}}
	if r, ok := d.lastResult(t.UID); ok {
		if r.Target.Digest == t.Digest {
			out.State, out.Detail, out.Conflicts, out.Generation = r.State, r.Detail, r.Conflicts, r.Generation
		} else {
			out.State, out.Detail = receive.DistStale, "superseded by "+r.Target.Digest
		}
	}
	for _, w := range d.wants() {
		out.Artifacts = append(out.Artifacts, w)
	}
	slices.SortFunc(out.Artifacts, func(a, b Want) int { return strings.Compare(a.SHA256, b.SHA256) })
	return out, nil
}

func (d *Daemon) artifactRef(w http.ResponseWriter, r *http.Request, role receive.StoreRole, mode receive.StoreMode) (string, bool) {
	if err := d.node.Engine().StoreCanApply(role, mode); err != nil {
		writeStoreError(w, err)
		return "", false
	}
	h, err := artifact.ParseRef(r.PathValue("sha256"))
	if err != nil {
		upgrade.WriteError(w, 400, "bad-request", err.Error())
		return "", false
	}
	return h, true
}

// serveArtifact streams an artifact from the store, for the update plugin
// to serve to peers (which verify the hash themselves). Only an artifact
// this mesh names is served or reported (see servable); any other digest
// gets the answer of an absent one, before the store is looked at, so the
// answer never tells whether another mesh on this machine holds it.
func (d *Daemon) serveArtifact(w http.ResponseWriter, r *http.Request, role receive.StoreRole) {
	h, ok := d.artifactRef(w, r, role, receive.StoreRead)
	if !ok {
		return
	}
	if !d.servable(h) {
		upgrade.WriteError(w, 404, "no-target", "no such artifact")
		return
	}
	path, err := d.artifacts().Path(h)
	if errors.Is(err, artifact.ErrNotFound) {
		upgrade.WriteError(w, 404, "no-target", "no such artifact")
		return
	}
	if err != nil {
		fail(w, 500, "unavailable", err)
		return
	}
	f, err := os.Open(path)
	if err != nil {
		fail(w, 500, "unavailable", err)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		fail(w, 500, "unavailable", err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	w.WriteHeader(200)
	if r.Method != http.MethodHead {
		_, _ = io.Copy(w, f)
	}
}

// putArtifact stores an uploaded artifact that this node wants. The bytes
// must hash to the name; anything else is refused and nothing is kept.
func (d *Daemon) putArtifact(w http.ResponseWriter, r *http.Request, role receive.StoreRole) {
	h, ok := d.artifactRef(w, r, role, receive.StoreWrite)
	if !ok {
		return
	}
	want, wanted := d.wants()[h]
	if !wanted {
		upgrade.WriteError(w, 409, "not-wanted", "this node does not need that artifact")
		return
	}
	if r.ContentLength > artifact.MaxSize {
		upgrade.WriteError(w, 413, "too-large", "artifact too large")
		return
	}
	name := want.Name
	if name == "" {
		name = artifact.DefaultName
	}
	if _, err := d.artifacts().Put(h, name, http.MaxBytesReader(w, r.Body, artifact.MaxSize), artifact.MaxSize); err != nil {
		if errors.Is(err, artifact.ErrMismatch) {
			upgrade.WriteError(w, 400, "mismatch", err.Error())
			return
		}
		fail(w, 400, "bad-request", err)
		return
	}
	d.dists.mu.Lock()
	d.dists.uploads++
	d.dists.mu.Unlock()
	d.log.Info("artifact stored", "sha256", h, "name", name)
	// Wake the loop: a waiting bundle or Program can go ahead.
	d.node.Engine().ServiceFactsChanged()
	upgrade.WriteJSON(w, 200, map[string]string{"sha256": h})
}

// servable reports whether this node hands out the artifact h to the other
// members of its mesh. The artifact store is shared by every mesh on the
// machine, so holding the bytes says nothing about which mesh they belong
// to: a node serves only what its own mesh names (see named).
func (d *Daemon) servable(h string) bool {
	set, err := d.named()
	return err == nil && set[h]
}

// named is the set of artifacts this node's mesh names: what its refs list
// (committed Programs' artifacts, applied bundles and what they name, the
// Program artifacts of a pinned predecessor, the seed's binaries and those
// of an open supervisor switch), and what the versions this node signed
// name: the artifacts of Programs it requested on other nodes, and the
// bundles of its own Distributions with the artifacts those bundles name.
// An artifact stored but not yet named (a bundle fetched for a Distribution
// not applied yet) is not in it until it is.
//
// The set is computed again only when something it is read from changed:
// the store revision and generation, the applied records and staged edits,
// the seed and switch record files, and the trust set. Checking that costs a
// few small reads, so a request costs no scan of the store, however many
// Distributions the mesh has.
func (d *Daemon) named() (map[string]bool, error) {
	key, err := d.namedKey()
	if err != nil {
		return nil, err
	}
	d.dists.mu.Lock()
	set, same, missing := d.dists.named, d.dists.namedKey == key, d.dists.namedMissing
	d.dists.mu.Unlock()
	if same && set != nil && key != "" {
		// A bundle of this node's own Distribution that was not stored
		// names its artifacts once it is.
		s := d.artifacts()
		for _, h := range missing {
			if s.Has(h) {
				same = false
			}
		}
		if same {
			return set, nil
		}
	}
	_, refs, unread := d.references()
	if refs == nil {
		return nil, unread
	}
	set = refs
	missing, err = d.signedNames(set)
	if err != nil {
		return nil, err
	}
	if unread != nil {
		// Serve what is known, but read again next time: the damage may be
		// repaired without any input of the key changing.
		d.warnUnreadOnce(unread)
		return set, nil
	}
	d.dists.mu.Lock()
	d.dists.named, d.dists.namedKey, d.dists.namedMissing = set, key, missing
	d.dists.mu.Unlock()
	return set, nil
}

// namedKey fingerprints what named reads.
func (d *Daemon) namedKey() (string, error) {
	if d.node.Mesh() == "" {
		return "", nil
	}
	inputs, err := d.refsInputs()
	if err != nil {
		return "", err
	}
	rev, err := d.node.Store().Revision()
	if err != nil {
		return "", err
	}
	_, tk := d.trustState()
	// Uploads and discards change what a damaged own bundle reads as.
	d.dists.mu.Lock()
	uploads, discards := d.dists.uploads, d.dists.discards
	d.dists.mu.Unlock()
	var b strings.Builder
	fmt.Fprintf(&b, "%s %d %s %d %d pass %s", inputs, rev, tk, uploads, discards, d.passKey())
	files := []string{}
	if d.cfg.StateDir != "" {
		files = append(files, supervisor.SeedPath(d.cfg.StateDir), filepath.Join(d.cfg.StateDir, "supervisor-switch.json"))
	}
	if d.managed != nil {
		files = append(files, supervisor.SeedPath(d.managed.seed.StateDir))
	}
	for _, f := range files {
		if fi, err := os.Stat(f); err == nil {
			b.WriteString(" " + fsutil.Stamp(fi))
		} else {
			b.WriteString(" -")
		}
	}
	return b.String(), nil
}

// signedNames adds to set what the live Program and Distribution versions
// this node signed name. It returns the bundles of its own Distributions
// that are not stored yet, whose artifacts are not known.
func (d *Daemon) signedNames(set map[string]bool) ([]string, error) {
	if d.node.Mesh() == "" {
		return nil, nil
	}
	rows, err := d.node.Store().BySignerBlobs(d.node.Self())
	if err != nil {
		return nil, err
	}
	bundles := map[string]bool{}
	for _, row := range rows {
		if row.Tomb || (row.Kind != object.KindProgram && row.Kind != object.KindDistribution) {
			continue
		}
		v := row.Version
		if v.Deleted {
			continue
		}
		if v.Object.Kind == object.KindProgram {
			if h := programArtifact(v.Object.Spec); h != "" {
				set[h] = true
			}
			continue
		}
		var spec struct {
			Bundles map[string]struct {
				SHA256 string `json:"sha256"`
			} `json:"bundles"`
			Objects []struct {
				Kind string          `json:"kind"`
				Spec json.RawMessage `json:"spec"`
			} `json:"objects"`
		}
		if json.Unmarshal(v.Object.Spec, &spec) != nil {
			continue
		}
		for _, b := range spec.Bundles {
			if _, err := artifact.ParseRef(b.SHA256); err == nil {
				set[b.SHA256] = true
				bundles[b.SHA256] = true
			}
		}
		for _, o := range spec.Objects {
			if o.Kind != object.KindProgram {
				continue
			}
			if h := programArtifact(o.Spec); h != "" {
				set[h] = true
			}
		}
	}
	names, missing := d.ownBundleArtifacts(bundles)
	for _, h := range names {
		if _, err := artifact.ParseRef(h); err == nil {
			set[h] = true
		}
	}
	return missing, nil
}

// programArtifact is the hex sha256 a Program spec's artifact names, or "".
func programArtifact(raw json.RawMessage) string {
	var spec struct {
		Artifact string `json:"artifact"`
	}
	if json.Unmarshal(raw, &spec) != nil {
		return ""
	}
	h, err := artifact.ParseRef(spec.Artifact)
	if err != nil {
		return ""
	}
	return h
}

// ownBundleArtifacts lists the artifacts, of every platform, that the
// stored bundles of this node's own Distributions name. The creator need
// not be selected, so these bundles are not necessarily extracted here;
// each is read once (per trust set) and remembered while a Distribution of
// this node names it.
func (d *Daemon) ownBundleArtifacts(bundles map[string]bool) (out, missing []string) {
	trust, tk := d.trustState()
	keep := map[string]bool{}
	for h := range bundles {
		key := h + " " + tk
		keep[key] = true
		d.dists.mu.Lock()
		cached, ok := d.dists.ownArtifacts[key]
		d.dists.mu.Unlock()
		if !ok {
			path, err := d.artifacts().Path(h)
			if err != nil {
				missing = append(missing, h)
				continue
			}
			b, err := bundle.Read(path, bundle.Options{SHA256: h, Trust: trust})
			if err != nil && errors.Is(err, bundle.ErrMismatch) {
				// Damaged: drop the bytes, so that good ones can be stored
				// again (Put keeps an existing copy) instead of served to
				// peers who reject them. It counts as missing only once it
				// is gone: a bundle still stored (the discard failed, or
				// found it intact) is read again at the next recompute,
				// not at every request.
				d.discardDamaged(h)
				if _, err := d.artifacts().Path(h); err != nil {
					missing = append(missing, h)
				}
				continue
			}
			if err != nil && !errors.Is(err, bundle.ErrInvalid) {
				// Unreadable now: read again when the set is computed
				// again (not at every request: reading hashes it).
				continue
			}
			cached = []string{}
			if err == nil {
				for _, a := range b.Manifest.Header.Artifacts {
					cached = append(cached, a.SHA256)
				}
			}
			d.dists.mu.Lock()
			if d.dists.ownArtifacts == nil {
				d.dists.ownArtifacts = map[string][]string{}
			}
			d.dists.ownArtifacts[key] = cached
			d.dists.mu.Unlock()
		}
		out = append(out, cached...)
	}
	d.dists.mu.Lock()
	for k := range d.dists.ownArtifacts {
		if !keep[k] {
			delete(d.dists.ownArtifacts, k)
		}
	}
	d.dists.mu.Unlock()
	return out, missing
}

// unreadWarnEvery is how often servable logs that a bundle stays unreadable.
const unreadWarnEvery = time.Minute

// warnUnreadOnce logs the unreadable-references warning at most once per
// unreadWarnEvery, as servable re-reads the references on every call while
// the damage lasts.
func (d *Daemon) warnUnreadOnce(err error) {
	d.dists.mu.Lock()
	due := time.Since(d.dists.unreadWarnAt) >= unreadWarnEvery
	if due {
		d.dists.unreadWarnAt = time.Now()
	}
	d.dists.mu.Unlock()
	if due {
		d.log.Warn("serving artifacts without what could not be read", "err", err)
	}
}
