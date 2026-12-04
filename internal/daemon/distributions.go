package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/artifact"
	"github.com/warren-mesh/warren-mesh/internal/bundle"
	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/version"
)

// Distribution apply on this node. The engine
// decides and commits; this side resolves bundles: it finds the bundle in
// the artifact store, verifies and extracts it to <state>/bundles/<sha256>/,
// rewrites relative Program paths into that directory and hands the objects
// to the engine. Missing artifacts are what the update plugin fetches: it
// learns them from POST /v1/store/apply and uploads them through the store
// API, which accepts only artifacts this node wants.

// healthyAfter is how long every enabled Program a version owns must have run
// for the version to count as healthy without a Rollout.
var healthyAfter = 30 * time.Second

// Program and Distribution states for artifacts that are not there yet.
const (
	stateWaitingArtifact = "waiting-artifact"
	stateCoreUnavailable = "core-unavailable"
	stateDowngrade       = "downgrade"
	// stateInsufficientSpace: the bundle does not fit on the disk now. It is
	// not cached as a refusal; extraction is retried with a backoff.
	stateInsufficientSpace = "insufficient-space"
	stateExtractFailed     = "extract-failed"
)

// Backoff after a failed extraction on this node's side (disk full, write
// errors): from 10 s, doubling, up to 10 min; cleared when the store
// generation changes or free space grows.
const (
	extractBackoffMin = 10 * time.Second
	extractBackoffMax = 10 * time.Minute
	freeGrowth        = 1 << 20
)

type extractBackoff struct {
	until  time.Time
	delay  time.Duration
	gen    uint64
	free   uint64
	state  string
	detail string
	// grow is how much free space must come back before an
	// insufficient-space backoff ends early.
	grow uint64
}

// Want is an artifact this node needs and the update plugin may fetch.
type Want struct {
	SHA256 string   `json:"sha256"`
	Name   string   `json:"name,omitempty"`
	URLs   []string `json:"urls,omitempty"`
}

type distState struct {
	mu sync.Mutex
	// wanted are artifacts this node needs, by hex sha256: bundles of
	// eligible Distributions and the artifacts their bundles name. Program
	// artifacts are computed from the committed Programs.
	wanted map[string]Want
	// refused remembers bundles that failed verification, keyed by the
	// bundle, what it was checked against (name, version, platform) and the
	// trust set: a refusal for the wrong Distribution or a missing key must
	// not outlive them.
	refused map[string]string
	// verified keeps bundles that passed verification and extraction, keyed
	// like refused, so a Distribution that waits (downgrade, core, conflict)
	// is not hashed and scanned again every round.
	verified map[string]*bundle.Bundle
	backoff  map[string]*extractBackoff
	// freeBytes and extractFn are the free-space check and extraction,
	// replaced in tests.
	freeBytes func(dir string) (uint64, error)
	extractFn func(path, root string, opt bundle.Options) (*bundle.Bundle, error)
	// pins caches the ServiceName uids a bundle's Services pin, keyed like
	// refused (bundle, platform, trust set).
	pins map[string][]string
	// ownArtifacts caches the artifacts the bundles of this node's own
	// Distributions name, keyed by bundle and trust set, for servable.
	ownArtifacts map[string][]string
	// reported are the uids the last round published a Status for; nil
	// before the first round (status_owners.go).
	reported map[string]bool
	// named caches the set of artifacts this node's mesh names, for
	// servable, and namedKey fingerprints what it was computed from.
	named    map[string]bool
	namedKey string
	// namedMissing are own Distributions' bundles that were not stored
	// when named was computed.
	namedMissing []string
	// last is the last round's result per Distribution uid, for the store
	// API.
	last map[string]receive.DistResult
	gcAt time.Time
	// refsSig is the reference list last written to <lib>/refs/<mesh>.
	refsSig     string
	refsWritten bool
	refsGen     string
	// unreadWarnAt is when servable last warned of an unreadable bundle.
	unreadWarnAt time.Time
	runMu        sync.Mutex
	// refetched is, per Distribution identity that stays stale, when it
	// was last refetched and how long to wait before the next one.
	refetched map[string]refetchState
	// uploads counts artifacts stored through the store API. ranGen and
	// ranUploads are the store generation and that count a completed
	// reconcile started from (ran once one did), so the store API's apply
	// reconciles only when something changed since. runs counts reconciles,
	// for tests.
	uploads, ranUploads uint64
	ranGen              uint64
	ranRev              int64
	ran                 bool
	ranPass             string // passKey when the last reconcile started
	runs                uint64
	// discards counts damaged artifacts found, for the reconciler's
	// fingerprint: a pass that drops one must not match the pass after
	// the artifact was stored again.
	discards uint64
}

// artifacts is the shared binary store as this mesh uses it: what it puts or
// looks up is claimed for this mesh under the store's lock.
func (d *Daemon) artifacts() *artifact.Store {
	return &artifact.Store{Dir: d.cfg.LibDir, Mesh: d.meshName(), State: d.cfg.StateDir}
}

func (d *Daemon) bundlesRoot() string { return filepath.Join(d.cfg.StateDir, "bundles") }

func platformName() string { return runtime.GOOS + "/" + runtime.GOARCH }

// trustState is the preset trust of this node, the release keys plus the
// committed Node's trust.keys, with the canonical sorted form of those keys
// for cache keys. Both come from one read of the Node.
func (d *Daemon) trustState() (*bundle.Trust, string) {
	var raw []string
	if v, err := d.committed(object.KindNode, object.FixedName); err == nil {
		var spec struct {
			Trust struct {
				Keys []string `json:"keys"`
			} `json:"trust"`
		}
		if json.Unmarshal(v.Object.Spec, &spec) == nil {
			raw = spec.Trust.Keys
		}
	}
	var canon []string
	for _, k := range raw {
		pk, err := bundle.ParseTrustKey(k)
		if err != nil {
			canon = nil
			break
		}
		canon = append(canon, pk.String())
	}
	slices.Sort(canon)
	canon = slices.Compact(canon)
	t, err := bundle.NewTrust(true, canon...)
	if err != nil {
		t, _ = bundle.NewTrust(true)
		canon = nil
	}
	return t, strings.Join(canon, ",")
}

// verdictKey keys a verification outcome by everything it depends on:
// bundle, Want and the trust set (tk, from trustState).
func verdictKey(hexsum string, w bundle.Want, tk string) string {
	return strings.Join([]string{hexsum, w.Name, w.Version, w.Platform, tk}, "|")
}

// pruneVerdicts drops cached refusals of bundles outside live and of an
// older trust set. Pins are pruned by reconcileServiceNames.
func (d *Daemon) pruneVerdicts(live map[string]bool, tk string) {
	keep := func(key string) bool {
		f := strings.Split(key, "|")
		return len(f) == 5 && live[f[0]] && f[4] == tk
	}
	d.dists.mu.Lock()
	defer d.dists.mu.Unlock()
	for k := range d.dists.refused {
		if !keep(k) {
			delete(d.dists.refused, k)
		}
	}
	for k := range d.dists.verified {
		if !keep(k) {
			delete(d.dists.verified, k)
		}
	}
	for k := range d.dists.backoff {
		if !keep(k) {
			delete(d.dists.backoff, k)
		}
	}
}

// reconcileDistributions is the loop's step: apply what concerns this node,
// publish Distribution Status, mark healthy versions, and as a creator keep
// ServiceName endorsements in line.
func (d *Daemon) reconcileDistributions() {
	if d.node.Mesh() == "" {
		return
	}
	d.dists.runMu.Lock()
	defer d.dists.runMu.Unlock()
	d.reconcileDistributionsLocked()
}

// reconcileDistributionsIfChanged is reconcileDistributions for the store
// API's apply: it reconciles only when the store generation moved or an
// artifact was uploaded since the last completed reconcile, or the store
// revision moved (a Distribution that arrived from a peer bumps the
// revision, not the generation). Every call
// costs a reconcile of every Distribution, and any member can publish
// Distributions, so an update plugin calling apply once per Distribution
// would otherwise cost the square of their number. Anything else that
// changes a decision (backoffs, free space) is picked up by the daemon's
// loop within seconds.
func (d *Daemon) reconcileDistributionsIfChanged() {
	if d.node.Mesh() == "" {
		return
	}
	d.dists.runMu.Lock()
	defer d.dists.runMu.Unlock()
	if !d.distributionsFresh() {
		d.reconcileDistributionsLocked()
	}
}

// distributionsFresh says whether nothing changed since the last completed
// reconcile started: the store generation and revision are the same and no
// artifact was uploaded. The reconcile's own Status writes move the
// revision, so the call after a reconcile may run one more, which then
// writes nothing.
func (d *Daemon) distributionsFresh() bool {
	gen, err := d.node.Store().LastGen()
	if err != nil {
		return false
	}
	rev, err := d.node.Store().Revision()
	if err != nil {
		return false
	}
	d.dists.mu.Lock()
	defer d.dists.mu.Unlock()
	return d.dists.ran && d.dists.ranGen == gen && d.dists.ranRev == rev && d.dists.ranUploads == d.dists.uploads && d.dists.ranPass == d.passKey()
}

func (d *Daemon) reconcileDistributionsLocked() {
	e := d.node.Engine()
	platform := platformName()
	// What this run starts from: a commit or upload during it makes the
	// next apply reconcile again.
	gen, genErr := d.node.Store().LastGen()
	rev, revErr := d.node.Store().Revision()
	d.dists.mu.Lock()
	uploads := d.dists.uploads
	pass := d.passKey()
	d.dists.runs++
	d.dists.mu.Unlock()
	results, err := e.ReconcileDistributions(platform)
	if err != nil {
		d.log.Warn("reconcile distributions", "err", err)
		return
	}
	defer func() {
		d.dists.mu.Lock()
		d.dists.ran, d.dists.ranGen, d.dists.ranRev, d.dists.ranUploads, d.dists.ranPass = genErr == nil && revErr == nil, gen, rev, uploads, pass
		d.dists.mu.Unlock()
	}()
	changed := false
	wanted := map[string]Want{}
	for i, r := range results {
		if r.Need {
			r, err = d.applyBundle(r.Target, platform, wanted)
			if err != nil {
				d.log.Warn("apply distribution", "distribution", r.Target.Name, "err", err)
				continue
			}
			results[i] = r
		}
		if (r.State == receive.DistApplied || r.State == receive.DistHealthy) && r.Target.Bundle != "" {
			d.wantHeaderArtifacts(r.Target.Bundle, platform, wanted)
		}
		changed = changed || (r.State == receive.DistApplied && r.Generation != 0) || (r.State == receive.DistRemoved && r.Generation != 0)
	}
	live := map[string]bool{}
	for _, r := range results {
		if r.Target.Bundle != "" {
			live[r.Target.Bundle] = true
		}
	}
	_, tk := d.trustState()
	d.pruneVerdicts(live, tk)
	d.dists.mu.Lock()
	d.dists.wanted = wanted
	// Only this round's results: a uid that no longer concerns the node
	// (deleted, re-created, never selecting it) is not kept forever.
	d.dists.last = make(map[string]receive.DistResult, len(results))
	for _, r := range results {
		d.dists.last[r.Target.UID] = r
	}
	d.dists.mu.Unlock()
	if changed {
		if err := d.reconcile(); err != nil {
			d.log.Warn("reconcile after distribution", "err", err)
		}
	}
	// The refetch backoff stays while an identity is stale or in any state
	// that is not current; it starts over only once the identity is current
	// (or gone).
	keep := map[string]bool{}
	for _, r := range results {
		if r.Refetch || (r.State != receive.DistApplied && r.State != receive.DistHealthy) {
			keep[r.Target.Key] = true
		}
	}
	d.pruneRefetched(keep)
	reported := map[string]bool{}
	for _, r := range results {
		if !r.Quiet && r.State != "" {
			reported[r.Target.UID] = true
			d.publishDistStatus(r)
		}
		if r.Refetch {
			d.refetchDist(r.Target)
		}
	}
	d.dists.mu.Lock()
	d.dists.reported = reported
	d.dists.mu.Unlock()
	d.sweepStatus()
	d.syncRefs()
	d.markHealthy()
	d.reconcileServiceNames()
}

// applyBundle resolves a bundle Distribution and applies it.
func (d *Daemon) applyBundle(t receive.DistTarget, platform string, wanted map[string]Want) (receive.DistResult, error) {
	res := receive.DistResult{Target: t}
	if t.Format != bundle.Format {
		res.State, res.Detail = receive.DistRefused, fmt.Sprintf("bundle format %d is not supported", t.Format)
		return res, nil
	}
	want := bundle.Want{Name: t.Name, Version: t.Version, Platform: platform}
	trust, tk := d.trustState()
	vkey := verdictKey(t.Bundle, want, tk)
	d.dists.mu.Lock()
	why := d.dists.refused[vkey]
	d.dists.mu.Unlock()
	if why != "" {
		res.State, res.Detail = receive.DistRefused, why
		return res, nil
	}
	store := d.artifacts()
	path, err := store.Use(t.Bundle)
	if errors.Is(err, artifact.ErrNotFound) {
		wanted[t.Bundle] = Want{SHA256: t.Bundle, Name: "bundle.tar.gz"}
		res.State, res.Detail = stateWaitingArtifact, "sha256:"+t.Bundle
		return res, nil
	}
	if err != nil {
		return res, err
	}
	d.dists.mu.Lock()
	b := d.dists.verified[vkey]
	d.dists.mu.Unlock()
	if b != nil {
		if fi, err := os.Stat(b.Dir); err != nil || !fi.IsDir() || !fileExists(filepath.Join(b.Dir, bundle.ManifestName)) {
			b = nil // collected meanwhile: extract again
		}
	}
	if b == nil {
		if r, wait := d.extractBackoff(vkey, res); wait {
			return r, nil
		}
		b, err = d.extract(path, vkey, t.Bundle, want, trust)
		if err != nil {
			var ns *bundle.NoSpaceError
			switch {
			case errors.Is(err, bundle.ErrMismatch):
				// The stored bytes are damaged, not the bundle refused:
				// drop them and fetch the bundle again.
				if gone, derr := store.Discard(t.Bundle); derr != nil {
					return res, derr
				} else if gone {
					d.log.Warn("stored bundle did not match its sha256, fetching it again", "sha256", t.Bundle)
				}
				wanted[t.Bundle] = Want{SHA256: t.Bundle, Name: "bundle.tar.gz"}
				res.State, res.Detail = stateWaitingArtifact, "sha256:"+t.Bundle
				return res, nil
			case errors.Is(err, bundle.ErrInvalid):
				d.dists.mu.Lock()
				if d.dists.refused == nil {
					d.dists.refused = map[string]string{}
				}
				d.dists.refused[vkey] = err.Error()
				d.dists.mu.Unlock()
				res.State, res.Detail = receive.DistRefused, err.Error()
				return res, nil
			case errors.As(err, &ns):
				// Wait for at least the shortfall, and for the compressed size.
				grow := ns.Need + ns.Margin - min(ns.Free, ns.Need+ns.Margin)
				if fi, serr := os.Stat(path); serr == nil {
					grow = max(grow, uint64(fi.Size()))
				}
				d.failExtract(vkey, stateInsufficientSpace, err.Error(), grow)
				res.State, res.Detail = stateInsufficientSpace, err.Error()
				return res, nil
			}
			d.failExtract(vkey, stateExtractFailed, err.Error(), 0)
			return res, err
		}
		d.dists.mu.Lock()
		if d.dists.verified == nil {
			d.dists.verified = map[string]*bundle.Bundle{}
		}
		d.dists.verified[vkey] = b
		delete(d.dists.backoff, vkey)
		d.dists.mu.Unlock()
	}
	h := b.Manifest.Header
	if h.Core != "" {
		// A core below the running version is a downgrade (a Rollout
		// rollback to the pinned predecessor excepted, which does not come
		// through here).
		if err := bundle.CheckCoreVersion(h.Version, version.Version); err != nil {
			res.State, res.Detail = stateDowngrade, fmt.Sprintf("core %s is below the running %s", h.Version, version.Version)
			return res, nil
		}
		if b.Signer == nil {
			res.State, res.Detail = receive.DistRefused, "a core bundle must be a signed preset"
			return res, nil
		}
		return d.applyCore(t, b, platform, wanted)
	}
	for _, a := range h.Artifacts {
		if a.Platform == platform && !store.Has(a.SHA256) {
			wanted[a.SHA256] = Want{SHA256: a.SHA256, Name: a.Name, URLs: a.URLs}
		}
	}
	objs, err := rewritePaths(b.Manifest.Objects, b.Dir)
	if err != nil {
		res.State, res.Detail = receive.DistRefused, err.Error()
		return res, nil
	}
	return d.node.Engine().ApplyBundle(t, objs, platform)
}

func (d *Daemon) freeSpace(dir string) (uint64, error) {
	d.dists.mu.Lock()
	f := d.dists.freeBytes
	d.dists.mu.Unlock()
	if f == nil {
		f = fsutil.FreeBytes
	}
	return f(dir)
}

func (d *Daemon) extract(path, vkey, hexsum string, want bundle.Want, trust *bundle.Trust) (*bundle.Bundle, error) {
	d.dists.mu.Lock()
	ex := d.dists.extractFn
	d.dists.mu.Unlock()
	if ex == nil {
		ex = bundle.Extract
	}
	root := d.bundlesRoot()
	return ex(path, root, bundle.Options{SHA256: hexsum, Want: want, Trust: trust,
		FreeBytes: func() (uint64, error) {
			f, err := d.freeSpace(root)
			if err != nil {
				return math.MaxUint64, nil // unknown: no limit
			}
			return f, nil
		}})
}

// extractBackoff reports the state to give while a failed extraction waits,
// unless the store generation changed or free space grew since.
func (d *Daemon) extractBackoff(vkey string, res receive.DistResult) (receive.DistResult, bool) {
	d.dists.mu.Lock()
	bo := d.dists.backoff[vkey]
	d.dists.mu.Unlock()
	if bo == nil || !time.Now().Before(bo.until) {
		return res, false
	}
	gen, _ := d.node.Store().LastGen()
	free, err := d.freeSpace(d.bundlesRoot())
	if bo.state == stateInsufficientSpace {
		// Only space helps; store generations do not.
		if err == nil && free >= bo.free+bo.grow {
			return res, false
		}
	} else if gen != bo.gen || (err == nil && free > bo.free+freeGrowth) {
		return res, false
	}
	res.State, res.Detail = bo.state, bo.detail
	return res, true
}

// failExtract records a failed extraction and doubles its backoff.
func (d *Daemon) failExtract(vkey, state, detail string, grow uint64) {
	gen, _ := d.node.Store().LastGen()
	free, _ := d.freeSpace(d.bundlesRoot())
	d.dists.mu.Lock()
	defer d.dists.mu.Unlock()
	if d.dists.backoff == nil {
		d.dists.backoff = map[string]*extractBackoff{}
	}
	delay := extractBackoffMin
	if bo := d.dists.backoff[vkey]; bo != nil {
		delay = min(bo.delay*2, extractBackoffMax)
	}
	d.dists.backoff[vkey] = &extractBackoff{until: time.Now().Add(delay), delay: delay, gen: gen, free: free, state: state, detail: detail, grow: grow}
}

// wantHeaderArtifacts adds the missing artifacts an applied bundle names,
// with their URLs, so the update plugin can fetch them.
func (d *Daemon) wantHeaderArtifacts(hexsum, platform string, wanted map[string]Want) {
	m, err := readExtracted(filepath.Join(d.bundlesRoot(), hexsum))
	if err != nil {
		return
	}
	s := d.artifacts()
	for _, a := range m.Header.Artifacts {
		if a.Platform == platform && !s.Has(a.SHA256) {
			wanted[a.SHA256] = Want{SHA256: a.SHA256, Name: a.Name, URLs: a.URLs}
		}
	}
}

// rewritePaths points the relative paths of a bundle's Programs into its
// extracted directory: `path`, and `workdir`, which defaults to the
// directory itself.
func rewritePaths(objs []object.Object, dir string) ([]object.Object, error) {
	out := make([]object.Object, 0, len(objs))
	for _, o := range objs {
		if o.Kind == object.KindProgram {
			var spec map[string]json.RawMessage
			if json.Unmarshal(o.Spec, &spec) == nil {
				var p, wd string
				_ = json.Unmarshal(spec["path"], &p)
				_ = json.Unmarshal(spec["workdir"], &wd)
				if bundle.ClassifyPath(runtime.GOOS, p) == bundle.PathInvalid {
					return nil, fmt.Errorf("the Program/%s path %q is rooted but not absolute on %s", o.Metadata.Name, p, runtime.GOOS)
				}
				if bundle.ClassifyPath(runtime.GOOS, wd) == bundle.PathInvalid {
					return nil, fmt.Errorf("the Program/%s workdir %q is rooted but not absolute on %s", o.Metadata.Name, wd, runtime.GOOS)
				}
				if p != "" && bundle.ClassifyPath(runtime.GOOS, p) == bundle.PathRelative {
					spec["path"], _ = json.Marshal(filepath.Join(dir, filepath.FromSlash(p)))
				}
				switch {
				case wd == "" || wd == ".":
					spec["workdir"], _ = json.Marshal(dir)
				case bundle.ClassifyPath(runtime.GOOS, wd) == bundle.PathRelative:
					spec["workdir"], _ = json.Marshal(filepath.Join(dir, filepath.FromSlash(wd)))
				}
				o.Spec, _ = json.Marshal(spec)
			}
		}
		out = append(out, o)
	}
	return out, nil
}

func distStatusName(t receive.DistTarget) string {
	return "distribution." + t.Name + "." + t.UID
}

// publishDistStatus publishes Status `distribution.<name>.<uid>` when it
// changed. The creator's ServiceName reconciliation reads `applied` with the
// exact digest as the evidence that this node committed it.
func (d *Daemon) publishDistStatus(r receive.DistResult) {
	if r.State == "" || r.Target.UID == "" {
		return
	}
	body := object.StatusBody{State: r.State, Subject: r.Target.Digest, Detail: r.Detail}
	if len(r.Conflicts) > 0 {
		body.Detail = "conflict: " + strings.Join(r.Conflicts, ", ")
	}
	if len(body.Detail) > 4096 {
		body.Detail = body.Detail[:4096]
	}
	name := distStatusName(r.Target)
	self := d.node.Self()
	id := object.Identity{Kind: object.KindStatus, Scope: self, Name: name}
	if row, v, err := d.node.Store().VersionBlob(id.Key(), self); err == nil && !row.Tomb {
		var was object.StatusBody
		if json.Unmarshal(v.Object.Body, &was) == nil && was.State == body.State && was.Subject == body.Subject && was.Detail == body.Detail {
			return
		}
	}
	body.Since = time.Now().UTC().Format(time.RFC3339)
	if _, err := d.node.Engine().Publish(statusObject(self, name, body), false); err != nil {
		d.log.Debug("publish distribution status", "name", name, "err", err)
	}
}

// markHealthy records versions whose enabled Programs all ran for
// healthyAfter.
func (d *Daemon) markHealthy() {
	rows, err := d.node.Engine().AppliedDistributions()
	if err != nil {
		return
	}
	progs := map[string]ProgramStatus{}
	for _, p := range d.Programs() {
		progs[p.Name] = p
	}
	// Under a Rollout its health check decides (rollout.go).
	underRollout := map[string]bool{}
	if recs, err := d.node.Store().RolloutRecords(); err == nil {
		for _, r := range recs {
			underRollout[r.Digest] = true
		}
	}
	now := time.Now()
	for _, a := range rows {
		if a.State != store.AppliedCurrent || a.HealthyAt != 0 || underRollout[a.Digest] {
			continue
		}
		healthy := true
		for key := range a.Objects {
			id, err := object.ParseKey(key)
			if err != nil || id.Kind != object.KindProgram {
				continue
			}
			p, ok := progs[id.Name]
			if !ok {
				healthy = false
				break
			}
			if !p.Enabled {
				continue
			}
			since, err := time.Parse(time.RFC3339, p.Since)
			if p.State != "running" || err != nil || now.Sub(since) < healthyAfter {
				healthy = false
				break
			}
		}
		if healthy {
			if err := d.node.Engine().MarkDistributionHealthy(a.Digest, now.UnixNano()); err != nil {
				d.log.Debug("mark distribution healthy", "err", err)
			}
		}
	}
}

// reconcileServiceNames gives the engine the ServiceName pins of this
// node's bundle Distributions (read from the artifact store) and lets it
// endorse or revoke.
func (d *Daemon) reconcileServiceNames() {
	self := d.node.Self()
	rows, err := d.node.Store().BySigner(self)
	if err != nil {
		return
	}
	pins := map[string]map[string][]string{}
	trust, tk := d.trustState()
	used := map[string]bool{}
	for _, row := range rows {
		if row.Kind != object.KindDistribution || row.Tomb {
			continue
		}
		v, err := d.node.Store().Blob(row.Digest)
		if err != nil {
			continue
		}
		var spec struct {
			Bundles map[string]struct {
				SHA256 string `json:"sha256"`
			} `json:"bundles"`
		}
		if json.Unmarshal(v.Object.Spec, &spec) != nil || len(spec.Bundles) == 0 {
			continue
		}
		byPlatform := map[string][]string{}
		for plat, b := range spec.Bundles {
			used[verdictKey(b.SHA256, bundle.Want{Platform: plat}, tk)] = true
			byPlatform[plat] = d.bundlePins(b.SHA256, plat, trust, tk)
		}
		pins[row.Digest] = byPlatform
	}
	d.dists.mu.Lock()
	for k := range d.dists.pins {
		if !used[k] {
			delete(d.dists.pins, k)
		}
	}
	d.dists.mu.Unlock()
	if err := d.node.Engine().ReconcileServiceNames(pins); err != nil {
		d.log.Debug("reconcile service names", "err", err)
	}
}

// bundlePins reads the ServiceName uids a bundle's Services pin. Each (bundle, platform, trust set) is read once; one that is not in the
// store yet is read once it arrives.
func (d *Daemon) bundlePins(hexsum, platform string, trust *bundle.Trust, tk string) []string {
	pkey := verdictKey(hexsum, bundle.Want{Platform: platform}, tk)
	d.dists.mu.Lock()
	cached, ok := d.dists.pins[pkey]
	d.dists.mu.Unlock()
	if ok {
		return cached
	}
	path, err := d.artifacts().Path(hexsum)
	if err != nil {
		return nil
	}
	var uids []string
	if b, err := bundle.Read(path, bundle.Options{SHA256: hexsum, Trust: trust, Want: bundle.Want{Platform: platform}}); err == nil {
		uids = receive.PinnedServiceNames(b.Manifest.Objects)
	} else if !errors.Is(err, bundle.ErrInvalid) || errors.Is(err, bundle.ErrMismatch) {
		// Damaged bytes are read again once they were fetched again.
		return nil
	}
	d.dists.mu.Lock()
	if d.dists.pins == nil {
		d.dists.pins = map[string][]string{}
	}
	d.dists.pins[pkey] = uids
	d.dists.mu.Unlock()
	return uids
}

// wants lists the artifacts this node needs now: those of eligible bundles
// and the artifacts of committed Programs that are not in the store.
func (d *Daemon) wants() map[string]Want {
	out := map[string]Want{}
	d.dists.mu.Lock()
	for h, w := range d.dists.wanted {
		out[h] = w
	}
	d.dists.mu.Unlock()
	objs, _, _, err := d.current()
	if err != nil {
		return out
	}
	s := d.artifacts()
	for _, o := range objs {
		if o.Kind != object.KindProgram {
			continue
		}
		var spec struct {
			Artifact string `json:"artifact"`
		}
		if json.Unmarshal(o.Spec, &spec) != nil || spec.Artifact == "" {
			continue
		}
		h, err := artifact.ParseRef(spec.Artifact)
		if err != nil || s.Has(h) {
			continue
		}
		if _, ok := out[h]; !ok {
			out[h] = Want{SHA256: h, Name: o.Metadata.Name}
		}
	}
	return out
}

// discardDamaged drops a stored artifact whose bytes do not hash to its
// sha256, so it is wanted and fetched again, and reports why the Program
// waits.
func (d *Daemon) discardDamaged(hexsum string) string {
	gone, err := d.artifacts().Discard(hexsum)
	if err != nil {
		return "the stored artifact does not match its sha256: " + err.Error()
	}
	// Counted either way: bytes found intact again under the lock are
	// looked at by the next pass.
	d.dists.mu.Lock()
	d.dists.discards++
	d.dists.mu.Unlock()
	if gone {
		d.log.Warn("stored artifact did not match its sha256, fetching it again", "sha256", hexsum)
	}
	return stateWaitingArtifact
}

// artifactPath resolves a Program's artifact in the store, or says why the
// Program cannot run yet.
func (d *Daemon) artifactPath(ref string) (string, string) {
	h, err := artifact.ParseRef(ref)
	if err != nil {
		return "", err.Error()
	}
	path, err := d.artifacts().Use(h)
	if errors.Is(err, artifact.ErrNotFound) {
		return "", stateWaitingArtifact
	}
	if err != nil {
		return "", err.Error()
	}
	return path, ""
}

// lastResult is the last decision about a Distribution uid.
func (d *Daemon) lastResult(uid string) (receive.DistResult, bool) {
	d.dists.mu.Lock()
	defer d.dists.mu.Unlock()
	r, ok := d.dists.last[uid]
	return r, ok
}

type refetchState struct {
	last time.Time
	wait time.Duration
}

const (
	refetchFirst = time.Minute
	refetchMax   = time.Hour
)

// refetchDue reports whether a refetch of key may go out now and starts its
// backoff: a minute at first, then doubling up to an hour while it stays
// stale.
func (d *Daemon) refetchDue(key string, now time.Time) bool {
	d.dists.mu.Lock()
	defer d.dists.mu.Unlock()
	if d.dists.refetched == nil {
		d.dists.refetched = map[string]refetchState{}
	}
	st, ok := d.dists.refetched[key]
	if !ok {
		d.dists.refetched[key] = refetchState{last: now, wait: refetchFirst}
		return true
	}
	if now.Sub(st.last) < st.wait {
		return false
	}
	d.dists.refetched[key] = refetchState{last: now, wait: min(st.wait*2, refetchMax)}
	return true
}

// pruneRefetched forgets identities not in keep (current or gone), so the
// next staleness starts at a minute again.
func (d *Daemon) pruneRefetched(keep map[string]bool) {
	d.dists.mu.Lock()
	defer d.dists.mu.Unlock()
	for k := range d.dists.refetched {
		if !keep[k] {
			delete(d.dists.refetched, k)
		}
	}
}

// refetchDist asks the peers for the creator's version of a Distribution
// identity when a version ordered below the applied one was seen:
// the newer version the node applied is somewhere in the mesh. Backs off per
// identity while it stays stale.
func (d *Daemon) refetchDist(t receive.DistTarget) {
	if t.Key == "" || !d.refetchDue(t.Key, time.Now()) {
		return
	}
	for _, peer := range d.node.PeersUp() {
		d.spawn(func() {
			ctx, cancel := context.WithTimeout(d.ctx, 30*time.Second)
			defer cancel()
			if err := d.node.Peer().Refetch(ctx, peer, t.Key, t.Creator); err != nil {
				d.log.Debug("refetch distribution", "peer", d.node.NameOf(peer), "err", err)
			}
		})
	}
}

func fileExists(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.Mode().IsRegular()
}
