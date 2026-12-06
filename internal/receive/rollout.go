package receive

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// Rollouts. A Distribution with `rollout: required`
// is applied on a node only while the creator's Rollout for its exact digest
// opens the wave holding the node. Each node journals its own progress on
// the attempt (Rollout uid, Distribution digest) and publishes it as Status
// `rollout.<name>.<uid>`; that Status is the evidence later waves wait for.

var hlcZero hlc.Time

const (
	defaultHealthyRunning = 30 * time.Second
	defaultHealthyTimeout = 10 * time.Minute
)

type rolloutSpec struct {
	Distribution string     `json:"distribution"`
	Waves        [][]string `json:"waves"`
	Healthy      *struct {
		Running string   `json:"running"`
		Present []string `json:"present"`
		Timeout string   `json:"timeout"`
	} `json:"healthy"`
	OnFailure string   `json:"onFailure"`
	Paused    bool     `json:"paused"`
	Skip      []string `json:"skip"`
}

// rolloutClock is the in-process start of an attempt's healthy timeout. A
// restart starts it again, so a clock step never fails an attempt early.
type rolloutClock struct {
	start time.Duration
}

// RolloutCheck is what the host evaluates for an applied attempt.
type RolloutCheck struct {
	Rollout string        `json:"rollout"` // uid
	Name    string        `json:"name"`
	Digest  string        `json:"digest"`
	Running time.Duration `json:"running"`
	Present []string      `json:"present,omitempty"`
	// Programs are the enabled Programs the attempt owns on this node.
	Objects map[string]string `json:"objects"`
	// Generation is the candidate generation (a guard on it must be
	// confirmed first).
	Generation uint64 `json:"generation"`
	// Core says the attempt is a Warren upgrade (it must be promoted).
	Core bool `json:"core,omitempty"`
	// At is when the candidate was committed here (wall, unix ns):
	// Programs it changed count only from a start after it.
	At int64 `json:"at"`
}

// rolloutGate is the Rollout's verdict about one Distribution version.
type rolloutGate struct {
	v       *object.Version
	spec    rolloutSpec
	uid     string
	key     string // uid:digest
	open    bool
	failure string // a terminal failure seen in an earlier or the same wave
	detail  string
}

func rolloutStatusName(name, uid string) string { return "rollout." + name + "." + uid }

func (g *rolloutGate) running() time.Duration {
	if g.spec.Healthy != nil && g.spec.Healthy.Running != "" {
		if d, err := time.ParseDuration(g.spec.Healthy.Running); err == nil {
			return d
		}
	}
	return defaultHealthyRunning
}

func (g *rolloutGate) timeout() time.Duration {
	if g.spec.Healthy != nil && g.spec.Healthy.Timeout != "" {
		if d, err := time.ParseDuration(g.spec.Healthy.Timeout); err == nil {
			return d
		}
	}
	return defaultHealthyTimeout
}

// rolloutGate finds the creator's Rollout for the Distribution version and
// decides whether the wave holding this node is open.
func (e *Engine) rolloutGate(dist *object.Version) (*rolloutGate, error) {
	id := object.Identity{Kind: object.KindRollout, Scope: dist.Signer, Name: dist.Object.Metadata.Name}
	v, err := e.writtenVersion(id, dist.Signer)
	if err != nil {
		return nil, err
	}
	g := &rolloutGate{}
	if v == nil || v.Deleted || !e.view.Allows(v) {
		g.detail = "no Rollout for this version yet"
		return g, nil
	}
	if object.UnknownFields(&v.Object) != nil {
		g.detail = "the Rollout has unknown fields"
		return g, nil
	}
	if err := json.Unmarshal(v.Object.Spec, &g.spec); err != nil {
		g.detail = "the Rollout is malformed"
		return g, nil
	}
	g.v, g.uid = v, v.Object.Metadata.UID
	digest := dist.Digest.String()
	g.key = g.uid + ":" + digest
	if g.spec.Distribution != digest {
		g.detail = "the Rollout names another version"
		return g, nil
	}
	self := e.Self()
	mine := len(g.spec.Waves)
	listed := map[string]int{}
	for i, w := range g.spec.Waves {
		for _, k := range w {
			listed[k] = i
			if k == self {
				mine = i
			}
		}
	}
	// A terminal failure from an earlier or the same wave closes the
	// attempt here; once this node has applied the attempt, a failure in
	// any wave does (onFailure runs on every node that applied it). Selected
	// nodes in no wave are the last wave: their evidence counts as the last
	// wave's. Only nodes a wave lists or the Distribution selects count:
	// anyone else's Status says nothing about the attempt.
	_, err = e.db.RolloutRecordFor(g.uid, digest)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	applied := err == nil
	var dspec *distSpec
	var p policy
	for _, key := range e.view.Keys() {
		wave, ok := listed[key]
		if !ok {
			wave = len(g.spec.Waves)
			if dspec == nil {
				if dspec, err = decodeDist(dist); err != nil {
					g.detail = "the Distribution is malformed"
					return g, nil
				}
				if p, err = e.policy(); err != nil {
					return nil, err
				}
			}
			platform := ""
			if key != self {
				if platform, err = e.nodePlatform(key); err != nil {
					return nil, err
				}
			}
			selected, _, _, err := e.selection(p, dspec, dist.Signer, key, platform)
			if err != nil {
				return nil, err
			}
			if !selected {
				continue
			}
		}
		// A skipped node is not waited for, and its failure does not stop
		// the others (the operator's way past a node).
		if (wave > mine && !applied) || (key != self && slices.Contains(g.spec.Skip, key)) {
			continue
		}
		state, err := e.rolloutEvidence(key, dist.Object.Metadata.Name, g.uid, digest)
		if err != nil {
			return nil, err
		}
		if store.RolloutFailure(state) {
			g.failure = e.view.Name(key)
			if g.failure == "" {
				g.failure = key
			}
			g.failure += " reported " + state
			g.detail = "the rollout stopped: " + g.failure
			return g, nil
		}
	}
	if g.spec.Paused {
		g.detail = "the Rollout is paused"
		return g, nil
	}
	for i := 0; i < mine && i < len(g.spec.Waves); i++ {
		for _, k := range g.spec.Waves[i] {
			if slices.Contains(g.spec.Skip, k) {
				continue
			}
			state, err := e.rolloutEvidence(k, dist.Object.Metadata.Name, g.uid, digest)
			if err != nil {
				return nil, err
			}
			if state != store.RolloutHealthy {
				name := e.view.Name(k)
				if name == "" {
					name = k
				}
				g.detail = fmt.Sprintf("wave %d waits for healthy evidence from %s", i+1, name)
				return g, nil
			}
		}
	}
	g.open = true
	return g, nil
}

// rolloutEvidence is a node's published state for the attempt; this node
// reads its own journaled decision.
func (e *Engine) rolloutEvidence(key, name, uid, digest string) (string, error) {
	if key == e.Self() {
		r, err := e.db.RolloutRecordFor(uid, digest)
		if errors.Is(err, store.ErrNotFound) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		return r.Decision, nil
	}
	v, err := e.writtenVersion(object.Identity{Kind: object.KindStatus, Scope: key, Name: rolloutStatusName(name, uid)}, key)
	if err != nil || v == nil || v.Deleted {
		return "", err
	}
	var body object.StatusBody
	if json.Unmarshal(v.Object.Body, &body) != nil || body.Subject != digest {
		return "", nil
	}
	return body.State, nil
}

// nextRolloutSeq is the journaled order number for the next Rollout record.
func (e *Engine) nextRolloutSeq() (int64, error) {
	recs, err := e.db.RolloutRecords()
	if err != nil {
		return 0, err
	}
	var n int64
	for _, r := range recs {
		n = max(n, r.Seq)
	}
	return n + 1, nil
}

// decideRollout puts this node's decision about an attempt into m. A final
// failure is never replaced; healthy is never recorded after one.
func (e *Engine) decideRollout(m *store.Mutation, key, decision, detail string) error {
	uid, digest, _ := strings.Cut(key, ":")
	r, err := e.db.RolloutRecordFor(uid, digest)
	if errors.Is(err, store.ErrNotFound) {
		r = &store.RolloutRecord{Rollout: uid, Digest: digest}
	} else if err != nil {
		return err
	}
	if store.RolloutFailure(r.Decision) {
		return nil
	}
	if r.Name == "" {
		if v, err := e.db.Blob(digest); err == nil {
			r.Name, r.Creator = v.Object.Metadata.Name, v.Signer
		}
	}
	r.Decision, r.Detail, r.At = decision, detail, e.now().UnixNano()
	if r.Seq, err = e.nextRolloutSeq(); err != nil {
		return err
	}
	if m.Meta == nil {
		m.Meta = map[string]string{}
	}
	k, v := store.RolloutMeta(*r)
	m.Meta[k] = v
	if decision == store.RolloutApplied {
		e.rollouts[key] = &rolloutClock{start: e.elapsed()}
	} else if store.RolloutFinal(decision) {
		delete(e.rollouts, key)
	}
	return nil
}

// commitRolloutDecision journals a decision on its own.
func (e *Engine) commitRolloutDecision(key, decision, detail string) error {
	m := &store.Mutation{}
	if err := e.decideRollout(m, key, decision, detail); err != nil {
		return e.failed(err)
	}
	if len(m.Meta) == 0 {
		return nil
	}
	if _, err := e.dbCommit(m); err != nil {
		return e.failed(err)
	}
	e.signal()
	return nil
}

// RolloutChecks lists the attempts applied here that wait for a health
// decision, for the host to evaluate.
func (e *Engine) RolloutChecks() ([]RolloutCheck, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return nil, e.fault
	}
	recs, err := e.db.RolloutRecords()
	if err != nil {
		return nil, err
	}
	var out []RolloutCheck
	for _, r := range recs {
		if r.Decision != store.RolloutApplied {
			continue
		}
		key := r.Rollout + ":" + r.Digest
		if e.rollouts[key] == nil {
			e.rollouts[key] = &rolloutClock{start: e.elapsed()}
		}
		dist, err := e.db.Blob(r.Digest)
		if err != nil {
			continue
		}
		g, err := e.rolloutGate(dist)
		if err != nil {
			return nil, err
		}
		a, err := e.db.AppliedDigest(r.Digest)
		if err != nil || a.State != store.AppliedCurrent || g.v == nil || g.uid != r.Rollout {
			continue
		}
		out = append(out, e.checkOf(r, g, a))
	}
	return out, nil
}

// checkOf is what the host evaluates for the attempt r applied here (e.mu
// held).
func (e *Engine) checkOf(r *store.RolloutRecord, g *rolloutGate, a *store.Applied) RolloutCheck {
	c := RolloutCheck{Rollout: r.Rollout, Name: r.Name, Digest: r.Digest, Running: g.running(), Objects: a.Objects, Generation: a.Gen, At: r.At}
	if g.spec.Healthy != nil {
		c.Present = g.spec.Healthy.Present
	}
	if intent, err := e.CoreIntent(); err == nil && intent.Subject == r.Digest {
		c.Core = true
	}
	return c
}

// DecideRollout records the host's health verdict for an attempt: healthy
// (health checks passed, any guard confirmed, any core upgrade promoted) or
// failed. Evidence is journaled before Status is published.
func (e *Engine) DecideRollout(uid, digest, decision, detail string) error {
	if decision != store.RolloutHealthy && decision != store.RolloutFailed {
		return fmt.Errorf("receive: rollout decision %q", decision)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if decision == store.RolloutHealthy {
		// A guard on the candidate must have been confirmed.
		rows, err := e.db.Guards()
		if err != nil {
			return e.failed(err)
		}
		for _, g := range rows {
			if g.Rollout == uid+":"+digest && g.Open() {
				return nil
			}
		}
	}
	m := &store.Mutation{}
	if err := e.decideRollout(m, uid+":"+digest, decision, detail); err != nil {
		return e.failed(err)
	}
	if decision == store.RolloutHealthy {
		// Under a Rollout its health check is what makes the version
		// healthy, so it becomes the pinned predecessor once superseded.
		if a, err := e.db.AppliedDigest(digest); err == nil && a.State == store.AppliedCurrent && a.HealthyAt == 0 {
			a.HealthyAt = e.now().UnixNano()
			k, v := store.AppliedMeta(*a)
			m.Meta[k] = v
		}
	}
	if len(m.Meta) > 0 {
		if _, err := e.dbCommit(m); err != nil {
			return e.failed(err)
		}
		e.signal()
	}
	return e.publishRollouts()
}

// CheckRollouts fails attempts that missed healthy.timeout on this node.
// explain, when set, gives the host's account of why an attempt (by Rollout
// check) was not healthy in time; it is called only for an attempt that
// fails, and its answer is added to the failure's detail.
func (e *Engine) CheckRollouts(explain func(RolloutCheck) string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil || len(e.rollouts) == 0 {
		return e.fault
	}
	now := e.elapsed()
	for key, c := range e.rollouts {
		uid, digest, _ := strings.Cut(key, ":")
		r, err := e.db.RolloutRecordFor(uid, digest)
		if err != nil || r.Decision != store.RolloutApplied {
			delete(e.rollouts, key)
			continue
		}
		dist, err := e.db.Blob(digest)
		if err != nil {
			continue
		}
		g, err := e.rolloutGate(dist)
		if err != nil {
			return err
		}
		timeout := defaultHealthyTimeout
		if g.v != nil && g.uid == uid {
			timeout = g.timeout()
		}
		if now-c.start >= timeout {
			detail := "healthy.timeout passed"
			if explain != nil {
				if a, err := e.db.AppliedDigest(digest); err == nil && g.v != nil && g.uid == uid {
					if why := explain(e.checkOf(r, g, a)); why != "" {
						detail += ": " + why
					}
				}
			}
			if err := e.commitRolloutDecision(key, store.RolloutFailed, detail); err != nil {
				return err
			}
		}
	}
	return e.publishRollouts()
}

// liveRollouts is the record each Rollout's Status shows, by Rollout uid,
// for the Rollouts that are still their creator's live version: the
// attempt its current version names, else the record journaled last (never
// by wall time, which can step back). A Rollout that is deleted or was
// replaced by a new uid has no Status (e.mu held).
func (e *Engine) liveRollouts() (map[string]*store.RolloutRecord, error) {
	recs, err := e.db.RolloutRecords()
	if err != nil {
		return nil, err
	}
	type rollout struct {
		live   bool
		digest string // the Distribution its current version names
	}
	rollouts := map[string]*rollout{}
	latest := map[string]*store.RolloutRecord{}
	named := map[string]bool{}
	for _, r := range recs {
		if r.Name == "" {
			continue
		}
		ro := rollouts[r.Rollout]
		if ro == nil {
			ro = &rollout{}
			id := object.Identity{Kind: object.KindRollout, Scope: r.Creator, Name: r.Name}
			v, err := e.writtenVersion(id, r.Creator)
			if err != nil {
				return nil, err
			}
			if v != nil && !v.Deleted && v.Object.Metadata.UID == r.Rollout {
				ro.live = true
				var spec rolloutSpec
				if json.Unmarshal(v.Object.Spec, &spec) == nil {
					ro.digest = spec.Distribution
				}
			}
			rollouts[r.Rollout] = ro
		}
		if !ro.live || named[r.Rollout] {
			continue
		}
		if ro.digest != "" && ro.digest == r.Digest {
			latest[r.Rollout], named[r.Rollout] = r, true
			continue
		}
		if l := latest[r.Rollout]; l == nil || r.Seq > l.Seq || (r.Seq == l.Seq && r.At > l.At) {
			latest[r.Rollout] = r
		}
	}
	return latest, nil
}

// publishRollouts publishes Status `rollout.<name>.<uid>` for every
// journaled decision that changed, of the Rollouts that are live.
// SweepStatus retires the others.
func (e *Engine) publishRollouts() error {
	if e.canSign() != nil {
		return nil
	}
	latest, err := e.liveRollouts()
	if err != nil {
		return e.failed(err)
	}
	for _, uid := range slices.Sorted(maps.Keys(latest)) {
		r := latest[uid]
		name := rolloutStatusName(r.Name, r.Rollout)
		body := object.StatusBody{State: r.Decision, Detail: r.Detail, Subject: r.Digest,
			Since: time.Unix(0, r.At).UTC().Format(time.RFC3339Nano)}
		body.Detail = rolloutDetail(r.Detail, r.Handled)
		old, err := e.writtenVersion(object.Identity{Kind: object.KindStatus, Scope: e.Self(), Name: name}, e.Self())
		if err != nil {
			return e.failed(err)
		}
		if old != nil && !old.Deleted {
			var was object.StatusBody
			if json.Unmarshal(old.Object.Body, &was) == nil && was.State == body.State && was.Subject == body.Subject && was.Detail == body.Detail {
				continue
			}
		}
		// What can still fail here is the store or the signer, which fails
		// the next Rollout's Status as well: stopping is right.
		if _, err := e.publish(manifest(object.KindStatus, e.Self(), name, body), false); err != nil &&
			!errors.Is(err, store.ErrLimit) && !errors.Is(err, store.ErrSeqExhausted) {
			return err
		}
	}
	return nil
}

// rolloutDetail is the detail of a Rollout Status: the reason, cut to leave
// room for the action taken, then the action. A long reason never takes the
// action with it.
func rolloutDetail(reason, handled string) string {
	if handled == "" {
		return object.CapStatusDetail(reason)
	}
	suffix := "onFailure: " + handled
	reason = object.CutUTF8(reason, object.MaxStatusDetail-len(suffix)-2)
	return object.CapStatusDetail(strings.TrimPrefix(reason+"; "+suffix, "; "))
}

// PublishRollouts is publishRollouts for the host.
func (e *Engine) PublishRollouts() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.publishRollouts()
}

// rolloutApplied keeps the books of an attempt whose version is the applied
// one here: it records the attempt once its wave opens (healthy at once if
// the applied version already is), and carries out onFailure when this node
// or an earlier or the same wave failed.
func (e *Engine) rolloutApplied(p policy, v *object.Version, s *distSpec, t DistTarget, cur *store.Applied, rows []*store.Applied, res DistResult) (DistResult, error) {
	gate, err := e.rolloutGate(v)
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	if gate.v == nil {
		return res, nil
	}
	r, err := e.db.RolloutRecordFor(gate.uid, t.Digest)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return DistResult{}, e.failed(err)
	}
	if r == nil {
		if !gate.open {
			if gate.failure != "" {
				res.Detail = gate.detail
			}
			return res, nil
		}
		decision, detail := store.RolloutApplied, ""
		if cur.HealthyAt != 0 {
			decision, detail = store.RolloutHealthy, "the applied version is healthy"
		}
		if err := e.commitRolloutDecision(gate.key, decision, detail); err != nil {
			return DistResult{}, err
		}
		return res, e.publishRollouts()
	}
	failure := gate.failure
	if store.RolloutFailure(r.Decision) {
		failure = "this node reported " + r.Decision
	}
	if failure == "" {
		if r.Decision == store.RolloutHealthy {
			res.State = DistHealthy
		}
		return res, nil
	}
	if r.Handled != "" {
		res.State, res.Detail = DistFailed, failure+"; "+r.Handled
		return res, e.publishRollouts()
	}
	if gate.spec.OnFailure == "halt" {
		m := &store.Mutation{}
		if err := e.handleRollout(m, gate.key, "halted"); err != nil {
			return DistResult{}, e.failed(err)
		}
		if _, err := e.dbCommit(m); err != nil {
			return DistResult{}, e.failed(err)
		}
		e.signal()
		res.State, res.Detail = DistFailed, failure+"; halted"
		return res, e.publishRollouts()
	}
	out, err := e.rolloutRollback(p, v, t, cur, rows, gate, failure)
	if err != nil {
		return out, err
	}
	return out, e.publishRollouts()
}

// handleRollout records that this node carried out onFailure; a decision
// that is not yet a failure becomes rolled-back when it rolled back.
func (e *Engine) handleRollout(m *store.Mutation, key, handled string) error {
	uid, digest, _ := strings.Cut(key, ":")
	r, err := e.db.RolloutRecordFor(uid, digest)
	if errors.Is(err, store.ErrNotFound) {
		r = &store.RolloutRecord{Rollout: uid, Digest: digest}
		if v, err := e.db.Blob(digest); err == nil {
			r.Name, r.Creator = v.Object.Metadata.Name, v.Signer
		}
	} else if err != nil {
		return err
	}
	r.Handled = handled
	if r.Seq, err = e.nextRolloutSeq(); err != nil {
		return err
	}
	if handled == "rolled-back" && !store.RolloutFailure(r.Decision) {
		r.Decision, r.Detail, r.At = store.RolloutRolledBack, "onFailure: rollback", e.now().UnixNano()
	}
	if m.Meta == nil {
		m.Meta = map[string]string{}
	}
	k, val := store.RolloutMeta(*r)
	m.Meta[k] = val
	delete(e.rollouts, key)
	return nil
}

// rolloutRollback recommits the pinned predecessor's owned set (or
// tombstones the owned set when there is none), keeping enabled-only edits,
// subject to current policy and the guard. Any other intervening edit is a
// conflict and nothing changes.
func (e *Engine) rolloutRollback(p policy, v *object.Version, t DistTarget, cur *store.Applied, rows []*store.Applied, gate *rolloutGate, why string) (DistResult, error) {
	creator := v.Signer
	ref := ownerRef(v)
	// A promoted Warren upgrade would need a downgrade through the
	// supervisor; that is not done here: the node reports it and halts.
	if core, err := e.base(e.coreIdentity()); err != nil {
		return DistResult{}, e.failed(err)
	} else if core.Version != nil && !core.Tombstone && core.Version.Object.Metadata.Annotations[object.AnnRequest] == t.Digest {
		return e.rollbackImpossible(t, gate, "the attempt upgraded Warren; a rollback would need a Warren downgrade")
	}
	var pinned *store.Applied
	for _, a := range rows {
		if a.State == store.AppliedPinned {
			pinned = a
		}
	}
	keys := map[string]bool{}
	for k := range cur.Objects {
		keys[k] = true
	}
	if pinned != nil {
		for k := range pinned.Objects {
			keys[k] = true
		}
	}
	sorted := slices.Sorted(maps.Keys(keys))
	var changes []distChange
	var conflicts []string
	for _, key := range sorted {
		id, err := object.ParseKey(key)
		if err != nil {
			return DistResult{}, e.failed(err)
		}
		base, err := e.base(id)
		if err != nil {
			return DistResult{}, e.failed(err)
		}
		live := base.Version != nil && !base.Tombstone
		if live && !slices.Contains(base.Version.Object.Metadata.Owners, ref) {
			conflicts = append(conflicts, key)
			continue
		}
		if pinned != nil {
			if pd, ok := pinned.Objects[key]; ok {
				pv, err := e.db.Blob(pd)
				if err != nil {
					return e.rollbackImpossible(t, gate, "the pinned predecessor's version of "+key+" is gone")
				}
				next := pv.Object
				next.Metadata.UID = ""
				if live {
					next.Metadata.Created = base.Created
					if base.Digest != cur.Objects[key] {
						keepCommittedEnabled(&next, base.Version.Object)
					}
					if sameContent(next, base.Version.Object) {
						continue
					}
				} else {
					next.Metadata.Created = hlcZero
				}
				changes = append(changes, distChange{base: base, obj: next})
				continue
			}
		}
		if live {
			o := base.Version.Object
			o.Metadata.Annotations = object.UserAnnotations(o.Metadata.Annotations)
			o.Metadata.Annotations[object.AnnBy] = creator
			o.Metadata.Annotations[object.AnnRequest] = t.Digest
			changes = append(changes, distChange{base: base, obj: o, deleted: true})
		}
	}
	if len(conflicts) > 0 {
		return DistResult{Target: t, State: DistConflict, Conflicts: conflicts,
			Detail: why + "; the rollback found objects changed outside the Distribution: " + strings.Join(conflicts, ", ")}, nil
	}
	state, detail, guarded, err := e.checkChanges(p, creator, changes)
	if err != nil {
		return DistResult{}, e.failed(err)
	} else if state != "" {
		return DistResult{Target: t, State: state, Detail: why + "; rollback: " + detail}, nil
	}
	if hold := e.holdFor(creator); hold != "" {
		return DistResult{Target: t, State: DistHeld, Detail: why + "; rollback held: " + hold}, nil
	}
	if guarded {
		if state, detail := e.guardedState(creator); state != "" {
			return DistResult{Target: t, State: state, Detail: why + "; rollback: " + detail}, nil
		}
	}
	m := &store.Mutation{Principal: creator, Reason: "rollout-rollback", Meta: map[string]string{}}
	committed := map[string]string{}
	for _, c := range changes {
		o := c.obj
		if c.base.Digest == object.BaseNone || (c.base.Tombstone && !c.deleted) {
			o.Metadata.Created = hlcZero
		} else {
			o.Metadata.Created = c.base.Created
		}
		nv, err := e.nextVersion(o, c.deleted, e.mesh)
		if err != nil {
			return DistResult{}, err
		}
		m.Versions = append(m.Versions, store.Put{Envelope: nv.Envelope})
		m.Changes = append(m.Changes, versionChange(c.base, nv))
		if !c.deleted {
			committed[o.Identity().Key()] = nv.Digest.String()
		}
	}
	m.Meta[store.AppliedMetaPrefix+cur.Digest] = ""
	if pinned != nil {
		restored := *pinned
		restored.State, restored.Retained = store.AppliedCurrent, nil
		objs := map[string]string{}
		for key, d := range pinned.Objects {
			if nd, ok := committed[key]; ok {
				objs[key] = nd
			} else if c, err := e.db.Committed(key); err == nil {
				objs[key] = c.Digest
			} else {
				objs[key] = d
			}
		}
		restored.Objects = objs
		k, val := store.AppliedMeta(restored)
		m.Meta[k] = val
	}
	prev, err := e.db.RolloutRecordFor(gate.uid, t.Digest)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return DistResult{}, e.failed(err)
	}
	if err := e.handleRollout(m, gate.key, "rolled-back"); err != nil {
		return DistResult{}, e.failed(err)
	}
	floor := e.clock.Last()
	m.HLCFloor = &floor
	if len(m.Changes) == 0 {
		m.Principal, m.Reason = "", ""
	}
	var res *store.Result
	var g store.Guard
	if guarded && len(m.Changes) > 0 {
		window, werr := e.distGuardWindow(v)
		if werr != nil {
			_, window, _ = e.guardWindows()
		}
		if g, err = e.newGuard(creator, "distribution", t.Digest, window); err != nil {
			return DistResult{}, e.failed(err)
		}
		for _, a := range rows {
			g.Restore = append(g.Restore, *a)
			// Keep what the records retain alive until the guard closes,
			// so a rollback restores them with their pinned versions.
			g.Retained = append(g.Retained, a.Retained...)
		}
		if pinned != nil {
			g.Drop = []string{pinned.Digest}
		}
		g.RolloutPrev = prev
		res, g, err = e.commitGuarded(m, g)
	} else {
		res, err = e.dbCommit(m)
	}
	if err != nil {
		if errors.Is(err, store.ErrStale) {
			return DistResult{Target: t, State: DistHeld, Detail: "committed state changed; retrying"}, nil
		}
		return DistResult{}, e.failed(err)
	}
	if guarded && len(m.Changes) > 0 {
		e.guardOpened(g)
	}
	e.clock.Floor(floor)
	e.refusalsChanged = true
	e.signal()
	return DistResult{Target: t, State: DistRolledBack, Detail: why + "; rolled back to the pinned predecessor", Generation: res.Gen}, nil
}

func (e *Engine) rollbackImpossible(t DistTarget, gate *rolloutGate, why string) (DistResult, error) {
	m := &store.Mutation{}
	if err := e.handleRollout(m, gate.key, "rollback-impossible"); err != nil {
		return DistResult{}, e.failed(err)
	}
	if _, err := e.dbCommit(m); err != nil {
		return DistResult{}, e.failed(err)
	}
	e.signal()
	return DistResult{Target: t, State: DistFailed, Detail: "rollback-impossible: " + why}, nil
}

// ErrRolloutChange refuses a Rollout version that changes more than paused
// and skip within one attempt.
var ErrRolloutChange = errors.New("receive: within an attempt only paused and skip change; name another Distribution version to change the rest")

func checkRolloutChange(old, next object.Object) error {
	var a, b rolloutSpec
	if json.Unmarshal(old.Spec, &a) != nil || json.Unmarshal(next.Spec, &b) != nil || a.Distribution != b.Distribution {
		return nil
	}
	a.Paused, b.Paused, a.Skip, b.Skip = false, false, nil, nil
	ra, _ := json.Marshal(a)
	rb, _ := json.Marshal(b)
	if string(ra) != string(rb) {
		return ErrRolloutChange
	}
	return nil
}

// RolloutSkip lets a Rollout of this node continue past key: it signs a new
// version adding key to skip.
func (e *Engine) RolloutSkip(name, key string) (*object.Version, error) {
	if err := object.CanonicalKey(key); err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return nil, err
	}
	id := object.Identity{Kind: object.KindRollout, Scope: e.Self(), Name: name}
	v, err := e.writtenVersion(id, e.Self())
	if err != nil {
		return nil, err
	}
	if v == nil || v.Deleted {
		return nil, fmt.Errorf("receive: no Rollout %s", name)
	}
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(v.Object.Spec, &spec); err != nil {
		return nil, err
	}
	var skip []string
	if raw := spec["skip"]; raw != nil {
		if err := json.Unmarshal(raw, &skip); err != nil {
			return nil, err
		}
	}
	if slices.Contains(skip, key) {
		return v, nil
	}
	skip = append(skip, key)
	spec["skip"], _ = json.Marshal(skip)
	o := v.Object
	if o.Spec, err = json.Marshal(spec); err != nil {
		return nil, err
	}
	o.Metadata.UID = ""
	return e.publish(o, false)
}
