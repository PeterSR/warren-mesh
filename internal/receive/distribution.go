package receive

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// Distribution apply. A Distribution is a wish of
// its creator; on every node it selects, Warren expands the exact signed
// version into creates, updates and tombstones of node-scoped objects and
// commits them, signed by the node, in one generation attributed to the
// creator. The engine owns the decision and the commit; the host supplies
// the objects of a bundle (it verifies and extracts the bundle first).

// Distribution states, published as Status `distribution.<name>.<uid>`.
const (
	DistApplied        = "applied"
	DistHealthy        = "healthy"
	DistConflict       = "conflict"
	DistNotAccepted    = "not-accepted"
	DistWaitingRollout = "waiting-rollout"
	DistWaitingBundle  = "waiting-bundle"
	DistUnmatched      = "unmatched"
	DistRemoved        = "removed"
	DistOrphaned       = "orphaned"
	DistStale          = "stale"
	DistUnknownField   = "unknown-field"
	DistRefused        = "refused"
	DistHeld           = "held"
	DistNoPlatform     = "no-bundle"
	DistWaitingSigner  = "waiting-for-signer"
	DistRolledBack     = "rolled-back"
	DistFailed         = "failed"
)

// DistTarget is a Distribution version as this node sees it.
type DistTarget struct {
	Key     string `json:"-"`
	Digest  string `json:"digest"`
	UID     string `json:"uid"`
	Name    string `json:"name"`
	Creator string `json:"creator"`
	Version string `json:"version,omitempty"`
	// Bundle is the hex sha256 of the bundle for this node's platform, ""
	// for inline objects.
	Bundle string `json:"bundle,omitempty"`
	Format int    `json:"format,omitempty"`
}

// DistResult is the outcome of reconciling one Distribution on this node.
// An empty State means nothing to report (the Distribution does not
// concern this node).
type DistResult struct {
	Target     DistTarget `json:"distribution"`
	State      string     `json:"state"`
	Detail     string     `json:"detail,omitempty"`
	Conflicts  []string   `json:"conflicts,omitempty"`
	Generation uint64     `json:"generation,omitempty"`
	// Need is set when the host must supply the bundle's objects.
	Need bool `json:"-"`
	// Refetch asks the host to refetch the Distribution identity from its
	// peers: a version ordered below the applied one was seen.
	Refetch bool `json:"-"`
	// Core is set for a bundle the host found to be a Warren upgrade.
	Core bool `json:"-"`
	// Quiet is set when the node publishes nothing about the version: its
	// creator is not accepted here and nothing of it was applied, so any
	// member could otherwise make the node sign one Status per
	// Distribution it publishes.
	Quiet bool `json:"-"`
}

type distSpec struct {
	Nodes   selector.NodeSelectors `json:"nodes"`
	Version string                 `json:"version"`
	Bundles map[string]struct {
		SHA256 string `json:"sha256"`
		Format int    `json:"format"`
	} `json:"bundles"`
	Objects []json.RawMessage `json:"objects"`
	Rollout string            `json:"rollout"`
	Adopt   []struct {
		Kind string `json:"kind"`
		Name string `json:"name"`
		Base string `json:"base"`
	} `json:"adopt"`
}

func decodeDist(v *object.Version) (*distSpec, error) {
	var s distSpec
	if err := json.Unmarshal(v.Object.Spec, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func ownerRef(v *object.Version) object.Owner {
	m := v.Object.Metadata
	return object.Owner{Kind: object.KindDistribution, Scope: m.Scope, Name: m.Name, UID: m.UID}
}

func targetOf(v *object.Version, s *distSpec, platform string) DistTarget {
	m := v.Object.Metadata
	t := DistTarget{Key: v.Key(), Digest: v.Digest.String(), UID: m.UID, Name: m.Name, Creator: v.Signer}
	if s != nil {
		t.Version = s.Version
		if b, ok := s.Bundles[platform]; ok {
			t.Bundle, t.Format = b.SHA256, b.Format
			if t.Format == 0 {
				t.Format = 1
			}
		}
	}
	return t
}

// selection reports whether the Distribution selects key, whether it does
// through a rule that lists the key, and whether it lists the key in any
// rule. Restricted selectors take keys or endorsed claims; `by` on a label
// claim defaults to the creator.
func (e *Engine) selection(p policy, s *distSpec, creator, key, platform string) (selected, keyed, listed bool, err error) {
	if s.Nodes.ValidateIn(selector.Restricted|selector.MeshScoped) != nil || !e.view.Active(key) {
		return false, false, false, nil
	}
	var claimErr error
	f := nodeFacts{engine: e, policy: p, key: key, platform: platform, self: creator, err: &claimErr}
	for _, sel := range s.Nodes {
		has := slices.Contains(sel.Keys, key)
		listed = listed || has
		if sel.Matches(f) {
			selected = true
			keyed = keyed || has
		}
	}
	return selected, keyed, listed, claimErr
}

// DistributionTarget reads a Distribution version by digest, for the store
// API's apply.
func (e *Engine) DistributionTarget(digest, platform string) (DistTarget, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	v, err := e.db.Blob(digest)
	if errors.Is(err, store.ErrNotFound) {
		return DistTarget{}, false, nil
	}
	if err != nil {
		return DistTarget{}, false, err
	}
	if v.Object.Kind != object.KindDistribution || v.Deleted {
		return DistTarget{}, false, nil
	}
	s, err := decodeDist(v)
	if err != nil {
		return DistTarget{}, false, nil
	}
	return targetOf(v, s, platform), true, nil
}

// ReconcileDistributions reconciles every Distribution that concerns this
// node: inline ones are applied, removals and deselections carried out,
// and bundle ones that need applying are returned with Need set, for the
// host to supply with ApplyBundle.
func (e *Engine) ReconcileDistributions(platform string) ([]DistResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return nil, nil
	}
	rows, err := e.db.ByKind(object.KindDistribution)
	if err != nil {
		return nil, e.failed(err)
	}
	applied, err := e.db.AppliedAll()
	if err != nil {
		return nil, e.failed(err)
	}
	byUID := map[string][]*store.Applied{}
	for _, a := range applied {
		byUID[a.UID] = append(byUID[a.UID], a)
	}
	var out []DistResult
	current := map[string]string{} // identity key -> uid of its current version
	for _, row := range rows {
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return nil, e.failed(err)
		}
		if v.Signer != v.Object.Metadata.Scope {
			continue
		}
		current[v.Key()] = v.Object.Metadata.UID
		res, err := e.reconcileDist(v, byUID[v.Object.Metadata.UID], platform, nil)
		if err != nil {
			return out, err
		}
		if res.State != "" {
			out = append(out, res)
		}
	}
	// A uid ends only with a tombstone; when the version that tombstone
	// was is gone and its identity was created again, whether it carried
	// warren/orphan is unknown. Keep the objects (the safe reading) and
	// drop the records, so the new uid can adopt them.
	for uid, rs := range byUID {
		key := (object.Identity{Kind: object.KindDistribution, Scope: rs[0].Signer, Name: rs[0].Name}).Key()
		if now, ok := current[key]; ok && now != uid {
			res, err := e.dropApplied(DistTarget{Key: key, UID: uid, Name: rs[0].Name, Creator: rs[0].Signer, Digest: rs[0].Digest}, rs, DistOrphaned)
			if err != nil {
				return out, err
			}
			out = append(out, res)
		}
	}
	return out, nil
}

// DistributionStatusUIDs lists the uids of the Distributions this node may
// keep a Status about: the current version (true when live, false when a
// tombstone) of each Distribution whose creator the node accepts. The
// host retires its other `distribution.*` Statuses.
func (e *Engine) DistributionStatusUIDs() (map[string]bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return nil, err
	}
	rows, err := e.db.ByKind(object.KindDistribution)
	if err != nil {
		return nil, e.failed(err)
	}
	p, err := e.policy()
	if err != nil {
		return nil, e.failed(err)
	}
	out := map[string]bool{}
	ok := map[string]bool{}
	for _, row := range rows {
		if _, seen := ok[row.Signer]; !seen {
			a, err := e.distAccepted(p, row.Signer)
			if err != nil {
				return nil, e.failed(err)
			}
			ok[row.Signer] = a
		}
		if !ok[row.Signer] {
			continue
		}
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return nil, e.failed(err)
		}
		if v.Signer != v.Object.Metadata.Scope || v.Object.Metadata.UID == "" {
			continue
		}
		out[v.Object.Metadata.UID] = out[v.Object.Metadata.UID] || !v.Deleted
	}
	return out, nil
}

// ApplyBundle applies the objects of a verified bundle Distribution. Every
// check runs again: the version must still be its creator's current,
// valid version and select this node.
func (e *Engine) ApplyBundle(t DistTarget, objs []object.Object, platform string) (DistResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return DistResult{Target: t}, err
	}
	row, err := e.db.Version(t.Key, t.Creator)
	if errors.Is(err, store.ErrNotFound) || (err == nil && row.Digest != t.Digest) {
		return DistResult{Target: t, State: DistStale, Detail: "no longer the creator's current version"}, nil
	}
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	v, err := e.db.Blob(t.Digest)
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	applied, err := e.db.AppliedFor(t.UID)
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	if objs == nil {
		objs = []object.Object{}
	}
	return e.reconcileDist(v, applied, platform, objs)
}

func currentApplied(rows []*store.Applied) (cur, pinned *store.Applied) {
	for _, a := range rows {
		switch a.State {
		case store.AppliedCurrent:
			cur = a
		case store.AppliedPinned:
			pinned = a
		}
	}
	return cur, pinned
}

func appliedRank(a *store.Applied) (object.Rank, error) {
	h, err := hlc.Parse(a.HLC)
	if err != nil {
		return object.Rank{}, err
	}
	d, err := object.ParseDigest(a.Digest)
	return object.Rank{Seq: a.Seq, HLC: h, Digest: d}, err
}

// reconcileDist decides about one Distribution version. bundleObjs is nil
// unless the host supplies a bundle's objects.
func (e *Engine) reconcileDist(v *object.Version, rows []*store.Applied, platform string, bundleObjs []object.Object) (DistResult, error) {
	creator := v.Signer
	cur, _ := currentApplied(rows)
	if v.Deleted {
		if len(rows) == 0 {
			return DistResult{}, nil
		}
		t := targetOf(v, nil, platform)
		if _, orphan := v.Object.Metadata.Annotations[object.AnnOrphan]; orphan {
			return e.dropApplied(t, rows, DistOrphaned)
		}
		return e.removeOwned(v, t, rows, "the Distribution was deleted")
	}
	s, err := decodeDist(v)
	if err != nil {
		return DistResult{}, nil
	}
	t := targetOf(v, s, platform)
	p, err := e.policy()
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	if cur != nil && cur.Digest == t.Digest {
		st := DistApplied
		if cur.HealthyAt != 0 {
			st = DistHealthy
		}
		res := DistResult{Target: t, State: st, Generation: cur.Gen}
		if s.Rollout == "required" {
			return e.rolloutApplied(p, v, s, t, cur, rows, res)
		}
		return res, nil
	}
	// A reachable leaver's Distribution listed in its Leave keeps being
	// reconciled; acceptance evaluates the leaver's key.
	leaver := e.view.Left(creator) && e.view.Reachable(creator) && e.view.Listed(creator, t.Digest)
	if !e.view.Allows(v) || (!e.view.Active(creator) && !leaver) {
		if cur == nil {
			return DistResult{}, nil
		}
		return DistResult{Target: t, State: DistNotAccepted, Detail: "membership"}, nil
	}
	if leaver {
		e.acceptLeaver = creator
		defer func() { e.acceptLeaver = "" }()
	}
	if fenced, err := e.guardFenced(t.Digest); err != nil {
		return DistResult{}, e.failed(err)
	} else if fenced {
		return DistResult{Target: t, State: DistRolledBack, Detail: "a lockout guard or failed self-update rolled this version back"}, nil
	}
	selected, keyed, listed, err := e.selection(p, s, creator, e.Self(), platform)
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	if cur != nil {
		r, err := appliedRank(cur)
		if err != nil {
			return DistResult{}, e.failed(err)
		}
		if v.Rank().Compare(r) <= 0 {
			// Ordered at or below what was applied: a replay or a lost
			// newer version. Never applied.
			return DistResult{Target: t, State: DistStale, Detail: "ordered at or below the applied version " + cur.Digest, Refetch: true}, nil
		}
	}
	if !selected {
		if cur == nil {
			return DistResult{}, nil
		}
		if cur.Keyed && !listed {
			return e.removeOwned(v, t, rows, "the Distribution no longer lists this node")
		}
		return DistResult{Target: t, State: DistUnmatched}, nil
	}
	if cur == nil {
		// Decided before the Rollout gate, so a creator this node does not
		// accept costs no gate evaluation and gets no Rollout evidence.
		if ok, err := e.distAccepted(p, creator); err != nil {
			return DistResult{}, e.failed(err)
		} else if !ok {
			return DistResult{Target: t, State: DistNotAccepted, Detail: "policy", Quiet: true}, nil
		}
	}
	var gate *rolloutGate
	if s.Rollout == "required" {
		if gate, err = e.rolloutGate(v); err != nil {
			return DistResult{}, e.failed(err)
		}
		if gate.v != nil {
			if r, err := e.db.RolloutRecordFor(gate.uid, t.Digest); err == nil && store.RolloutFailure(r.Decision) {
				return DistResult{Target: t, State: r.Decision, Detail: r.Detail}, nil
			} else if err != nil && !errors.Is(err, store.ErrNotFound) {
				return DistResult{}, e.failed(err)
			}
		}
	}
	res, err := e.decideDist(p, v, s, t, cur, rows, platform, bundleObjs, keyed, gate)
	if err == nil && gate != nil && gate.open && refusal(res.State) && !res.Quiet {
		if err := e.commitRolloutDecision(gate.key, store.RolloutRefused, res.State+": "+res.Detail); err != nil {
			return res, err
		}
		if err := e.publishRollouts(); err != nil {
			return res, err
		}
	}
	return res, err
}

// refusal reports whether a state refuses the version on this node for
// good, which is Rollout evidence `refused`.
func refusal(state string) bool {
	switch state {
	case DistNotAccepted, DistConflict, DistRefused, DistUnknownField, DistNoPlatform, "downgrade":
		return true
	}
	return false
}

func (e *Engine) decideDist(p policy, v *object.Version, s *distSpec, t DistTarget, cur *store.Applied, rows []*store.Applied,
	platform string, bundleObjs []object.Object, keyed bool, gate *rolloutGate) (DistResult, error) {
	creator := v.Signer
	var err error
	if err := object.UnknownFields(&v.Object); err != nil {
		return DistResult{Target: t, State: DistUnknownField, Detail: err.Error()}, nil
	}
	if ok, err := e.distAccepted(p, creator); err != nil {
		return DistResult{}, e.failed(err)
	} else if !ok {
		return DistResult{Target: t, State: DistNotAccepted, Detail: "policy"}, nil
	}
	if gate != nil && !gate.open {
		return DistResult{Target: t, State: DistWaitingRollout, Detail: gate.detail}, nil
	}
	var objs []object.Object
	if len(s.Bundles) > 0 {
		if t.Bundle == "" {
			return DistResult{Target: t, State: DistNoPlatform, Detail: "no bundle for " + platform}, nil
		}
		if bundleObjs == nil {
			return DistResult{Target: t, State: DistWaitingBundle, Need: true}, nil
		}
		objs = bundleObjs
	} else {
		objs, err = object.DistObjects(v.Object.Spec)
		if err != nil {
			return DistResult{Target: t, State: DistRefused, Detail: err.Error()}, nil
		}
	}
	return e.applyDist(p, v, s, t, cur, rows, objs, keyed, gate)
}

// ownedBy lists this node's live committed objects that an owner reference
// names.
func (e *Engine) ownedBy(ref object.Owner) (map[string]*object.Version, error) {
	rows, err := e.db.ListCommitted()
	if err != nil {
		return nil, err
	}
	out := map[string]*object.Version{}
	for _, row := range rows {
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return nil, err
		}
		if !v.Deleted && slices.Contains(v.Object.Metadata.Owners, ref) {
			out[row.Key] = v
		}
	}
	return out, nil
}

// distChange is one identity a generation changes.
type distChange struct {
	base    RequestBase
	obj     object.Object
	deleted bool
}

// checkChanges runs the acceptance checks of a remote generation over every
// changed identity: creator acceptance for the kind and for plugin roles of
// referenced Programs (requestAccess), whether the lockout guard applies,
// Warren's own Program, and a raw Service listen the node would refuse.
func (e *Engine) checkChanges(p policy, creator string, changes []distChange) (state, detail string, guarded bool, err error) {
	for _, c := range changes {
		id := c.obj.Identity()
		if object.IsReservedProgram(id.Kind, id.Name) {
			return DistNotAccepted, "self", false, nil
		}
		allowed, guard, err := e.distAccess(p, creator, id)
		if err != nil {
			return "", "", false, err
		}
		if !allowed {
			if guard == guardDenied {
				return DistNotAccepted, "plugin-role " + id.Kind + "/" + id.Name, false, nil
			}
			return DistNotAccepted, "policy " + id.Kind + "/" + id.Name, false, nil
		}
		// No guard when the principal is this node.
		guarded = guarded || (guard == guardRequired && creator != e.Self())
		if !c.deleted && e.refuseRequest != nil {
			if reason := e.refuseRequest(c.obj); reason != "" {
				return DistNotAccepted, id.Kind + "/" + id.Name + ": " + reason, false, nil
			}
		}
	}
	return "", "", guarded, nil
}

// guardedState decides whether a guarded remote generation may commit now:
// the principal needs a direct channel and must be a live member.
func (e *Engine) guardedState(creator string) (string, string) {
	if creator == e.acceptLeaver {
		return DistWaitingSigner, "a guarded change needs a live principal"
	}
	if !e.hasDirect(creator) {
		return DistWaitingSigner, "a guarded change needs a direct channel to the creator"
	}
	return "", ""
}

func (e *Engine) applyDist(p policy, v *object.Version, s *distSpec, t DistTarget, cur *store.Applied, rows []*store.Applied, objs []object.Object, keyed bool, gate *rolloutGate) (DistResult, error) {
	changes, guarded, stop, err := e.planDist(p, v, s, t, cur, objs)
	if err != nil || stop.State != "" {
		return stop, err
	}
	if hold := e.holdFor(v.Signer); hold != "" {
		return DistResult{Target: t, State: DistHeld, Detail: hold}, nil
	}
	if guarded {
		if _, err := e.distGuardWindow(v); err != nil {
			return DistResult{Target: t, State: DistNotAccepted, Detail: err.Error()}, nil
		}
		if state, detail := e.guardedState(v.Signer); state != "" {
			return DistResult{Target: t, State: state, Detail: detail}, nil
		}
	}
	if e.clockAhead() {
		return DistResult{}, ErrClockAhead
	}
	return e.commitDist(v, t, cur, rows, changes, keyed, guarded, gate)
}

// planDist expands a version into the changes it makes on this node and
// runs the acceptance, conflict and child checks. A result with a State
// stops the apply.
func (e *Engine) planDist(p policy, v *object.Version, s *distSpec, t DistTarget, cur *store.Applied, objs []object.Object) ([]distChange, bool, DistResult, error) {
	creator := v.Signer
	ref := ownerRef(v)
	owned, err := e.ownedBy(ref)
	if err != nil {
		return nil, false, DistResult{}, e.failed(err)
	}
	var prev map[string]string
	if cur != nil {
		prev = cur.Objects
	}
	adopt := map[string]string{} // identity key -> committed digest the creator saw
	for _, a := range s.Adopt {
		key := (object.Identity{Kind: a.Kind, Scope: e.Self(), Name: a.Name}).Key()
		base, err := e.base(object.Identity{Kind: a.Kind, Scope: e.Self(), Name: a.Name})
		if err != nil {
			return nil, false, DistResult{}, e.failed(err)
		}
		// One entry per selected node: the one whose base is this node's.
		if base.Digest == a.Base {
			adopt[key] = a.Base
		}
	}
	var changes, contested []distChange
	var conflicts []string
	want := map[string]bool{}
	children := 0
	for _, o := range objs {
		o.Metadata.Scope = e.Self()
		id := o.Identity()
		key := id.Key()
		want[key] = true
		if o.Kind == object.KindChild {
			children++
		}
		base, err := e.base(id)
		if err != nil {
			return nil, false, DistResult{}, e.failed(err)
		}
		live := base.Version != nil && !base.Tombstone
		keepEnabled := false
		switch {
		case live && owned[key] != nil:
			// Owned: unchanged since the last apply, or changed only in
			// spec.enabled (any other edit clears the owners).
			keepEnabled = prev[key] != "" && prev[key] != base.Digest
		case adopt[key] == base.Digest:
			// Adopted at the digest the creator saw; the base may be a
			// tombstone (a locally deleted object).
		case live, prev[key] != "" && prev[key] != base.Digest:
			// Not this Distribution's, or owned before and deleted here.
			conflicts = append(conflicts, key)
			contested = append(contested, distChange{base: base, obj: distObject(o, creator, v.Digest.String(), t.Bundle, ref)})
			continue
		}
		next := distObject(o, creator, v.Digest.String(), t.Bundle, ref)
		if live {
			next.Metadata.Created = base.Created
			if keepEnabled {
				keepCommittedEnabled(&next, base.Version.Object)
			}
			if sameContent(next, base.Version.Object) {
				continue
			}
		}
		changes = append(changes, distChange{base: base, obj: next})
	}
	for key, cv := range owned {
		if want[key] {
			continue
		}
		base := RequestBase{Digest: cv.Digest.String(), UID: cv.Object.Metadata.UID, Created: cv.Object.Metadata.Created, Version: cv}
		o := cv.Object
		o.Metadata.Annotations = object.UserAnnotations(o.Metadata.Annotations)
		o.Metadata.Annotations[object.AnnBy] = creator
		o.Metadata.Annotations[object.AnnRequest] = v.Digest.String()
		changes = append(changes, distChange{base: base, obj: o, deleted: true})
	}
	// Acceptance first, over everything the version would change, the
	// contested identities included: a creator without the grant learns
	// nothing about this node's objects.
	state, detail, guarded, err := e.checkChanges(p, creator, append(slices.Clone(changes), contested...))
	if err != nil {
		return nil, false, DistResult{}, e.failed(err)
	} else if state != "" {
		return nil, false, DistResult{Target: t, State: state, Detail: detail}, nil
	}
	if len(conflicts) > 0 {
		slices.Sort(conflicts)
		return nil, false, DistResult{Target: t, State: DistConflict, Conflicts: conflicts,
			Detail: "objects changed or created outside this Distribution: " + strings.Join(conflicts, ", ")}, nil
	}
	if children > 0 {
		if n, err := e.childCountAfter(changes); err != nil {
			return nil, false, DistResult{}, e.failed(err)
		} else if n > object.MaxChildren {
			return nil, false, DistResult{Target: t, State: DistNotAccepted, Detail: "child-limit"}, nil
		}
	}
	return changes, guarded, DistResult{}, nil
}

// distAccepted is creator acceptance for Distribution itself. A node's own
// Distributions are its operator's and need no grant.
func (e *Engine) distAccepted(p policy, creator string) (bool, error) {
	if creator == e.Self() {
		return true, nil
	}
	return e.accepted(p, creator, object.KindDistribution)
}

// distAccess is requestAccess for one identity a Distribution changes. For
// the node's own Distributions only the guard is decided: the kinds a guard
// covers (plugin roles, NodePolicy, Programs referenced by plugin roles).
func (e *Engine) distAccess(p policy, creator string, id object.Identity) (bool, guardResult, error) {
	if creator != e.Self() {
		return e.requestAccess(p, creator, id)
	}
	switch {
	case id.Kind == object.KindNodePolicy || slices.Contains(pluginKinds, id.Kind):
		return true, guardRequired, nil
	case id.Kind != object.KindProgram && id.Kind != object.KindExternalProgram:
		return true, guardNone, nil
	}
	roles, err := e.pluginRoles(id.Name)
	if err != nil || len(roles) == 0 {
		return true, guardNone, err
	}
	return true, guardRequired, nil
}

// distObject is an object of a Distribution as this node commits it.
func distObject(o object.Object, creator, digest, bundle string, ref object.Owner) object.Object {
	ann := object.UserAnnotations(o.Metadata.Annotations)
	ann[object.AnnBy] = creator
	ann[object.AnnRequest] = digest
	if bundle != "" && o.Kind == object.KindProgram {
		ann[object.AnnBundle] = "sha256:" + bundle
	}
	o.Metadata.Annotations = ann
	o.Metadata.Owners = []object.Owner{ref}
	o.Metadata.Created = hlc.Time{}
	o.Metadata.UID = ""
	return o
}

// keepCommittedEnabled carries the committed spec.enabled into the next
// version of a Program, so a stop survives a version bump.
func keepCommittedEnabled(next *object.Object, committed object.Object) {
	if next.Kind != object.KindProgram || committed.Kind != object.KindProgram {
		return
	}
	was, ok := enabledSpec(committed.Spec)
	if !ok {
		return
	}
	var f map[string]json.RawMessage
	if json.Unmarshal(next.Spec, &f) != nil {
		return
	}
	f["enabled"], _ = json.Marshal(was.enabled)
	next.Spec, _ = canonicalSpec(f)
}

// sameContent reports whether committing next over current would change
// nothing a reader sees.
func sameContent(next, current object.Object) bool {
	if !maps.Equal(next.Metadata.Labels, current.Metadata.Labels) ||
		!maps.Equal(object.UserAnnotations(next.Metadata.Annotations), object.UserAnnotations(current.Metadata.Annotations)) ||
		!slices.Equal(next.Metadata.Owners, current.Metadata.Owners) ||
		next.Metadata.Annotations[object.AnnBundle] != current.Metadata.Annotations[object.AnnBundle] {
		return false
	}
	var a, b map[string]json.RawMessage
	if json.Unmarshal(next.Spec, &a) != nil || json.Unmarshal(current.Spec, &b) != nil {
		return false
	}
	ca, err1 := canonicalSpec(a)
	cb, err2 := canonicalSpec(b)
	return err1 == nil && err2 == nil && string(ca) == string(cb)
}

func (e *Engine) childCountAfter(changes []distChange) (int, error) {
	rows, err := e.db.ListCommitted()
	if err != nil {
		return 0, err
	}
	live := map[string]bool{}
	for _, row := range rows {
		if strings.HasPrefix(row.Key, object.KindChild+"/") {
			v, err := e.db.Blob(row.Digest)
			if err != nil {
				return 0, err
			}
			live[row.Key] = !v.Deleted
		}
	}
	for _, c := range changes {
		if c.obj.Kind == object.KindChild {
			live[c.obj.Identity().Key()] = !c.deleted
		}
	}
	n := 0
	for _, l := range live {
		if l {
			n++
		}
	}
	return n, nil
}

// commitDist signs and commits the generation, with the new applied record
// and the predecessor pinned (when it reached healthy) or dropped.
func (e *Engine) commitDist(v *object.Version, t DistTarget, cur *store.Applied, rows []*store.Applied, changes []distChange, keyed, guarded bool, gate *rolloutGate) (DistResult, error) {
	m, stop, err := e.distMutation(v, t, cur, rows, changes, keyed, gate)
	if err != nil || stop.State != "" {
		return stop, err
	}
	floor := *m.HLCFloor
	var res *store.Result
	var g store.Guard
	if guarded && len(m.Changes) > 0 {
		window, werr := e.distGuardWindow(v)
		if werr != nil {
			_, window, _ = e.guardWindows()
		}
		if g, err = e.newGuard(v.Signer, "distribution", t.Digest, window); err != nil {
			return DistResult{}, e.failed(err)
		}
		for _, a := range rows {
			g.Restore = append(g.Restore, *a)
			// Keep what the records retain alive until the guard closes,
			// so a rollback restores them with their pinned versions.
			g.Retained = append(g.Retained, a.Retained...)
		}
		g.Drop = []string{t.Digest}
		if gate != nil {
			g.Rollout = gate.key
		}
		res, g, err = e.commitGuarded(m, g)
	} else {
		res, err = e.dbCommit(m)
	}
	if err != nil {
		if errors.Is(err, store.ErrLimit) {
			return DistResult{Target: t, State: DistRefused, Detail: "capacity"}, nil
		}
		if errors.Is(err, store.ErrStale) {
			e.markRequests()
			return DistResult{Target: t, State: DistWaitingBundle, Detail: "committed state changed; retrying"}, nil
		}
		return DistResult{}, e.failed(err)
	}
	e.clock.Floor(floor)
	if guarded && len(m.Changes) > 0 {
		e.guardOpened(g)
	}
	if gate != nil {
		if err := e.publishRollouts(); err != nil {
			return DistResult{}, err
		}
	}
	e.refusalsChanged = true
	e.signal()
	return DistResult{Target: t, State: DistApplied, Generation: res.Gen}, nil
}

// distMutation signs the changes and builds the generation with the new
// applied record, the predecessor pinned (when it reached healthy) or
// dropped, and the Rollout decision. A result with a State stops it.
func (e *Engine) distMutation(v *object.Version, t DistTarget, cur *store.Applied, rows []*store.Applied, changes []distChange, keyed bool, gate *rolloutGate) (*store.Mutation, DistResult, error) {
	m := &store.Mutation{Principal: v.Signer, Reason: "distribution", Meta: map[string]string{}}
	record := store.Applied{UID: t.UID, Digest: t.Digest, Signer: v.Signer, Name: t.Name, Seq: v.Seq, HLC: v.HLC.String(),
		State: store.AppliedCurrent, Keyed: keyed, Objects: map[string]string{}}
	if t.Bundle != "" {
		record.Bundle = "sha256:" + t.Bundle
	}
	committed := map[string]string{}
	owned, err := e.ownedBy(ownerRef(v))
	if err != nil {
		return nil, DistResult{}, e.failed(err)
	}
	for key, ov := range owned {
		committed[key] = ov.Digest.String()
	}
	for _, c := range changes {
		key := c.obj.Identity().Key()
		o := c.obj
		if c.base.Digest == object.BaseNone || (c.base.Tombstone && !c.deleted) {
			o.Metadata.Created = hlc.Time{}
		} else {
			o.Metadata.Created = c.base.Created
		}
		nv, err := e.nextVersion(o, c.deleted, e.mesh)
		if errors.Is(err, object.ErrTooLarge) {
			return nil, DistResult{Target: t, State: DistRefused, Detail: key + ": commit exceeds the payload limit"}, nil
		}
		if errors.Is(err, store.ErrSeqExhausted) {
			return nil, DistResult{Target: t, State: DistRefused, Detail: "seq-exhausted"}, nil
		}
		if err != nil {
			return nil, DistResult{}, err
		}
		m.Versions = append(m.Versions, store.Put{Envelope: nv.Envelope})
		m.Changes = append(m.Changes, versionChange(c.base, nv))
		if c.deleted {
			delete(committed, key)
		} else {
			committed[key] = nv.Digest.String()
		}
	}
	record.Objects = committed
	for _, a := range rows {
		switch {
		case a.Digest == t.Digest:
		case cur != nil && a.Digest == cur.Digest && cur.HealthyAt != 0:
			pinned := *a
			pinned.State = store.AppliedPinned
			// Keep the committed versions a Rollout rollback restores: what
			// the predecessor owns now, enabled-only edits included.
			pinned.Objects, pinned.Retained = map[string]string{}, nil
			for key, ov := range owned {
				pinned.Objects[key] = ov.Digest.String()
				pinned.Retained = append(pinned.Retained, ov.Digest.String())
			}
			slices.Sort(pinned.Retained)
			k, val := store.AppliedMeta(pinned)
			m.Meta[k] = val
		case cur != nil && a.Digest == cur.Digest:
			m.Meta[store.AppliedMetaPrefix+a.Digest] = ""
		case a.State == store.AppliedPinned && cur != nil && cur.HealthyAt != 0:
			// The new pinned predecessor replaces the old one.
			m.Meta[store.AppliedMetaPrefix+a.Digest] = ""
		}
	}
	floor := e.clock.Last()
	m.HLCFloor = &floor
	if len(m.Changes) == 0 {
		m.Principal, m.Reason = "", ""
	}
	// Gen 0: the store records the generation's number.
	k, val := store.AppliedMeta(record)
	m.Meta[k] = val
	if gate != nil {
		if err := e.decideRollout(m, gate.key, store.RolloutApplied, ""); err != nil {
			return nil, DistResult{}, e.failed(err)
		}
	}
	return m, DistResult{}, nil
}

// removeOwned tombstones what a Distribution owns on this node, while its
// creator is still accepted for every kind, and drops its applied records.
func (e *Engine) removeOwned(v *object.Version, t DistTarget, rows []*store.Applied, why string) (DistResult, error) {
	p, err := e.policy()
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	ref := ownerRef(v)
	owned, err := e.ownedBy(ref)
	if err != nil {
		return DistResult{}, e.failed(err)
	}
	var changes []distChange
	for _, cv := range owned {
		o := cv.Object
		o.Metadata.Annotations = object.UserAnnotations(o.Metadata.Annotations)
		o.Metadata.Annotations[object.AnnBy] = v.Signer
		o.Metadata.Annotations[object.AnnRequest] = v.Digest.String()
		changes = append(changes, distChange{base: RequestBase{Digest: cv.Digest.String(), UID: cv.Object.Metadata.UID,
			Created: cv.Object.Metadata.Created, Version: cv}, obj: o, deleted: true})
	}
	slices.SortFunc(changes, func(a, b distChange) int { return strings.Compare(a.obj.Identity().Key(), b.obj.Identity().Key()) })
	state, detail, guarded, err := e.checkChanges(p, v.Signer, changes)
	if err != nil {
		return DistResult{}, e.failed(err)
	} else if state != "" {
		return DistResult{Target: t, State: state, Detail: detail}, nil
	}
	if hold := e.holdFor(v.Signer); hold != "" {
		return DistResult{Target: t, State: DistHeld, Detail: hold}, nil
	}
	if guarded {
		if state, detail := e.guardedState(v.Signer); state != "" {
			return DistResult{Target: t, State: state, Detail: detail}, nil
		}
	}
	if e.clockAhead() {
		return DistResult{}, ErrClockAhead
	}
	m := &store.Mutation{Principal: v.Signer, Reason: "distribution-removal", Meta: map[string]string{}}
	for _, c := range changes {
		nv, err := e.nextVersion(c.obj, true, e.mesh)
		if err != nil {
			return DistResult{}, err
		}
		m.Versions = append(m.Versions, store.Put{Envelope: nv.Envelope})
		m.Changes = append(m.Changes, versionChange(c.base, nv))
	}
	if len(m.Changes) == 0 {
		m.Principal, m.Reason = "", ""
	}
	for _, a := range rows {
		m.Meta[store.AppliedMetaPrefix+a.Digest] = ""
	}
	floor := e.clock.Last()
	m.HLCFloor = &floor
	var res *store.Result
	var g store.Guard
	if guarded && len(m.Changes) > 0 {
		window, werr := e.distGuardWindow(v)
		if werr != nil {
			_, window, _ = e.guardWindows()
		}
		if g, err = e.newGuard(v.Signer, "distribution", v.Digest.String(), window); err != nil {
			return DistResult{}, e.failed(err)
		}
		for _, a := range rows {
			g.Restore = append(g.Restore, *a)
			// Keep what the records retain alive until the guard closes,
			// so a rollback restores them with their pinned versions.
			g.Retained = append(g.Retained, a.Retained...)
		}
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
	e.refusalsChanged = true
	e.signal()
	return DistResult{Target: t, State: DistRemoved, Detail: why, Generation: res.Gen}, nil
}

func (e *Engine) dropApplied(t DistTarget, rows []*store.Applied, state string) (DistResult, error) {
	m := &store.Mutation{Meta: map[string]string{}}
	for _, a := range rows {
		m.Meta[store.AppliedMetaPrefix+a.Digest] = ""
	}
	if _, err := e.dbCommit(m); err != nil {
		return DistResult{}, e.failed(err)
	}
	e.signal()
	return DistResult{Target: t, State: state}, nil
}

// MarkDistributionHealthy records that the applied version reached healthy
// (every enabled Program it owns ran for 30 s), which makes it the pinned
// predecessor once superseded.
func (e *Engine) MarkDistributionHealthy(digest string, at int64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	a, err := e.db.AppliedDigest(digest)
	if err != nil || a.HealthyAt != 0 {
		return err
	}
	a.HealthyAt = at
	k, val := store.AppliedMeta(*a)
	if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{k: val}}); err != nil {
		return e.failed(err)
	}
	e.signal()
	return nil
}

// AppliedDistributions lists this node's applied records.
func (e *Engine) AppliedDistributions() ([]*store.Applied, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.db.AppliedAll()
}
