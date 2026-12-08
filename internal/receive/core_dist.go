package receive

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

// Warren upgrades through Distributions. A Distribution
// whose bundle is a signed `core:` preset, from this node or a key granted
// `*`, first journals an attempt intent with the bases its expansion was
// computed from; the old generation stays effective while the supervisor
// checks the new binary. After takeover the candidate rechecks policy,
// membership, Rollout and bases, then commits the candidate generation
// (Warren's own Program and the preset's objects) tagged with the attempt.
// The principal's confirm and the supervisor's promotion finish it; on
// failure the old binary restores, replays and reverses only identities
// still at the candidate digest.

// coreStop is a Distribution result that stops a core attempt.
func coreStop(t DistTarget, state, detail string) (supervisor.Intent, DistResult, error) {
	return supervisor.Intent{}, DistResult{Target: t, State: state, Detail: detail, Core: true}, nil
}

// coreTarget rechecks a core Distribution version: the creator's current
// valid version, a live member granted `*` (or this node), selecting this
// node, without unknown fields, Rollout gate open, not fenced.
func (e *Engine) coreTarget(t DistTarget, platform string) (*object.Version, *distSpec, policy, []*store.Applied, *rolloutGate, bool, DistResult, error) {
	var p policy
	stop := func(state, detail string) (*object.Version, *distSpec, policy, []*store.Applied, *rolloutGate, bool, DistResult, error) {
		return nil, nil, p, nil, nil, false, DistResult{Target: t, State: state, Detail: detail, Core: true}, nil
	}
	key := (object.Identity{Kind: object.KindDistribution, Scope: t.Creator, Name: t.Name}).Key()
	row, err := e.db.Version(key, t.Creator)
	if errors.Is(err, store.ErrNotFound) || (err == nil && row.Digest != t.Digest) {
		return stop(DistStale, "no longer the creator's current version")
	}
	if err != nil {
		return nil, nil, p, nil, nil, false, DistResult{}, err
	}
	v, err := e.db.Blob(t.Digest)
	if err != nil {
		return nil, nil, p, nil, nil, false, DistResult{}, err
	}
	s, err := decodeDist(v)
	if err != nil {
		return stop(DistRefused, "malformed Distribution")
	}
	if p, err = e.policy(); err != nil {
		return nil, nil, p, nil, nil, false, DistResult{}, err
	}
	creator := v.Signer
	if creator != e.Self() {
		// A Warren upgrade is a guarded change: it needs a live principal
		// granted `*` by an exact-key rule.
		if !e.view.Allows(v) || !e.view.Active(creator) {
			return stop(DistNotAccepted, "membership")
		}
		if ok, err := e.accepted(p, creator, object.GrantAll); err != nil {
			return nil, nil, p, nil, nil, false, DistResult{}, err
		} else if !ok {
			return stop(DistNotAccepted, "a Warren upgrade needs a creator granted *")
		}
	}
	selected, keyed, _, err := e.selection(p, s, creator, e.Self(), platform)
	if err != nil {
		return nil, nil, p, nil, nil, false, DistResult{}, err
	}
	if !selected {
		return stop(DistUnmatched, "")
	}
	if err := object.UnknownFields(&v.Object); err != nil {
		return stop(DistUnknownField, err.Error())
	}
	if fenced, err := e.guardFenced(t.Digest); err != nil {
		return nil, nil, p, nil, nil, false, DistResult{}, err
	} else if fenced {
		return stop(DistRolledBack, "a failed self-update or lockout guard fenced this version")
	}
	var gate *rolloutGate
	if s.Rollout == "required" {
		if gate, err = e.rolloutGate(v); err != nil {
			return nil, nil, p, nil, nil, false, DistResult{}, err
		}
		if !gate.open {
			return stop(DistWaitingRollout, gate.detail)
		}
		if r, err := e.db.RolloutRecordFor(gate.uid, t.Digest); err == nil && store.RolloutFailure(r.Decision) {
			return stop(r.Decision, r.Detail)
		}
	}
	rows, err := e.db.AppliedFor(t.UID)
	if err != nil {
		return nil, nil, p, nil, nil, false, DistResult{}, err
	}
	return v, s, p, rows, gate, keyed, DistResult{}, nil
}

// CoreCheck runs the acceptance checks of a core Distribution before the
// host fetches or stages anything.
func (e *Engine) CoreCheck(t DistTarget, platform string) (bool, DistResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, _, _, _, _, _, stop, err := e.coreTarget(t, platform)
	if err != nil || stop.State != "" {
		return false, stop, err
	}
	return true, DistResult{}, nil
}

// StageCoreDist journals the intent of a Warren upgrade a Distribution asks
// for. The host then hands the intent to the supervisor.
func (e *Engine) StageCoreDist(t DistTarget, binary supervisor.Binary, objs []object.Object, platform string) (supervisor.Intent, DistResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return supervisor.Intent{}, DistResult{}, err
	}
	v, s, p, rows, _, _, stop, err := e.coreTarget(t, platform)
	if err != nil || stop.State != "" {
		return supervisor.Intent{}, stop, err
	}
	if hold := e.hold(); hold != "" {
		return coreStop(t, DistHeld, hold)
	}
	if open, err := e.db.OpenGuard(); err != nil {
		return supervisor.Intent{}, DistResult{}, err
	} else if open {
		return coreStop(t, DistHeld, "guard")
	}
	if v.Signer != e.Self() && !e.hasDirect(v.Signer) {
		return coreStop(t, DistWaitingSigner, "a Warren upgrade needs a direct channel to the creator")
	}
	cur, _ := currentApplied(rows)
	changes, _, res, err := e.planDist(p, v, s, t, cur, objs)
	if err != nil || res.State != "" {
		res.Core = true
		return supervisor.Intent{}, res, err
	}
	base, err := e.base(e.coreIdentity())
	if err != nil {
		return supervisor.Intent{}, DistResult{}, err
	}
	gen, err := e.db.LastGen()
	if err != nil {
		return supervisor.Intent{}, DistResult{}, err
	}
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(e.Self()+"\n"+base.Digest+"\n"+binary.SHA256+"\n"+t.Digest)))
	if _, exists, err := e.db.Meta(coreFence + digest); err != nil {
		return supervisor.Intent{}, DistResult{}, err
	} else if exists {
		return coreStop(t, DistRolledBack, "this self-update attempt failed before")
	}
	dist := &CoreDist{Target: t, Bases: map[string]string{}}
	m := &store.Mutation{}
	for _, c := range changes {
		key := c.obj.Identity().Key()
		dist.Bases[key] = c.base.Digest
		if c.base.Version != nil {
			dist.Retain = append(dist.Retain, c.base.Digest)
		}
	}
	if base.Version != nil {
		m.Retain = []string{base.Digest}
	}
	m.Retain = append(m.Retain, dist.Retain...)
	intent := CoreIntent{Intent: supervisor.Intent{Digest: digest, Binary: binary, PreGen: gen}, Principal: v.Signer, Base: base.Digest,
		State: "intent", Retained: base.Version != nil, Subject: t.Digest, Dist: dist}
	if err := e.writeCore(m, intent); err != nil {
		return supervisor.Intent{}, DistResult{}, err
	}
	return intent.Intent, DistResult{Target: t, State: "self-update", Detail: "staged; the supervisor checks the new Warren", Core: true}, nil
}

// CommitCoreDist is the candidate's commit of a Distribution-staged
// attempt: every check runs again and the expansion must have the bases
// the intent recorded.
func (e *Engine) CommitCoreDist(attempt supervisor.Attempt, objs []object.Object, platform string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return err
	}
	intent, err := e.CoreIntent()
	if err != nil {
		return err
	}
	if intent.Digest != attempt.Digest || intent.Binary != attempt.New || intent.PreGen != attempt.PreGen || intent.State != "intent" || intent.Dist == nil {
		return errors.New("takeover does not match the journaled self-update intent")
	}
	t := intent.Dist.Target
	v, s, p, rows, gate, keyed, stop, err := e.coreTarget(t, platform)
	if err != nil {
		return err
	}
	if stop.State != "" {
		return fmt.Errorf("the core Distribution no longer applies: %s %s", stop.State, stop.Detail)
	}
	if v.Signer != intent.Principal {
		return errors.New("the core Distribution's creator changed")
	}
	cur, _ := currentApplied(rows)
	changes, _, res, err := e.planDist(p, v, s, t, cur, objs)
	if err != nil {
		return err
	}
	if res.State != "" {
		return fmt.Errorf("the core Distribution no longer applies: %s %s", res.State, res.Detail)
	}
	if len(changes) != len(intent.Dist.Bases) {
		return errors.New("self-update bases changed")
	}
	for _, c := range changes {
		if intent.Dist.Bases[c.obj.Identity().Key()] != c.base.Digest {
			return errors.New("self-update bases changed")
		}
	}
	id := e.coreIdentity()
	base, err := e.base(id)
	if err != nil {
		return err
	}
	if base.Digest != intent.Base {
		return errors.New("self-update base changed")
	}
	m, stop, err := e.distMutation(v, t, cur, rows, changes, keyed, gate)
	if err != nil {
		return err
	}
	if stop.State != "" {
		return fmt.Errorf("the core Distribution cannot be committed: %s %s", stop.State, stop.Detail)
	}
	spec, _ := json.Marshal(supervisor.ProgramSpec{Path: intent.Binary.Path})
	o := object.Object{APIVersion: object.GroupWarren, Kind: id.Kind, Metadata: object.Metadata{Name: id.Name, Scope: id.Scope,
		Annotations: map[string]string{object.AnnRequest: t.Digest}}, Spec: spec}
	if intent.Principal != e.Self() {
		o.Metadata.Annotations[object.AnnBy] = intent.Principal
	}
	if !base.Tombstone {
		o.Metadata.Created = base.Created
	}
	core, err := e.nextVersion(o, false, e.mesh)
	if err != nil {
		return err
	}
	m.Versions = append(m.Versions, store.Put{Envelope: core.Envelope, Reserve: true})
	m.Changes = append(m.Changes, versionChange(base, core))
	m.Principal, m.Reason, m.Attempt = intent.Principal, "self-update", intent.Digest
	intent.State, intent.Candidate = "candidate", core.Digest.String()
	intent.Dist.Candidates = map[string]string{}
	for _, c := range m.Changes {
		if c.Key != id.Key() {
			intent.Dist.Candidates[c.Key] = c.After
		}
	}
	for _, a := range rows {
		intent.Dist.Restore = append(intent.Dist.Restore, *a)
	}
	intent.Dist.Drop = []string{t.Digest}
	if gate != nil {
		intent.Dist.Rollout = gate.key
	}
	return e.writeCore(m, intent)
}

// finishCoreDist adds the Distribution part of a settlement to m: on
// failure, inverse changes for identities still at their candidate digest,
// the applied records as they were, the version fenced and the Rollout
// decision; always, the release of the bases it retained.
func (e *Engine) finishCoreDist(m *store.Mutation, intent CoreIntent, outcome string) error {
	d := intent.Dist
	m.Release = append(m.Release, d.Retain...)
	if outcome == "promoted" {
		return nil
	}
	if intent.Candidate != "" {
		for _, key := range slices.Sorted(maps.Keys(d.Candidates)) {
			cand := d.Candidates[key]
			cur, err := e.db.Committed(key)
			if err != nil || cur.Digest != cand {
				continue
			}
			after, err := e.db.Blob(cand)
			if err != nil {
				return err
			}
			restore, deleted := after.Object, true
			if b := d.Bases[key]; b != object.BaseNone && b != "" {
				if before, err := e.db.Blob(b); err == nil {
					restore, deleted = before.Object, before.Deleted
				}
			}
			if deleted {
				if after.Deleted {
					continue
				}
				// Created by the candidate: a tombstone of the created
				// uid, as the lockout guard's rollback signs it.
				restore = after.Object
			}
			v, err := e.nextVersion(restore, deleted, e.mesh)
			if err != nil {
				return err
			}
			m.Versions = append(m.Versions, store.Put{Envelope: v.Envelope, Reserve: true})
			m.Changes = append(m.Changes, versionChange(RequestBase{Digest: cand, Version: after}, v))
		}
		for _, dr := range d.Drop {
			m.Meta[store.AppliedMetaPrefix+dr] = ""
		}
		for _, a := range d.Restore {
			k, val := store.AppliedMeta(a)
			m.Meta[k] = val
		}
	}
	if len(m.Changes) > 0 {
		if m.Principal == "" {
			m.Principal, m.Reason, m.Attempt = intent.Principal, "self-update-failed", intent.Digest
		}
		// Mandatory: the journaled clock advances past what was signed.
		floor := e.clock.Last()
		m.HLCFloor = &floor
	}
	m.Meta[guardFencePrefix+intent.Subject] = "self-update-" + outcome
	if d.Rollout != "" {
		if err := e.decideRollout(m, d.Rollout, store.RolloutRolledBack, "self-update "+outcome); err != nil {
			return err
		}
	}
	return nil
}
