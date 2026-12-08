package receive

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/supervisor"
)

const coreIntentKey = "self-update/intent"
const coreFence = "self-update/fence/"

type CoreIntent struct {
	supervisor.Intent
	Principal string
	Base      string
	Candidate string
	Retained  bool
	State     string
	// Subject is the core Distribution's digest when a Distribution
	// staged the attempt ("" for a local one).
	Subject string `json:",omitempty"`
	// Dist is the Distribution part of the attempt: the bases its
	// expansion was computed from and, once the candidate committed, the
	// digests it committed and the applied records to restore.
	Dist *CoreDist `json:",omitempty"`
}

// CoreDist is what a Distribution-staged self-update changes besides
// Warren's own Program.
type CoreDist struct {
	Target     DistTarget        `json:"target"`
	Bases      map[string]string `json:"bases"`
	Candidates map[string]string `json:"candidates,omitempty"`
	Retain     []string          `json:"retain,omitempty"`
	Restore    []store.Applied   `json:"restore,omitempty"`
	Drop       []string          `json:"drop,omitempty"`
	Rollout    string            `json:"rollout,omitempty"`
}

func (e *Engine) CoreIntent() (CoreIntent, error) {
	var intent CoreIntent
	raw, exists, err := e.db.Meta(coreIntentKey)
	if err != nil || !exists {
		return intent, err
	}
	err = json.Unmarshal([]byte(raw), &intent)
	return intent, err
}

func (e *Engine) coreIdentity() object.Identity {
	return object.Identity{Kind: object.KindProgram, Scope: e.Self(), Name: "warren"}
}

func (e *Engine) StageCore(binary supervisor.Binary) (supervisor.Intent, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var request supervisor.Intent
	if err := e.canSign(); err != nil {
		return request, err
	}
	old, err := e.CoreIntent()
	if err != nil {
		return request, err
	}
	if old.Digest != "" {
		return request, errors.New("self-update already open")
	}
	if open, err := e.db.OpenGuard(); err != nil || open {
		return request, errors.Join(err, errors.New("guard open or unavailable"))
	}
	base, err := e.base(e.coreIdentity())
	if err != nil {
		return request, err
	}
	gen, err := e.db.LastGen()
	if err != nil {
		return request, err
	}
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(e.Self()+"\n"+base.Digest+"\n"+binary.SHA256)))
	if _, exists, err := e.db.Meta(coreFence + digest); err != nil || exists {
		return request, errors.Join(err, errors.New("self-update attempt is fenced or unavailable"))
	}
	request = supervisor.Intent{Digest: digest, Binary: binary, PreGen: gen}
	intent := CoreIntent{Intent: request, Principal: e.Self(), Base: base.Digest, State: "intent", Retained: base.Version != nil}
	m := &store.Mutation{}
	if base.Version != nil {
		m.Retain = []string{base.Digest}
	}
	return request, e.writeCore(m, intent)
}

func (e *Engine) writeCore(m *store.Mutation, intent CoreIntent) error {
	raw, err := json.Marshal(intent)
	if err != nil {
		return err
	}
	if m.Meta == nil {
		m.Meta = map[string]string{}
	}
	m.Meta[coreIntentKey] = string(raw)
	_, err = e.dbCommit(m)
	if err != nil {
		return e.failed(err)
	}
	e.coreOpen = intent.Digest != ""
	e.markRequests()
	e.signal()
	return nil
}

// CoreReady records, in this process, that the supervisor accepted the
// candidate's ready. Confirms count only over pipes opened after it; the
// principal's older channels are closed by the host. It returns the
// principal (this node for a local attempt) and the elapsed-clock reading.
func (e *Engine) CoreReady(digest string) (string, time.Duration, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	intent, err := e.CoreIntent()
	if err != nil {
		return "", 0, err
	}
	if intent.Digest != digest || (intent.State != "candidate" && intent.State != "confirmed") {
		return "", 0, errors.New("candidate was not committed")
	}
	if e.coreReady == 0 {
		e.coreReady = e.elapsed()
		if e.coreReady == 0 {
			e.coreReady = 1
		}
	}
	e.signal()
	return intent.Principal, e.coreReady, nil
}

// confirmCore is a remote principal's confirm of a self-update candidate,
// over a pipe opened after ready; the principal must still be granted `*`.
func (e *Engine) confirmCore(principal string, id uint64, intent CoreIntent, opened time.Duration) error {
	if intent.Principal != principal || intent.PreGen != id {
		return ErrGuardUnknown
	}
	switch intent.State {
	case "confirmed":
		return nil
	case "candidate":
	default:
		return ErrGuardEarly
	}
	if e.coreReady == 0 || opened <= e.coreReady {
		return ErrGuardEarly
	}
	p, err := e.policy()
	if err != nil {
		return e.failed(err)
	}
	if principal != e.Self() {
		if ok, err := e.accepted(p, principal, object.GrantAll); err != nil || !ok {
			return errors.Join(err, ErrGuardRefused)
		}
	}
	intent.State = "confirmed"
	return e.writeCore(&store.Mutation{}, intent)
}

func (e *Engine) CommitCore(attempt supervisor.Attempt) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return err
	}
	intent, err := e.CoreIntent()
	if err != nil {
		return err
	}
	if intent.Digest != attempt.Digest || intent.Binary != attempt.New || intent.PreGen != attempt.PreGen || intent.Principal != e.Self() || intent.State != "intent" {
		return errors.New("takeover does not match the journaled self-update intent")
	}
	id := e.coreIdentity()
	base, err := e.base(id)
	if err != nil {
		return err
	}
	if base.Digest != intent.Base {
		return errors.New("self-update base changed")
	}
	spec, _ := json.Marshal(supervisor.ProgramSpec{Path: intent.Binary.Path})
	o := object.Object{APIVersion: object.GroupWarren, Kind: id.Kind, Metadata: object.Metadata{Name: id.Name, Scope: id.Scope}, Spec: spec}
	if !base.Tombstone {
		o.Metadata.Created = base.Created
	}
	v, err := e.nextVersion(o, false, e.mesh)
	if err != nil {
		return err
	}
	intent.State, intent.Candidate = "candidate", v.Digest.String()
	return e.writeCore(e.coreMutation(intent, base, v, "self-update"), intent)
}

func (e *Engine) coreMutation(intent CoreIntent, base RequestBase, v *object.Version, reason string) *store.Mutation {
	floor := e.clock.Last()
	return &store.Mutation{Principal: intent.Principal, Reason: reason, Attempt: intent.Digest,
		Versions: []store.Put{{Envelope: v.Envelope, Reserve: true}}, Changes: []store.Change{versionChange(base, v)}, HLCFloor: &floor}
}

func (e *Engine) ConfirmCore(digest string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	intent, err := e.CoreIntent()
	if err != nil {
		return err
	}
	if intent.Digest != digest || (intent.State != "candidate" && intent.State != "confirmed") {
		return errors.New("candidate was not committed")
	}
	if intent.State == "confirmed" {
		return nil
	}
	intent.State = "confirmed"
	return e.writeCore(&store.Mutation{}, intent)
}

// FinishCore runs before the restored Warren serves, or after the seed
// decision. It reverses only the still-current candidate.
func (e *Engine) FinishCore(digest, outcome string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	intent, err := e.CoreIntent()
	if err != nil || intent.Digest == "" {
		return err
	}
	if intent.Digest != digest {
		return errors.New("self-update settlement does not match the journal")
	}
	m := &store.Mutation{}
	if outcome != "promoted" && intent.Candidate != "" {
		base, err := e.base(e.coreIdentity())
		if err != nil {
			return err
		}
		if base.Digest == intent.Candidate {
			o, deleted := base.Version.Object, true
			if intent.Retained {
				old, err := e.db.Blob(intent.Base)
				if err != nil {
					return err
				}
				o, deleted = old.Object, old.Deleted
			}
			// Mandatory rollback must advance the journaled clock even
			// if the wall clock moved back.
			v, err := e.nextVersion(o, deleted, e.mesh)
			if err != nil {
				return err
			}
			m = e.coreMutation(intent, base, v, "self-update-failed")
		}
	}
	if intent.Retained {
		m.Release = []string{intent.Base}
	}
	if m.Meta == nil {
		m.Meta = map[string]string{}
	}
	if intent.Dist != nil {
		if err := e.finishCoreDist(m, intent, outcome); err != nil {
			return err
		}
	}
	m.Meta[coreIntentKey] = ""
	if outcome != "promoted" {
		m.Meta[coreFence+digest] = outcome
	}
	_, err = e.dbCommit(m)
	if err != nil {
		return e.failed(err)
	}
	e.coreOpen, e.coreReady = false, 0
	e.markRequests()
	e.signal()
	return nil
}
