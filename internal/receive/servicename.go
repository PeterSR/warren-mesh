package receive

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// snManagedPrefix marks a ServiceName Endorsement this node made while
// reconciling its Distributions: `sn-endorsed:<uid>:<subject>`. Only those
// are revoked on deselection; an operator's own endorsements are left alone.
const snManagedPrefix = "sn-endorsed:"

// PinnedServiceNames lists the full ServiceName uids that the Services
// among objs pin.
func PinnedServiceNames(objs []object.Object) []string {
	var out []string
	for _, o := range objs {
		if o.Kind != object.KindService {
			continue
		}
		var s struct {
			ServiceName string `json:"serviceName"`
		}
		if json.Unmarshal(o.Spec, &s) == nil && s.ServiceName != "" && !contains(out, s.ServiceName) {
			out = append(out, s.ServiceName)
		}
	}
	return out
}

// pinsFor is the ServiceName uids a member on platform is endorsed for: the
// inline objects' pins, or those of the bundle for its own platform only.
func pinsFor(inlineObjects bool, inline []string, byPlatform map[string][]string, platform string) []string {
	if inlineObjects {
		return inline
	}
	return byPlatform[platform]
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// ReconcileServiceNames is the creator's side of ServiceName claims: for
// each ServiceName uid pinned by a Service of one of this node's
// Distributions, while this node holds that claim, it endorses each
// selected active member once that member published Status that it
// committed the exact Distribution digest, and revokes the endorsements it
// made for members no Distribution of it selects any more. pins gives the
// uids of bundle Distributions by digest and platform (the host reads
// bundles); a member is endorsed only for the pins of its own platform.
// Inline ones are read here.
func (e *Engine) ReconcileServiceNames(pins map[string]map[string][]string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.canSign() != nil {
		return nil
	}
	self := e.Self()
	p, err := e.policy()
	if err != nil {
		return e.failed(err)
	}
	rows, err := e.db.BySigner(self)
	if err != nil {
		return e.failed(err)
	}
	type pair struct{ uid, subject string }
	keep := map[pair]bool{}
	desired := map[pair]object.Owner{}
	for _, row := range rows {
		if row.Kind != object.KindDistribution || row.Tomb {
			continue
		}
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return e.failed(err)
		}
		s, err := decodeDist(v)
		if err != nil {
			continue
		}
		var inline []string
		if len(s.Objects) > 0 {
			objs, err := object.DistObjects(v.Object.Spec)
			if err != nil {
				continue
			}
			inline = PinnedServiceNames(objs)
		}
		byPlatform := pins[v.Digest.String()]
		for _, key := range e.view.Keys() {
			if key == self || !e.view.Active(key) {
				continue
			}
			platform, err := e.nodePlatform(key)
			if err != nil {
				return e.failed(err)
			}
			uids := pinsFor(len(s.Objects) > 0, inline, byPlatform, platform)
			for _, uid := range uids {
				owner, err := e.serviceNameClaim(self, uid)
				if err != nil {
					return e.failed(err)
				}
				if owner.UID == "" {
					continue
				}
				selected, _, _, err := e.selection(p, s, self, key, platform)
				if err != nil {
					return e.failed(err)
				}
				if !selected {
					continue
				}
				keep[pair{uid, key}] = true
				ok, err := e.committedEvidence(key, v)
				if err != nil {
					return e.failed(err)
				}
				if ok {
					desired[pair{uid, key}] = owner
				}
			}
		}
	}
	managed, err := e.db.MetaByPrefix(snManagedPrefix)
	if err != nil {
		return e.failed(err)
	}
	for pr, owner := range desired {
		mk := snManagedPrefix + pr.uid + ":" + pr.subject
		if managed[pr.uid+":"+pr.subject] != "" {
			continue
		}
		if err := e.signEndorsement(pr.subject, "ServiceName:"+pr.uid, owner, false, map[string]string{mk: "1"}); err != nil {
			if errors.Is(err, store.ErrLimit) {
				continue
			}
			return err
		}
	}
	for rest := range managed {
		uid, subject, ok := strings.Cut(rest, ":")
		if !ok || keep[pair{uid, subject}] {
			continue
		}
		if err := e.signEndorsement(subject, "ServiceName:"+uid, object.Owner{}, true, map[string]string{snManagedPrefix + rest: ""}); err != nil {
			if errors.Is(err, store.ErrLimit) {
				continue
			}
			return err
		}
	}
	return nil
}

// committedEvidence reports whether key published Status that it applied
// the exact Distribution version v.
func (e *Engine) committedEvidence(key string, v *object.Version) (bool, error) {
	name := "distribution." + v.Object.Metadata.Name + "." + v.Object.Metadata.UID
	st, err := e.writtenVersion(object.Identity{Kind: object.KindStatus, Scope: key, Name: name}, key)
	if err != nil || st == nil || st.Deleted {
		return false, err
	}
	var body object.StatusBody
	if json.Unmarshal(st.Object.Body, &body) != nil {
		return false, nil
	}
	return body.Subject == v.Digest.String() && (body.State == DistApplied || body.State == DistHealthy), nil
}

// signEndorsement publishes or revokes an Endorsement by this node together
// with meta, in one mutation.
func (e *Engine) signEndorsement(subject, claim string, owner object.Owner, revoke bool, meta map[string]string) error {
	o := endorsement(e.Self(), object.EndorsementBody{Subject: subject, Claim: claim})
	current, err := e.writtenVersion(o.Identity(), e.Self())
	if err != nil {
		return e.failed(err)
	}
	m := &store.Mutation{Meta: meta}
	if revoke {
		if current == nil || current.Deleted {
			if _, err := e.dbCommit(m); err != nil {
				return e.failed(err)
			}
			return nil
		}
		o.Metadata.Created = current.Object.Metadata.Created
	} else {
		o.Metadata.Owners = []object.Owner{owner}
		if current != nil && !current.Deleted {
			o.Metadata.Created = current.Object.Metadata.Created
		}
	}
	v, err := e.nextVersion(o, revoke, e.mesh)
	if err != nil {
		return err
	}
	if err := e.commit(v, m, true); err != nil {
		return err
	}
	if e.refusalsChanged {
		return e.afterReceive()
	}
	return nil
}
