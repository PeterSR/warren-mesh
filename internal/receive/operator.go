package receive

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// RequestBase is the target's signed version, a prune marker, or BaseNone.
type RequestBase struct {
	Digest    string
	UID       string
	Created   hlc.Time
	Tombstone bool
	Version   *object.Version
}

func (e *Engine) base(id object.Identity) (RequestBase, error) {
	row, err := e.db.Committed(id.Key())
	if err == nil {
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return RequestBase{}, err
		}
		return RequestBase{v.Digest.String(), v.Object.Metadata.UID, v.Object.Metadata.Created, v.Deleted, v}, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return RequestBase{}, err
	}
	pruned, err := e.db.Pruned(id.Key())
	if errors.Is(err, store.ErrNotFound) {
		return RequestBase{Digest: object.BaseNone}, nil
	}
	if err != nil {
		return RequestBase{}, err
	}
	created, err := hlc.Parse(pruned.Created)
	return RequestBase{Digest: pruned.Digest, UID: pruned.UID, Created: created, Tombstone: true}, err
}

// SubmitRequest signs and publishes a request based on the observed target
// state. It leaves the requester's committed state untouched.
func (e *Engine) SubmitRequest(o object.Object, deleted bool, base RequestBase) (*object.Version, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return nil, err
	}
	target := o.Metadata.Scope
	if target == e.Self() || !e.view.Active(target) || !object.NodeScoped(o.Kind) {
		return nil, fmt.Errorf("receive: %s needs a remote active target", o.Identity())
	}
	if base.Digest != object.BaseNone {
		if _, err := object.ParseDigest(base.Digest); err != nil {
			return nil, err
		}
		if base.UID != object.UID(o.Kind, target, o.Metadata.Name, base.Created) {
			return nil, fmt.Errorf("receive: base UID does not match %s", o.Identity())
		}
	}
	o.Metadata.Created = base.Created
	if base.Digest == object.BaseNone {
		o.Metadata.Created = hlc.Time{}
	}
	o.Metadata.Owners = nil
	guard := o.Metadata.Annotations[object.AnnGuard]
	o.Metadata.Annotations = object.UserAnnotations(o.Metadata.Annotations)
	if guard != "" {
		o.Metadata.Annotations[object.AnnGuard] = guard
	}
	o.Metadata.Annotations[object.AnnBase] = base.Digest
	if !deleted {
		if err := object.UnknownFields(&o); err != nil {
			return nil, err
		}
	}
	// A request signed at or before this node's own admission fence is
	// refused by every target with reason membership, so move the clock
	// past it first. A fence beyond the accepted skew is not observed: the
	// node stays active and such a request would be refused, but this
	// cannot happen in practice because the HLC floor of the endorsement
	// is journaled when it is stored.
	if fence := e.view.Fence(e.Self()); !fence.IsZero() && !hlc.TooFarAhead(fence, e.now(), object.ParkAhead) {
		e.clock.Observe(fence)
	}
	v, err := e.nextVersion(o, deleted, e.mesh)
	if err != nil {
		return nil, err
	}
	if err := e.commit(v, &store.Mutation{}, true); err != nil {
		return nil, err
	}
	return v, nil
}

func canonicalSpec(fields map[string]json.RawMessage) ([]byte, error) {
	raw, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

// Deployment is a live local identity and its attributed deployment key.
type Deployment struct {
	Identity object.Identity `json:"identity"`
	Digest   string          `json:"digest"`
	UID      string          `json:"uid"`
	By       string          `json:"by"`
}

// StaleBy returns live committed objects whose deploying key no longer has
// access, including revocations and changes to the committed policy.
func (e *Engine) StaleBy() ([]Deployment, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p, err := e.policy()
	if err != nil {
		return nil, e.failed(err)
	}
	var out []Deployment
	err = e.deployments(func(v *object.Version, by string) error {
		allowed, err := e.deployerAccepted(p, v, by)
		if err == nil && !allowed {
			out = append(out, Deployment{v.Object.Identity(), v.Digest.String(), v.Object.Metadata.UID, by})
		}
		return err
	})
	return out, e.failed(err)
}

func (e *Engine) deployerAccepted(p policy, v *object.Version, by string) (bool, error) {
	// Distribution ownership identifies a creator grant when a deployment
	// was committed by distribution reconciliation.
	for _, owner := range v.Object.Metadata.Owners {
		if owner.Kind == object.KindDistribution && owner.Scope == by {
			allowed, err := e.accepted(p, by, object.KindDistribution)
			if err != nil || !allowed {
				return allowed, err
			}
			break
		}
	}
	allowed, _, err := e.requestAccess(p, by, v.Object.Identity())
	return allowed, err
}

func (e *Engine) deployments(visit func(*object.Version, string) error) error {
	rows, err := e.db.ListCommitted()
	if err != nil {
		return err
	}
	for _, row := range rows {
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return err
		}
		by := v.Object.Metadata.Annotations[object.AnnBy]
		if v.Deleted || by == e.Self() || object.CanonicalKey(by) != nil {
			continue
		}
		if err := visit(v, by); err != nil {
			return err
		}
	}
	return nil
}

// DeleteBy tombstones every live local object attributed to key and removes
// that creator's Distribution application records in one journal mutation.
func (e *Engine) DeleteBy(key string) (uint64, error) {
	if err := object.CanonicalKey(key); err != nil {
		return 0, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return 0, err
	}
	m := &store.Mutation{DeleteAppliedBy: key}
	// Deliveries of that key's Secrets that outlived its acceptance go too.
	if err := e.dropSecretDeliveries(m, key); err != nil {
		return 0, e.failed(err)
	}
	err := e.deployments(func(v *object.Version, by string) error {
		if by != key {
			return nil
		}
		o := v.Object
		o.Metadata.Annotations = object.UserAnnotations(o.Metadata.Annotations)
		tomb, err := e.nextVersion(o, true, e.mesh)
		if err != nil {
			return err
		}
		m.Versions = append(m.Versions, store.Put{Envelope: tomb.Envelope})
		m.Changes = append(m.Changes, versionChange(RequestBase{Digest: v.Digest.String(), Version: v}, tomb))
		return nil
	})
	if err != nil {
		return 0, e.failed(err)
	}
	if len(m.Changes) > 0 {
		m.Principal, m.Reason = e.Self(), "delete-by"
		floor := e.clock.Last()
		m.HLCFloor = &floor
	}
	result, err := e.dbCommit(m)
	if err != nil {
		return 0, e.failed(err)
	}
	e.signal()
	return result.Gen, nil
}
