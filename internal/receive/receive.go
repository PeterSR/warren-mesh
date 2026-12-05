package receive

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// Outcome is a receipt decision. A nil error permits sync to checkpoint
// the decision, including deterministic refusals that need no digest row.
type Outcome string

const (
	Stored  Outcome = "stored"
	Stale   Outcome = "stale"
	Parked  Outcome = "parked"
	Refused Outcome = "refused"
)

// Receive verifies the wire envelope and decides it within the pinned mesh.
func (e *Engine) Receive(raw []byte) (Outcome, error) {
	v, err := object.Decode(raw)
	if err != nil {
		return Refused, nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	outcome, err := e.receive(v)
	if err == nil {
		err = e.afterReceive()
	}
	return outcome, err
}

// ReceivePage ingests one ordered peer page, then evaluates the target's
// runnable requests in (hlc, digest) order.
func (e *Engine) ReceivePage(raw []json.RawMessage) error {
	if len(raw) == 0 {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, envelope := range raw {
		v, err := object.Decode(envelope)
		if err == nil {
			if _, err := e.receive(v); err != nil {
				return err
			}
		}
	}
	return e.afterReceive()
}

func (e *Engine) afterReceive() error {
	if err := e.runRequests(); err != nil {
		return err
	}
	if e.refusalsChanged {
		e.refusalsChanged = false
		return e.refreshRefusals()
	}
	return nil
}

func (e *Engine) receive(v *object.Version) (Outcome, error) {
	if e.fault != nil {
		return Refused, e.fault
	}
	if e.mesh == "" || v.Mesh != e.mesh || v.Key() == e.genesis.Key() {
		return Refused, nil
	}
	if v.Object.Kind == object.KindLeave {
		return e.receiveLeave(v, false)
	}
	digest := v.Digest.String()
	listed := e.view.Listed(v.Signer, digest)
	evidence := v.Object.Kind == object.KindEndorsement && v.IsSecurity("")
	revocation := v.Object.Kind == object.KindEndorsement && v.Deleted
	if e.view.Left(v.Signer) && !listed {
		return Refused, nil
	}
	if listed && !inventoryKind(v.Object.Kind) {
		return Refused, nil
	}
	request := v.Role() == object.RoleRequest
	localRequest := request && v.Object.Metadata.Scope == e.Self()
	if request && (object.RequestDroppable(v, e.now()) || v.HLC.Wall < e.requestCutoff) {
		named, err := e.db.RequestNamed(v.Key(), digest)
		if err != nil {
			return Refused, e.failed(err)
		}
		if !named {
			return Refused, nil
		}
	}
	if localRequest {
		result, err := e.db.Request(digest)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return Refused, e.failed(err)
		}
		if result != nil && store.FinalOutcome(result.Outcome) {
			return Stale, nil
		}
		inc, err := e.db.ParkedRequestIncarnation(digest)
		if err != nil {
			return Refused, e.failed(err)
		}
		if (inc != "" && inc != strconv.FormatUint(e.incarnation[v.Signer], 10)) || e.predatesAdmission(v, v.Signer) {
			room, err := e.db.RequestIntake(v.Signer)
			if err != nil {
				return Refused, e.failed(err)
			}
			if !room {
				return Parked, nil
			}
			_, err = e.db.SetOutcome(store.Outcome{Digest: digest, Key: v.Key(), Signer: v.Signer,
				Outcome: store.OutcomeNotAccepted, Reason: "membership", Issued: v.HLC.Wall})
			return Refused, e.failed(err)
		}
	}
	if v.Object.Kind == object.KindStatus && v.HLC.Wall < e.now().Add(-statusDrop).UnixNano() {
		return Refused, nil
	}
	if v.Signer == e.Self() {
		if p, err := e.db.Pruned(v.Key()); err == nil {
			if v.Seq <= p.Seq || digest == p.Digest {
				return Stale, nil
			}
		} else if !errors.Is(err, store.ErrNotFound) {
			return Refused, e.failed(err)
		}
	}
	current, err := e.db.Version(v.Key(), v.Signer)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return Refused, e.failed(err)
	}
	replaceUnlisted := current != nil && listed && !e.view.Listed(v.Signer, current.Digest)
	if current != nil && !replaceUnlisted {
		curDigest, err := object.ParseDigest(current.Digest)
		if err != nil {
			return Refused, e.failed(err)
		}
		if !v.Rank().Beats(object.Rank{Seq: current.Seq, HLC: current.HLC, Digest: curDigest}) {
			return Stale, nil
		}
	}
	below, err := e.belowWatermark(v)
	if err != nil {
		return Refused, e.failed(err)
	}
	if below && !listed {
		return Stale, nil
	}
	var evict []store.Removal
	if !e.view.Reachable(v.Signer) {
		switch {
		case !evidence:
			return e.park(v, "no-claim")
		case revocation && e.known[v.Signer] == "" && (current == nil || !current.Tomb):
			// Unknown signers' tombstones have their own fixed cap and
			// never use the parked-evidence budget.
			var ok bool
			var err error
			evict, ok, err = e.tombstoneRoom(v)
			if err != nil {
				return Refused, e.failed(err)
			}
			if !ok {
				return Refused, e.dropForParking(true)
			}
		case current == nil && e.known[v.Signer] == "":
			ok, err := e.evidenceRoom(v)
			if err != nil {
				return Refused, e.failed(err)
			}
			if !ok {
				if revocation {
					return Refused, e.suspend(v)
				}
				return Refused, e.dropForParking(true)
			}
		}
	}
	if localRequest && current != nil {
		old, err := e.db.Request(current.Digest)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return Refused, e.failed(err)
		}
		if old == nil {
			room, err := e.db.RequestIntake(v.Signer)
			if err != nil {
				return Refused, e.failed(err)
			}
			if !room {
				return e.park(v, "request-rate")
			}
		}
		if old == nil || !store.FinalOutcome(old.Outcome) {
			e.refusalsChanged = true
		}
	}
	park, merge := object.ClockCheck(v, e.now())
	if park && !revocation {
		return e.park(v, "clock-ahead")
	}
	m := &store.Mutation{}
	withEviction(m, evict)
	own := v.Signer == e.Self()
	if own {
		if e.departure != "" || e.view.Left(e.Self()) {
			return e.park(v, "left")
		}
		if v.Role() == object.RoleCommitted && e.clockAhead() {
			return e.park(v, "clock-ahead")
		}
		if v.Seq < object.MaxSeq || v.Role() == object.RoleCommitted || v.Object.Kind == object.KindStatus {
			if err := e.db.RaiseSeq(v.Seq); err != nil {
				return Refused, e.failed(err)
			}
		}
		m.Meta = map[string]string{regressedKey: strconv.FormatUint(e.regressed+1, 10)}
		if v.Role() == object.RoleCommitted {
			if merge {
				e.clock.Observe(v.HLC)
			}
			v, err = e.reassert(v, m)
			if err != nil {
				return Refused, err
			}
			merge = true
		}
	}
	if replaceUnlisted {
		// The durable Leave has already invalidated this version.
		if err := e.removeUnlisted([]store.Removal{{Key: v.Key(), Signer: v.Signer}}); err != nil {
			return Refused, err
		}
	}
	if err := e.commit(v, m, merge); err != nil {
		if errors.Is(err, store.ErrLimit) {
			if revocation {
				return Refused, e.suspend(v)
			}
			// The cursor checkpoints the refusal. The daily scan can
			// retry when capacity is available.
			return Refused, nil
		}
		return Refused, err
	}
	if len(evict) > 0 {
		e.unknownRefill = refillPending
	}
	if own {
		e.regressed++
	}
	delete(e.unrecorded, v.Key())
	return Stored, nil
}

func (e *Engine) reassert(incoming *object.Version, m *store.Mutation) (*object.Version, error) {
	o := incoming.Object
	base, none, err := e.db.Base(incoming.Key())
	if err != nil {
		return nil, e.failed(err)
	}
	deleted := true
	if current, err := e.db.Committed(incoming.Key()); err == nil {
		v, err := e.db.Blob(current.Digest)
		if err != nil {
			return nil, e.failed(err)
		}
		o, deleted = v.Object, v.Deleted
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, e.failed(err)
	} else if !none {
		p, err := e.db.Pruned(incoming.Key())
		if err != nil {
			return nil, e.failed(err)
		}
		o.Metadata.Created, err = hlc.Parse(p.Created)
		if err != nil {
			return nil, e.failed(err)
		}
		o.Metadata.Annotations = nil
	} else {
		o.Metadata.Created = incoming.Object.Metadata.Created
		o.Metadata.Annotations = nil
	}
	v, err := e.nextVersion(o, deleted, e.mesh)
	if err != nil {
		return nil, err
	}
	m.Principal, m.Reason = e.Self(), regressedKey
	m.Changes = []store.Change{{Key: v.Key(), Before: base, After: v.Digest.String()}}
	return v, nil
}

func (e *Engine) suspend(v *object.Version) error {
	// Persist a high-water mark so even a restart cannot re-enable the
	// grant while the exact revocation payload is waiting for space.
	e.unrecorded[v.Key()] = v.Rank()
	if _, err := e.dbCommit(&store.Mutation{Evicted: []store.Evicted{watermark(v)}}); err != nil {
		return e.failed(err)
	}
	if err := e.refresh(); err != nil {
		return err
	}
	e.signal()
	if v.Signer == e.Self() || e.known[v.Signer] != "" {
		return ErrSuspended
	}
	return nil
}

func (e *Engine) evidenceRoom(v *object.Version) (bool, error) {
	limits := e.db.Limits()
	u := e.evidence[v.Signer]
	var total evidenceUsage
	for _, usage := range e.evidence {
		total.count += usage.count
		total.bytes += usage.bytes
	}
	rows, err := e.db.Parked()
	if err != nil {
		return false, err
	}
	unknown := total.count
	for _, row := range rows {
		if row.Digest == v.Digest.String() {
			continue
		}
		total.count++
		total.bytes += int64(row.Size)
		if e.known[row.Signer] == "" {
			unknown++
		}
		if row.Signer == v.Signer {
			u.count++
		}
	}
	return unknown < limits.ParkedUnknownAll && u.count < limits.ParkedPerSigner &&
		total.count < limits.ParkedRows && total.bytes+int64(len(v.PayloadBytes)) <= limits.ParkedBytes, nil
}

func (e *Engine) dropForParking(unknown bool) error {
	if unknown {
		if err := e.noteUnknownDrop(); err != nil {
			return err
		}
	}
	return e.requestResync()
}

func (e *Engine) park(v *object.Version, reason string) (Outcome, error) {
	known := e.known[v.Signer] != ""
	if known && v.Role() == object.RoleRequest && v.Object.Metadata.Scope == e.Self() {
		reason = "request-incarnation:" + strconv.FormatUint(e.incarnation[v.Signer], 10)
	}
	if !known {
		room, err := e.evidenceRoom(v)
		if err != nil {
			return Refused, e.failed(err)
		}
		if !room {
			return Refused, e.dropForParking(true)
		}
	}
	err := e.db.Park(v.Envelope, reason, known)
	if errors.Is(err, store.ErrLimit) && v.Object.Kind == object.KindEndorsement && v.Deleted {
		return Refused, e.suspend(v)
	}
	if errors.Is(err, store.ErrParkingLimit) {
		return Refused, e.dropForParking(!known)
	}
	if errors.Is(err, store.ErrLimit) {
		return Refused, nil
	}
	if err != nil {
		return Refused, e.failed(err)
	}
	return Parked, nil
}

// Authorize checks canonical signed evidence against the current local view,
// then reports whether peer is active. Older proof cannot replace local state.
func (e *Engine) Authorize(peer, mesh string, chain []object.Envelope) error {
	_, err := e.AuthorizeAt(peer, mesh, chain)
	return err
}

// AuthorizeAt is Authorize that also returns peer's incarnation as it stood
// when the decision was made, under the same hold of the lock: storing a
// proof for a member not learned yet is part of that decision, and the
// incarnation it moves to is the one the answer is about.
func (e *Engine) AuthorizeAt(peer, mesh string, chain []object.Envelope) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	err := e.authorize(peer, mesh, chain)
	return e.incarnation[peer], err
}

func (e *Engine) authorize(peer, mesh string, chain []object.Envelope) error {
	if e.mesh == "" || mesh != e.mesh || peer == e.Self() || len(chain) > maxProof {
		return ErrProof
	}
	if e.fault != nil {
		return e.fault
	}
	if e.departure != "" || !e.view.Active(e.Self()) || e.view.Left(peer) {
		return ErrNotMember
	}
	path, err := checkPath(e.genesis.Signer, peer, mesh, chain)
	if err != nil {
		return err
	}
	if e.view.Active(peer) {
		return nil
	}

	// Judge the whole path against the local winners before storing any
	// part of it. A known revocation, Leave or sponsor cap can break a
	// path despite every envelope having a valid signature.
	pending := make(map[string]member.Endorsement, len(path))
	m := &store.Mutation{}
	floor := e.clock.Last()
	regressed := e.regressed
	now := e.now()
	for i, v := range path {
		current, err := e.db.Version(v.Key(), v.Signer)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return e.failed(err)
		}
		listed := e.view.Listed(v.Signer, v.Digest.String())
		if current != nil {
			d, err := object.ParseDigest(current.Digest)
			if err != nil {
				return e.failed(err)
			}
			if !v.Rank().Beats(object.Rank{Seq: current.Seq, HLC: current.HLC, Digest: d}) {
				cached, ok := e.endorsements[current.Digest]
				if !ok {
					return ErrNotMember
				}
				path[i] = cached.claim.Version
				continue
			}
		}
		park, merge := object.ClockCheck(v, now)
		b, err := v.EndorsementBody()
		if err != nil {
			return ErrProof
		}
		if expiry, has := b.ExpiresAt(); park || (has && !now.Before(expiry)) {
			return ErrNotMember
		}
		below, err := e.belowWatermark(v)
		if err != nil {
			return e.failed(err)
		}
		expired, err := e.db.ExpiryDecided(v.Digest.String())
		if err != nil {
			return e.failed(err)
		}
		if (below && !listed) || expired {
			return ErrNotMember
		}
		if merge && floor.Before(v.HLC) {
			floor = v.HLC
		}
		if v.Signer == e.Self() {
			regressed++
		}
		pending[v.Key()] = member.Endorsement{Version: v, Body: *b}
		m.Versions = append(m.Versions, store.Put{Envelope: v.Envelope})
	}
	claims := make([]member.Endorsement, 0, len(e.claims)+len(pending))
	for _, claim := range e.claims {
		if _, replaced := pending[claim.Version.Key()]; !replaced {
			claims = append(claims, claim)
		}
	}
	for _, claim := range pending {
		claims = append(claims, claim)
	}
	view := member.Build(e.genesis, claims, e.departures)
	if !view.Active(peer) {
		return ErrNotMember
	}
	for i, v := range path {
		subject := peer
		if i+1 < len(path) {
			subject = path[i+1].Signer
		}
		if !view.HasAdmission(subject, v.Digest) {
			return ErrNotMember
		}
	}
	if len(m.Versions) == 0 {
		return nil
	}
	if floor != e.db.HLCFloor() {
		m.HLCFloor = &floor
	}
	if regressed != e.regressed {
		m.Meta = map[string]string{regressedKey: strconv.FormatUint(regressed, 10)}
	}
	if _, err := e.dbCommit(m); err != nil {
		return e.failed(err)
	}
	e.clock.Floor(floor)
	e.regressed = regressed
	if err := e.refresh(); err != nil {
		return err
	}
	e.signal()
	return nil
}

// Proof returns the current path for an active key and the pinned mesh.
func (e *Engine) Proof(key string) (string, []object.Envelope, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.departure != "" || !e.view.Active(e.Self()) || !e.view.Active(key) {
		return "", nil, ErrNotMember
	}
	if e.fault != nil {
		return "", nil, e.fault
	}
	path, ok := e.view.Path(key)
	if !ok {
		return "", nil, fmt.Errorf("%w: no path for %s", ErrProof, key)
	}
	return e.mesh, path, nil
}
