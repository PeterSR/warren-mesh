package receive

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

const (
	requestCutoffKey     = "request-retired-before"
	requestRevokedPrefix = "request-revoked-through:"
)

func (e *Engine) loadRequestState() error {
	cutoff, _, err := e.db.Meta(requestCutoffKey)
	if err != nil {
		return err
	}
	if cutoff != "" {
		if e.requestCutoff, err = strconv.ParseInt(cutoff, 10, 64); err != nil {
			return err
		}
	}
	rows, err := e.db.MetaByPrefix(requestRevokedPrefix)
	if err != nil {
		return err
	}
	e.revokedThrough = make(map[string]int64, len(rows))
	for key, rev := range rows {
		e.revokedThrough[key], err = strconv.ParseInt(rev, 10, 64)
		if err != nil {
			return err
		}
	}
	return nil
}

func validRequestHold(reason string) bool {
	return reason == "" || reason == "guard" || reason == "self-update"
}

// SetRequestHold changes the host's remote commit hold and retries pending
// requests. The guard and self-update coordinators own their durable state.
func (e *Engine) SetRequestHold(reason string) error {
	if !validRequestHold(reason) {
		return fmt.Errorf("receive: invalid request hold %q", reason)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.requestHold = reason
	e.markRequests()
	return e.runRequests()
}

// RequestOutcome reads a decision for an authenticated requester on the
// given channel incarnation. Unknown and other signers' digests are alike.
func (e *Engine) RequestOutcome(signer string, incarnation uint64, digest string) (*store.Request, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return nil, e.fault
	}
	if e.departure != "" || !e.view.Active(e.Self()) || !e.view.Active(signer) || e.incarnation[signer] != incarnation {
		return nil, ErrNotMember
	}
	row, err := e.db.Request(digest)
	if err != nil {
		return nil, err
	}
	if row.Signer != signer {
		return nil, store.ErrNotFound
	}
	return row, nil
}

// RequestOutcomes lists an authenticated requester's decisions, newest
// first, for GET /v1/peer/requests.
func (e *Engine) RequestOutcomes(signer string, incarnation uint64, limit int) ([]*store.Request, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return nil, e.fault
	}
	if e.departure != "" || !e.view.Active(e.Self()) || !e.view.Active(signer) || e.incarnation[signer] != incarnation {
		return nil, ErrNotMember
	}
	return e.db.RequestsBySigner(signer, limit)
}

// wakeRequests lowers the time the next request scan is due. A zero time
// is no time at all and never clears or replaces a wake already set.
func (e *Engine) wakeRequests(t time.Time) {
	if t.IsZero() {
		return
	}
	if e.requestWake.IsZero() || t.Before(e.requestWake) {
		e.requestWake = t
	}
}

// budgetWake maps the store's budget wake to a scan time. The store reads its
// clock once for the budget check and again for the wake, so every charge can
// leave the window between the two: the wake is then zero, and the window
// has already cleared, so the scan is due now.
func (e *Engine) budgetWake(at time.Time) time.Time {
	if at.IsZero() {
		return e.now()
	}
	return at
}

func (e *Engine) runRequests() error {
	if e.fault != nil {
		return e.fault
	}
	// An inactive target keeps its requests waiting: its own short
	// inactivity must not finalize them. A view change reschedules the scan.
	if e.mesh == "" || e.departure != "" || e.view.Left(e.Self()) || !e.view.Active(e.Self()) || e.clockAhead() {
		return nil
	}
	if !e.requestsDirty {
		return nil
	}
	e.requestsDirty = false
	completed := false
	defer func() {
		if !completed {
			e.requestsDirty = true
		}
	}()
	e.requestScans++
	e.requestWake = time.Time{}
	wake := e.wakeRequests
	rows, err := e.db.PendingRequests(e.Self())
	if err != nil {
		return e.failed(err)
	}
	p, err := e.policy()
	if err != nil {
		return e.failed(err)
	}
	if rows, err = e.orderRequests(p, rows); err != nil {
		return e.failed(err)
	}
	budget := map[string]bool{}
	for _, row := range rows {
		old, err := e.db.Request(row.Digest)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return e.failed(err)
		}
		if old == nil {
			if budget[row.Signer] {
				continue
			}
			room, err := e.db.RequestBudget(row.Signer)
			if err != nil {
				return e.failed(err)
			}
			if !room {
				budget[row.Signer] = true
				at, err := e.db.RequestBudgetWake(row.Signer)
				if err != nil {
					return e.failed(err)
				}
				wake(e.budgetWake(at))
				continue
			}
		}
		v, err := e.db.Blob(row.Digest)
		if err != nil {
			return e.failed(err)
		}
		decision := store.Outcome{Digest: row.Digest, Key: row.Key, Signer: row.Signer, Issued: v.HLC.Wall}
		decision.Outcome, decision.Reason, err = e.judgeRequest(p, row, v, decision)
		if errors.Is(err, ErrClockAhead) {
			e.requestsDirty = true
			return nil
		}
		if err != nil {
			return e.failed(err)
		}
		if decision.Outcome == store.OutcomeHeld || decision.Outcome == store.OutcomeWaitingForSigner {
			// Still pending: it can expire without any event.
			wake(time.Unix(0, v.HLC.Wall).Add(object.RequestExpiry + time.Nanosecond))
		}
		if len(decision.Reason) > 1024 {
			decision.Reason = strings.ToValidUTF8(decision.Reason[:1024], "")
		}
		if old != nil && old.Outcome == decision.Outcome && old.Reason == decision.Reason {
			continue
		}
		if decision.Outcome != store.OutcomeCommitted {
			if _, err := e.db.SetOutcome(decision); err != nil {
				return e.failed(err)
			}
		}
		if decision.Outcome != store.OutcomeCommitted || old != nil {
			if err := e.syncRefusal(p, v.Object.Identity()); err != nil {
				return err
			}
		}
	}
	completed = true
	return nil
}

// orderRequests is the evaluation order of pending requests: in order of
// local receipt, with a NodePolicy request from a key granted `*` by an
// exact-key rule first (the way to revoke a peer), and the principal whose
// guard was last rolled back behind everyone else's, so a peer that never
// confirms cannot keep the node held by always being next.
func (e *Engine) orderRequests(p policy, rows []*store.Stored) ([]*store.Stored, error) {
	rank := make([]int, len(rows))
	byDigest := map[string]int{}
	for i, row := range rows {
		byDigest[row.Digest] = i
		switch {
		case row.Kind == object.KindNodePolicy:
			ok, err := e.exactAdmin(p, row.Signer)
			if err != nil {
				return nil, err
			}
			if ok {
				rank[i] = 0
				continue
			}
			rank[i] = 1
		default:
			rank[i] = 1
		}
		if e.penalized != "" && row.Signer == e.penalized {
			rank[i] = 2
		}
	}
	out := slices.Clone(rows)
	slices.SortStableFunc(out, func(a, b *store.Stored) int {
		if c := rank[byDigest[a.Digest]] - rank[byDigest[b.Digest]]; c != 0 {
			return c
		}
		switch {
		case a.Rev < b.Rev:
			return -1
		case a.Rev > b.Rev:
			return 1
		}
		return strings.Compare(a.Digest, b.Digest)
	})
	return out, nil
}

// exactAdmin reports whether the committed policy grants `*` to key by a
// rule that names the key itself.
func (e *Engine) exactAdmin(p policy, key string) (bool, error) {
	for _, r := range p.rules {
		if !slices.Contains(r.kinds, object.GrantAll) || !slices.Contains(r.from.Keys, key) {
			continue
		}
		ok, err := e.matchesAccess(p, r, key)
		if ok || err != nil {
			return ok, err
		}
	}
	return false, nil
}

// predatesAdmission reports whether the request was signed at or before the
// creation of an endorsement on the signer's current path. Revocation and
// re-endorsement, or a lapse and renewal, give the endorsement a fresh
// `created`, so older requests never revive. This compares signed times
// only, never the target's clock.
func (e *Engine) predatesAdmission(v *object.Version, signer string) bool {
	return v.HLC.Compare(e.view.Fence(signer)) <= 0
}

// requestScanDue schedules a scan when its timer passed. A wake time far in
// the future means the wall clock stepped back, so scan then as well.
func (e *Engine) requestScanDue(now time.Time) {
	if e.requestWake.IsZero() {
		return
	}
	if !now.Before(e.requestWake) || e.requestWake.Sub(now) > object.RequestExpiry+2*time.Minute {
		e.markRequests()
	}
}

// The engine owns all mesh writes under its mutex. The store also checks
// the exact before digest when it commits the generation.
func (e *Engine) judgeRequest(p policy, row *store.Stored, v *object.Version, decision store.Outcome) (string, string, error) {
	kind, signer := v.Object.Kind, row.Signer
	parkedInc, err := e.db.ParkedRequestIncarnation(row.Digest)
	if err != nil {
		return "", "", err
	}
	if !e.view.Active(signer) || row.Rev <= e.revokedThrough[signer] || e.predatesAdmission(v, signer) ||
		(parkedInc != "" && parkedInc != strconv.FormatUint(e.incarnation[signer], 10)) {
		return store.OutcomeNotAccepted, "membership", nil
	}
	allowed, guarded, err := e.requestAccess(p, signer, v.Object.Identity())
	if err != nil {
		return "", "", err
	}
	if !allowed {
		if guarded == guardDenied {
			return store.OutcomeNotAccepted, "plugin-role", nil
		}
		return store.OutcomeNotAccepted, "policy", nil
	}
	if object.RequestExpired(v, e.now()) || v.HLC.Wall < e.requestCutoff {
		return store.OutcomeExpired, "", nil
	}
	if err := object.CheckRequestShape(v); err != nil {
		return store.OutcomeNotAccepted, err.Error(), nil
	}
	if object.IsReservedProgram(kind, v.Object.Metadata.Name) {
		return store.OutcomeNotAccepted, "self", nil
	}
	if e.refuseRequest != nil && !v.Deleted {
		if reason := e.refuseRequest(v.Object); reason != "" {
			return store.OutcomeNotAccepted, reason, nil
		}
	}

	base, err := e.base(v.Object.Identity())
	if err != nil {
		return "", "", err
	}
	if v.Object.Metadata.Annotations[object.AnnBase] != base.Digest {
		return store.OutcomeStaleBase, "", nil
	}
	md := v.Object.Metadata
	if base.Digest == object.BaseNone {
		if md.Created != v.HLC {
			return store.OutcomeUIDMismatch, "", nil
		}
	} else if md.UID != base.UID || md.Created != base.Created {
		return store.OutcomeUIDMismatch, "", nil
	}
	if err := object.UnknownFields(&v.Object); err != nil {
		return store.OutcomeUnknownField, err.Error(), nil
	}
	if hold := e.hold(); hold != "" {
		return store.OutcomeHeld, hold, nil
	}
	var window time.Duration
	if guarded == guardRequired {
		if !e.hasDirect(signer) {
			return store.OutcomeWaitingForSigner, "", nil
		}
		if window, err = e.guardWindow(md.Annotations[object.AnnGuard]); err != nil {
			return store.OutcomeNotAccepted, err.Error(), nil
		}
	}
	if e.clockAhead() {
		return "", "", ErrClockAhead
	}
	if kind == object.KindChild && !v.Deleted {
		if err := e.checkChildLimit(v.Object.Metadata.Name); err != nil {
			if errors.Is(err, store.ErrLimit) {
				return store.OutcomeNotAccepted, "child-limit", nil
			}
			return "", "", err
		}
	}
	o := v.Object
	o.Metadata.Annotations = object.UserAnnotations(md.Annotations)
	o.Metadata.Annotations[object.AnnBy] = signer
	o.Metadata.Annotations[object.AnnRequest] = row.Digest
	if base.Digest == object.BaseNone || (base.Tombstone && !v.Deleted) {
		o.Metadata.Created = hlc.Time{}
	}
	if base.Version != nil && !base.Tombstone && !v.Deleted {
		preserveEnabledEdit(&o, base.Version.Object)
	}

	committed, err := e.nextVersion(o, v.Deleted, e.mesh)
	if errors.Is(err, object.ErrTooLarge) {
		return store.OutcomeNotAccepted, "commit exceeds payload limit", nil
	}
	if errors.Is(err, store.ErrSeqExhausted) {
		return store.OutcomeNotAccepted, "seq-exhausted", nil
	}
	if err != nil {
		return "", "", err
	}
	decision.Outcome = store.OutcomeCommitted
	m := &store.Mutation{Principal: signer, Reason: "request",
		Changes: []store.Change{versionChange(base, committed)}, Outcomes: []store.Outcome{decision}}
	var g store.Guard
	if guarded == guardRequired {
		if g, err = e.newGuard(signer, "request", row.Digest, window); err != nil {
			return "", "", err
		}
		if base.Version != nil {
			g.Retained = []string{base.Digest}
		}
		k, val := store.GuardMeta(g)
		m.Meta = map[string]string{k: val}
		m.Retain = g.Retained
	}
	if err := e.commit(committed, m, true); err != nil {
		if errors.Is(err, store.ErrLimit) {
			return store.OutcomeNotAccepted, "capacity", nil
		}
		return "", "", err
	}
	if guarded == guardRequired {
		g.Gen = m.Gen
		e.guardOpened(g)
	}
	return store.OutcomeCommitted, "", nil
}

type guardResult uint8

const (
	guardNone guardResult = iota
	guardRequired
	guardDenied
)

var pluginKinds = []string{object.KindLink, object.KindAdmission, object.KindSupervisor, object.KindStoreAccess}

func (e *Engine) requestAccess(p policy, signer string, id object.Identity) (bool, guardResult, error) {
	kind := id.Kind
	if object.IsReservedProgram(kind, id.Name) {
		kind = object.GrantAll
	}
	allowed, err := e.accepted(p, signer, kind)
	if err != nil || !allowed {
		return false, guardNone, err
	}
	switch {
	case id.Kind == object.KindNodePolicy || slices.Contains(pluginKinds, id.Kind):
		return true, guardRequired, nil
	case id.Kind != object.KindProgram && id.Kind != object.KindExternalProgram:
		return true, guardNone, nil
	}
	roles, err := e.pluginRoles(id.Name)
	if err != nil {
		return false, guardNone, err
	}
	for _, role := range roles {
		allowed, err := e.accepted(p, signer, role)
		if err != nil {
			return false, guardNone, err
		}
		if !allowed {
			return false, guardDenied, nil
		}
	}
	if len(roles) != 0 {
		return true, guardRequired, nil
	}
	return true, guardNone, nil
}

func (e *Engine) pluginRoles(program string) ([]string, error) {
	rows, err := e.db.CommittedPlugins()
	if err != nil {
		return nil, err
	}
	var roles []string
	for _, row := range rows {
		role, err := e.db.Blob(row.Digest)
		if err != nil {
			return nil, err
		}
		var spec struct{ Program string }
		if err := json.Unmarshal(role.Object.Spec, &spec); err != nil {
			return nil, err
		}
		if spec.Program == program && !slices.Contains(roles, row.Kind) {
			roles = append(roles, row.Kind)
		}
	}
	return roles, nil
}

func preserveEnabledEdit(next *object.Object, current object.Object) {
	if next.Kind != object.KindProgram || !maps.Equal(next.Metadata.Labels, current.Metadata.Labels) ||
		!maps.Equal(object.UserAnnotations(next.Metadata.Annotations), object.UserAnnotations(current.Metadata.Annotations)) {
		return
	}
	// Compare JSON structure so formatting and field order cannot change
	// attribution. Preserve exact JSON numbers when decoding.
	before, beforeOK := enabledSpec(current.Spec)
	after, afterOK := enabledSpec(next.Spec)
	if !beforeOK || !afterOK || before.enabled == after.enabled || before.rest != after.rest {
		return
	}
	next.Metadata.Owners = current.Metadata.Owners
	if next.Metadata.Annotations == nil {
		next.Metadata.Annotations = map[string]string{}
	}
	if bundle := current.Metadata.Annotations[object.AnnBundle]; bundle != "" {
		next.Metadata.Annotations[object.AnnBundle] = bundle
	}
	if request := current.Metadata.Annotations[object.AnnRequest]; request != "" && next.Metadata.Annotations[object.AnnRequest] == "" {
		next.Metadata.Annotations[object.AnnRequest] = request
	}
	if by := current.Metadata.Annotations[object.AnnBy]; by != "" {
		next.Metadata.Annotations[object.AnnBy] = by
	} else {
		delete(next.Metadata.Annotations, object.AnnBy)
	}
}

type programFields struct {
	enabled bool
	rest    string
}

func enabledSpec(raw json.RawMessage) (programFields, bool) {
	var f map[string]json.RawMessage
	if err := json.Unmarshal(raw, &f); err != nil {
		return programFields{}, false
	}
	out := programFields{enabled: true}
	if enabled, ok := f["enabled"]; ok {
		if err := json.Unmarshal(enabled, &out.enabled); err != nil {
			return out, false
		}
	}
	delete(f, "enabled")
	rest, err := canonicalSpec(f)
	out.rest = string(rest)
	return out, err == nil
}

func versionChange(base RequestBase, v *object.Version) store.Change {
	c := store.Change{Key: v.Key(), After: v.Digest.String()}
	if base.Digest != object.BaseNone {
		c.Before = base.Digest
	}
	var before []object.Owner
	if base.Version != nil {
		before = base.Version.Object.Metadata.Owners
	}
	after := v.Object.Metadata.Owners
	if !slices.Equal(before, after) {
		if len(before) != 0 {
			raw, _ := json.Marshal(before)
			c.OwnersBefore = string(raw)
		}
		if len(after) != 0 {
			raw, _ := json.Marshal(after)
			c.OwnersAfter = string(raw)
		}
	}
	return c
}

func (e *Engine) retireRequests(now time.Time) error {
	cutoff := max(e.requestCutoff, now.Add(-object.RequestDrop).UnixNano())
	rows, err := e.db.OldRequestVersions(cutoff)
	if err != nil {
		return e.failed(err)
	}
	m := &store.Mutation{}
	for _, row := range rows {
		m.Removals = append(m.Removals, store.Removal{Key: row.Key, Signer: row.Signer})
	}
	detached, err := e.db.HasOldRequestOutcomes(cutoff)
	if err != nil {
		return e.failed(err)
	}
	if len(m.Removals) == 0 && !detached {
		return nil
	}
	m.Meta = map[string]string{requestCutoffKey: strconv.FormatInt(cutoff, 10)}
	if _, err := e.dbCommit(m); err != nil {
		return e.failed(err)
	}
	e.requestCutoff = cutoff
	if err := e.db.CollectRequestOutcomes(cutoff); err != nil {
		return e.failed(err)
	}
	e.signal()
	return nil
}

func refusalName(id object.Identity) string {
	return "refused." + strings.ToLower(id.Kind) + "-" + id.Name
}

// refusalIdentity is the identity a refusal Status name is about, for a
// node-scoped kind.
func refusalIdentity(self, name string) (object.Identity, bool) {
	part, _ := strings.CutPrefix(name, "refused.")
	kind, rest, _ := strings.Cut(part, "-")
	for _, k := range object.Kinds() {
		if object.NodeScoped(k) && strings.ToLower(k) == kind {
			return object.Identity{Kind: k, Scope: self, Name: rest}, true
		}
	}
	return object.Identity{}, false
}

// refusalBody is what the refusal Status of id shows: the first refused
// request whose signer may still ask for it, or nothing.
func (e *Engine) refusalBody(p policy, id object.Identity) (object.StatusBody, error) {
	var body object.StatusBody
	rows, err := e.db.RequestsFor(id.Key())
	if err != nil {
		return body, err
	}
	for _, row := range rows {
		if row.Outcome == store.OutcomeCommitted {
			continue
		}
		allowed, _, err := e.requestAccess(p, row.Signer, id)
		if err != nil {
			return body, err
		}
		if allowed {
			return object.StatusBody{State: row.Outcome, Since: time.Unix(0, row.At).UTC().Format(time.RFC3339Nano),
				Detail: row.Reason, Subject: row.Digest}, nil
		}
	}
	return body, nil
}

func (e *Engine) syncRefusal(p policy, id object.Identity) error {
	if e.canSign() != nil {
		return nil
	}
	body, err := e.refusalBody(p, id)
	if err != nil {
		return e.failed(err)
	}
	name := refusalName(id)
	old, err := e.writtenVersion(object.Identity{Kind: object.KindStatus, Scope: e.Self(), Name: name}, e.Self())
	if err != nil {
		return e.failed(err)
	}
	if body.State == "" && (old == nil || old.Deleted) {
		return nil
	}
	if old != nil && !old.Deleted {
		var was object.StatusBody
		if err := json.Unmarshal(old.Object.Body, &was); err == nil && was == body {
			return nil
		}
	}
	if len(body.Detail) > 4096 {
		body.Detail = body.Detail[:4096]
	}
	_, err = e.publish(manifest(object.KindStatus, e.Self(), name, body), body.State == "")
	if errors.Is(err, store.ErrLimit) || errors.Is(err, store.ErrSeqExhausted) {
		return nil
	}
	return err
}

func (e *Engine) refreshRefusals() error {
	if e.canSign() != nil {
		return nil
	}
	keys, err := e.db.RefusalKeys()
	if err != nil {
		return e.failed(err)
	}
	// Status has its own retention. Retract a published refusal even if
	// its last decision row has already aged out.
	published, err := e.db.LocalRefusalStatuses()
	if err != nil {
		return e.failed(err)
	}
	for _, row := range published {
		id, err := object.ParseKey(row.Key)
		if err != nil {
			return e.failed(err)
		}
		if rid, ok := refusalIdentity(e.Self(), id.Name); ok {
			keys = append(keys, rid.Key())
		}
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	p, err := e.policy()
	if err != nil {
		return e.failed(err)
	}
	for _, key := range keys {
		id, err := object.ParseKey(key)
		if err != nil {
			return e.failed(err)
		}
		if err := e.syncRefusal(p, id); err != nil {
			return err
		}
	}
	return nil
}
