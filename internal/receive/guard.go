package receive

import (
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

// The lockout guard. A generation from a remote principal that
// touches guarded objects (plugin roles, NodePolicy, Programs referenced by
// plugin roles) commits with a guard record: it must become ready within
// the ready window, and then the principal must confirm it over a pipe
// opened after ready within the confirm window. Anything else, a restart
// with the guard still open included, rolls it back by signing inverse
// changes. While a guard is open, remote commits are held.

// GuardOptions sets the guard windows. Zero values take the defaults.
type GuardOptions struct {
	Ready   time.Duration // 60 s
	Confirm time.Duration // 120 s
	// MaxConfirm bounds `warren/guard` (30 min).
	MaxConfirm time.Duration
}

const (
	defaultGuardReady   = 60 * time.Second
	defaultGuardConfirm = 120 * time.Second
	maxGuardConfirm     = 30 * time.Minute
	// guardKeep is how many closed guards are kept for listing.
	guardKeep = 64
	// GuardStatusName is the Status this node publishes about its latest
	// guard.
	GuardStatusName = "node.lockout-guard"
)

// Guard errors a confirm can get.
var (
	ErrGuardUnknown = errors.New("receive: no such open guard for this principal")
	ErrGuardEarly   = errors.New("receive: the guard is not ready, or the pipe was opened before it was")
	ErrGuardRefused = errors.New("receive: the committed policy no longer lets the principal manage what the guard changed")
)

// GuardInfo describes a guard to its principal (GET /v1/peer/guards).
type GuardInfo struct {
	ID          uint64 `json:"id"`
	Attempt     string `json:"attempt"`
	Kind        string `json:"kind"`
	Subject     string `json:"subject"`
	SubjectKind string `json:"subjectKind"`
	State       string `json:"state"`
	Reason      string `json:"reason,omitempty"`
	// Wall times as RFC 3339, for display.
	ReadyAt         string `json:"readyAt,omitempty"`
	ConfirmDeadline string `json:"confirmDeadline,omitempty"`
}

type guardClock struct {
	committed time.Duration
	ready     time.Duration
	isReady   bool
}

func newAttempt() string {
	var b [20]byte
	_, _ = rand.Read(b[:])
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b[:]))
}

func (e *Engine) guardWindows() (ready, confirm, maximum time.Duration) {
	ready, confirm, maximum = e.guardOpts.Ready, e.guardOpts.Confirm, e.guardOpts.MaxConfirm
	if ready <= 0 {
		ready = defaultGuardReady
	}
	if confirm <= 0 {
		confirm = defaultGuardConfirm
	}
	if maximum <= 0 {
		maximum = maxGuardConfirm
	}
	return
}

// guardWindow reads `warren/guard` (a duration up to 30 minutes).
func (e *Engine) guardWindow(annotation string) (time.Duration, error) {
	_, confirm, maximum := e.guardWindows()
	if annotation == "" {
		return confirm, nil
	}
	d, err := time.ParseDuration(annotation)
	if err != nil || d <= 0 || d > maximum {
		return 0, fmt.Errorf("warren/guard must be a duration up to %s", maximum)
	}
	return d, nil
}

// SetDirectChannel tells the engine how to ask whether a key has a direct
// peer channel to this node. The function must not call into the engine.
func (e *Engine) SetDirectChannel(f func(key string) bool) {
	e.mu.Lock()
	e.direct = f
	e.mu.Unlock()
}

func (e *Engine) hasDirect(key string) bool {
	return e.direct != nil && e.direct(key)
}

// PeerConnected retries what waits for a signer's direct channel.
func (e *Engine) PeerConnected(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.markRequests()
	_ = e.runRequests()
	e.signal()
}

// hold is the reason remote commits are held now: the host's (a
// self-update candidate), an open self-update intent, or an open guard.
func (e *Engine) hold() string {
	switch {
	case e.requestHold != "":
		return e.requestHold
	case e.coreOpen:
		return "self-update"
	case len(e.guardClocks) > 0:
		return "guard"
	}
	return ""
}

// holdFor is hold for a commit signed by signer: a lockout guard holds
// remote commits only, local ones proceed.
func (e *Engine) holdFor(signer string) string {
	if signer == e.Self() && e.requestHold == "" && !e.coreOpen {
		return ""
	}
	return e.hold()
}

// distGuardWindow is the confirm window of a Distribution's guarded
// generations: its `warren/guard` annotation, else the default.
func (e *Engine) distGuardWindow(v *object.Version) (time.Duration, error) {
	return e.guardWindow(v.Object.Metadata.Annotations[object.AnnGuard])
}

// newGuard starts the record of a guarded generation.
func (e *Engine) newGuard(principal, subjectKind, subject string, window time.Duration) (store.Guard, error) {
	prev, err := e.db.LastGen()
	if err != nil {
		return store.Guard{}, err
	}
	ready, _, _ := e.guardWindows()
	now := e.now()
	return store.Guard{Attempt: newAttempt(), PrevGen: prev, Principal: principal, Subject: subject, SubjectKind: subjectKind,
		State: store.GuardCommitted, Window: int64(window), CommittedAt: now.UnixNano(), ReadyDeadline: now.Add(ready).UnixNano()}, nil
}

// retainable drops before digests whose blobs are gone (a pruned
// tombstone's marker): there is nothing to restore but a tombstone.
func (e *Engine) retainable(m *store.Mutation) {
	put := map[string]bool{}
	for _, p := range m.Versions {
		if v, err := object.ParseStored(p.Envelope); err == nil {
			put[v.Digest.String()] = true
		}
	}
	var keep []string
	for _, d := range m.Retain {
		if put[d] {
			keep = append(keep, d)
			continue
		}
		if _, err := e.db.Blob(d); err == nil {
			keep = append(keep, d)
		}
	}
	m.Retain = keep
}

func (e *Engine) guardOpened(g store.Guard) {
	if e.guardClocks == nil {
		e.guardClocks = map[string]*guardClock{}
	}
	e.guardClocks[g.Attempt] = &guardClock{committed: e.elapsed()}
	if g.Principal != e.penalized {
		e.penalized = ""
	}
	e.markRequests()
	e.signal()
	e.publishGuardStatus(g)
}

// commitGuarded commits a guarded generation. The returned guard has the
// generation's number.
func (e *Engine) commitGuarded(m *store.Mutation, g store.Guard) (*store.Result, store.Guard, error) {
	for _, c := range m.Changes {
		if c.Before != "" {
			g.Retained = append(g.Retained, c.Before)
		}
	}
	slices.Sort(g.Retained)
	g.Retained = slices.Compact(g.Retained)
	probe := &store.Mutation{Retain: g.Retained, Versions: m.Versions}
	e.retainable(probe)
	g.Retained = probe.Retain
	m.Retain = append(m.Retain, g.Retained...)
	if m.Meta == nil {
		m.Meta = map[string]string{}
	}
	k, v := store.GuardMeta(g)
	m.Meta[k] = v
	res, err := e.dbCommit(m)
	if err != nil {
		return nil, g, err
	}
	g.Gen = res.Gen
	return res, g, nil
}

// OpenGuards lists the open change guards, for the host's readiness check.
func (e *Engine) OpenGuards() ([]*store.Guard, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.guardClocks) == 0 {
		return nil, nil
	}
	rows, err := e.db.Guards()
	if err != nil {
		return nil, err
	}
	var out []*store.Guard
	for _, g := range rows {
		if g.Open() {
			out = append(out, g)
		}
	}
	return out, nil
}

// GuardReady marks a committed guard ready: the reconciler applied its
// generation and every replaced plugin instance is ready. It returns the
// principal and the elapsed-clock reading of ready, so the host can close
// the principal's older channels.
func (e *Engine) GuardReady(attempt string) (string, time.Duration, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	c := e.guardClocks[attempt]
	if c == nil || c.isReady {
		return "", 0, ErrGuardUnknown
	}
	g, err := e.db.GuardByAttempt(attempt)
	if err != nil {
		return "", 0, err
	}
	if g.State != store.GuardCommitted {
		return "", 0, ErrGuardUnknown
	}
	now := e.now()
	g.State, g.ReadyAt, g.ConfirmDeadline = store.GuardReady, now.UnixNano(), now.Add(time.Duration(g.Window)).UnixNano()
	k, v := store.GuardMeta(*g)
	if _, err := e.dbCommit(&store.Mutation{Meta: map[string]string{k: v}}); err != nil {
		return "", 0, e.failed(err)
	}
	c.isReady, c.ready = true, e.elapsed()
	e.signal()
	e.publishGuardStatus(*g)
	return g.Principal, c.ready, nil
}

// CheckGuards enforces the guard deadlines on the monotonic clock.
func (e *Engine) CheckGuards() error { return e.CheckGuardsExplained(nil) }

// CheckGuardsExplained is CheckGuards where a guard that missed its ready
// deadline says what it was waiting for, as explain tells (it runs under
// the engine's lock and asks the engine nothing).
func (e *Engine) CheckGuardsExplained(explain func(*store.Guard) string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.checkGuardsWith(explain)
}

func (e *Engine) checkGuards() error { return e.checkGuardsWith(nil) }

func (e *Engine) checkGuardsWith(explain func(*store.Guard) string) error {
	if e.fault != nil || len(e.guardClocks) == 0 {
		return e.fault
	}
	ready, _, _ := e.guardWindows()
	now := e.elapsed()
	for attempt, c := range e.guardClocks {
		g, err := e.db.GuardByAttempt(attempt)
		if err != nil {
			return e.failed(err)
		}
		switch {
		case !g.Open():
			delete(e.guardClocks, attempt)
		case !c.isReady && now-c.committed >= ready:
			reason := "ready deadline passed"
			if explain != nil {
				if why := explain(g); why != "" {
					reason += ": " + why
				}
			}
			if err := e.rollbackGuard(g, reason); err != nil {
				return err
			}
		case c.isReady && now-c.ready >= time.Duration(g.Window):
			if err := e.rollbackGuard(g, "not confirmed by the principal in time"); err != nil {
				return err
			}
		}
	}
	return e.afterReceive()
}

// recoverGuards rolls back every guard a restart found open: its
// deadlines were in the old process.
func (e *Engine) recoverGuards() error {
	rows, err := e.db.Guards()
	if err != nil {
		return err
	}
	for _, g := range rows {
		if g.Open() {
			if err := e.rollbackGuard(g, "restarted with the guard open"); err != nil {
				return err
			}
		}
	}
	if err := e.pruneGuards(rows); err != nil {
		return err
	}
	// A halt's Status may have gone unpublished with the old process.
	return e.publishRollouts()
}

func (e *Engine) pruneGuards(rows []*store.Guard) error {
	var closed []*store.Guard
	for _, g := range rows {
		if !g.Open() {
			closed = append(closed, g)
		}
	}
	if len(closed) <= guardKeep {
		return nil
	}
	m := &store.Mutation{Meta: map[string]string{}}
	for _, g := range closed[:len(closed)-guardKeep] {
		m.Meta[store.GuardMetaPrefix+g.Attempt] = ""
	}
	_, err := e.dbCommit(m)
	return err
}

// rollbackGuard signs inverse changes for every identity of the guarded
// generation whose committed digest is still the generation's, restoring
// ownership, in one generation; it restores applied Distribution records
// and closes the guard. Mandatory: it signs during clock-ahead too.
func (e *Engine) rollbackGuard(g *store.Guard, reason string) error {
	if e.departure != "" {
		return nil
	}
	gen, err := e.db.Generation(g.Gen)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return e.failed(err)
	}
	m := &store.Mutation{Principal: g.Principal, Reason: "lockout-guard", Attempt: g.Attempt, Meta: map[string]string{}}
	if gen != nil {
		for _, c := range gen.Changes {
			cur, err := e.db.Committed(c.Key)
			if err != nil || cur.Digest != c.After {
				if err != nil && !errors.Is(err, store.ErrNotFound) {
					return e.failed(err)
				}
				// A local commit since: left out of the rollback.
				continue
			}
			after, err := e.db.Blob(c.After)
			if err != nil {
				return e.failed(err)
			}
			restore, deleted := after.Object, true
			if c.Before != "" {
				if before, err := e.db.Blob(c.Before); err == nil {
					restore, deleted = before.Object, before.Deleted
				}
			}
			if deleted {
				if after.Deleted {
					continue
				}
				// Created before this generation: a tombstone of the
				// created uid.
				restore = after.Object
			}
			v, err := e.nextVersion(restore, deleted, e.mesh)
			if err != nil {
				return err
			}
			m.Versions = append(m.Versions, store.Put{Envelope: v.Envelope, Reserve: true})
			m.Changes = append(m.Changes, versionChange(RequestBase{Digest: c.After, Version: after}, v))
		}
	}
	if len(m.Changes) == 0 {
		m.Principal, m.Reason, m.Attempt = "", "", ""
	}
	for _, d := range g.Drop {
		m.Meta[store.AppliedMetaPrefix+d] = ""
	}
	for _, a := range g.Restore {
		k, v := store.AppliedMeta(a)
		m.Meta[k] = v
	}
	if g.SubjectKind == "distribution" {
		m.Meta[guardFencePrefix+g.Subject] = "lockout-guard"
	}
	if g.Rollout != "" {
		if err := e.decideRollout(m, g.Rollout, store.RolloutRolledBack, "lockout-guard"); err != nil {
			return err
		}
	}
	if g.RolloutPrev != nil {
		// The rollback of a failed attempt is undone: the node is on the
		// failed version and stays there. The decision stays final (never
		// healthy after a failure) and onFailure is not run again; a new
		// attempt (another Rollout or Distribution version) goes on.
		r := *g.RolloutPrev
		const undone = "lockout guard undid the rollback"
		if !store.RolloutFailure(r.Decision) {
			r.Decision, r.Detail = store.RolloutFailed, undone
		} else {
			r.Detail = strings.TrimPrefix(r.Detail+"; "+undone, "; ")
		}
		r.Handled, r.At = "halted", e.now().UnixNano()
		if r.Seq, err = e.nextRolloutSeq(); err != nil {
			return e.failed(err)
		}
		k, v := store.RolloutMeta(r)
		m.Meta[k] = v
		delete(e.rollouts, r.Rollout+":"+r.Digest)
	}
	m.Release = append(m.Release, g.Retained...)
	g.State, g.Reason, g.ClosedAt = store.GuardRolledBack, reason, e.now().UnixNano()
	k, v := store.GuardMeta(*g)
	m.Meta[k] = v
	floor := e.clock.Last()
	m.HLCFloor = &floor
	if _, err := e.dbCommit(m); err != nil {
		return e.failed(err)
	}
	delete(e.guardClocks, g.Attempt)
	e.penalized = g.Principal
	e.refusalsChanged = true
	e.markRequests()
	e.signal()
	e.publishGuardStatus(*g)
	if g.RolloutPrev != nil {
		return e.publishRollouts()
	}
	return nil
}

const guardFencePrefix = "guard-fence:"

// guardFenced reports whether a guard rolled back this Distribution digest.
func (e *Engine) guardFenced(digest string) (bool, error) {
	_, ok, err := e.db.Meta(guardFencePrefix + digest)
	return ok, err
}

// ConfirmGuard records the principal's confirm of a ready guard. opened is
// the elapsed-clock reading when the calling pipe's session was opened.
func (e *Engine) ConfirmGuard(principal string, id uint64, attempt string, opened time.Duration) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return e.fault
	}
	if !e.view.Active(principal) {
		return ErrNotMember
	}
	if intent, err := e.CoreIntent(); err == nil && intent.Digest != "" && intent.Digest == attempt {
		return e.confirmCore(principal, id, intent, opened)
	}
	g, err := e.db.GuardByAttempt(attempt)
	if errors.Is(err, store.ErrNotFound) {
		return ErrGuardUnknown
	}
	if err != nil {
		return err
	}
	if g.Principal != principal || g.Gen != id {
		return ErrGuardUnknown
	}
	switch g.State {
	case store.GuardConfirmed:
		return nil
	case store.GuardReady:
	case store.GuardCommitted:
		return ErrGuardEarly
	default:
		return ErrGuardUnknown
	}
	c := e.guardClocks[attempt]
	if c == nil || !c.isReady || opened <= c.ready {
		return ErrGuardEarly
	}
	p, err := e.policy()
	if err != nil {
		return e.failed(err)
	}
	ok, err := e.guardManageable(p, g)
	if err != nil {
		return e.failed(err)
	}
	if !ok {
		return ErrGuardRefused
	}
	g.State, g.ClosedAt = store.GuardConfirmed, e.now().UnixNano()
	k, v := store.GuardMeta(*g)
	m := &store.Mutation{Meta: map[string]string{k: v}, Release: g.Retained}
	if _, err := e.dbCommit(m); err != nil {
		return e.failed(err)
	}
	delete(e.guardClocks, attempt)
	e.penalized = ""
	e.markRequests()
	e.signal()
	e.publishGuardStatus(*g)
	return e.afterReceive()
}

// guardManageable reports whether the committed policy still lets the
// principal change every identity the guard changed: a confirm from a
// principal that locked itself out of what it changed is refused, and the
// guard rolls back.
func (e *Engine) guardManageable(p policy, g *store.Guard) (bool, error) {
	gen, err := e.db.Generation(g.Gen)
	if err != nil {
		return false, err
	}
	if g.SubjectKind == "distribution" {
		if ok, err := e.distAccepted(p, g.Principal); err != nil || !ok {
			return false, err
		}
	}
	for _, c := range gen.Changes {
		id, err := object.ParseKey(c.Key)
		if err != nil {
			return false, err
		}
		if object.IsReservedProgram(id.Kind, id.Name) {
			if ok, err := e.accepted(p, g.Principal, object.GrantAll); err != nil || !ok {
				return false, err
			}
			continue
		}
		ok, _, err := e.requestAccess(p, g.Principal, id)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// GuardsFor lists a principal's guards: open ones, or those of subject in
// any state when subject is set.
func (e *Engine) GuardsFor(principal, subject string) ([]GuardInfo, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return nil, e.fault
	}
	rows, err := e.db.Guards()
	if err != nil {
		return nil, err
	}
	out := []GuardInfo{}
	for _, g := range rows {
		if g.Principal != principal || (subject == "" && !g.Open()) || (subject != "" && g.Subject != subject) {
			continue
		}
		info := GuardInfo{ID: g.Gen, Attempt: g.Attempt, Kind: store.GuardKindChange, Subject: g.Subject, SubjectKind: g.SubjectKind,
			State: g.State, Reason: g.Reason}
		if g.ReadyAt != 0 {
			info.ReadyAt = time.Unix(0, g.ReadyAt).UTC().Format(time.RFC3339Nano)
			info.ConfirmDeadline = time.Unix(0, g.ConfirmDeadline).UTC().Format(time.RFC3339Nano)
		}
		out = append(out, info)
	}
	if intent, err := e.CoreIntent(); err == nil && intent.Digest != "" && intent.Principal == principal &&
		(subject == "" || subject == intent.Subject) {
		state := store.GuardCommitted
		switch {
		case intent.State == "confirmed":
			state = store.GuardConfirmed
		case intent.State == "candidate" && e.coreReady != 0:
			state = store.GuardReady
		}
		out = append(out, GuardInfo{ID: intent.PreGen, Attempt: intent.Digest, Kind: "self-update", Subject: intent.Subject,
			SubjectKind: "distribution", State: state})
	}
	return out, nil
}

// SignedBySelf reports whether digest is a version this node signed (a
// request or a Distribution), so its Warren confirms only its own guards.
func (e *Engine) SignedBySelf(digest string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	v, err := e.db.Blob(digest)
	return err == nil && v.Signer == e.Self()
}

func (e *Engine) publishGuardStatus(g store.Guard) {
	if e.canSign() != nil && g.State != store.GuardRolledBack {
		return
	}
	detail := g.SubjectKind + " " + g.Subject + " from " + g.Principal
	if g.Reason != "" {
		detail = "lockout-guard: " + g.Reason + "; " + detail
	}
	body := object.StatusBody{State: g.State, Since: e.now().UTC().Format(time.RFC3339Nano), Detail: detail, Subject: g.Subject}
	if _, err := e.publish(manifest(object.KindStatus, e.Self(), GuardStatusName, body), false); err != nil &&
		!errors.Is(err, store.ErrLimit) && !errors.Is(err, store.ErrSeqExhausted) && !errors.Is(err, ErrClockAhead) {
		_ = err
	}
}

// loadGuards rebuilds the hold at start; recoverGuards then rolls back
// what a restart left open.
func (e *Engine) loadGuards() error {
	raw, ok, err := e.db.Meta(coreIntentKey)
	if err != nil {
		return err
	}
	if ok && raw != "" {
		var intent CoreIntent
		if json.Unmarshal([]byte(raw), &intent) == nil && intent.Digest != "" {
			e.coreOpen = true
		}
	}
	return nil
}
