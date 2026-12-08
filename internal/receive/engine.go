// Package receive owns the signed-object pipeline of one mesh node. Its
// serialization covers membership decisions and the store mutations they
// authorize. Hosts should route mesh writes through the engine.
package receive

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

var (
	ErrNotMember  = errors.New("receive: not an active member")
	ErrClockAhead = errors.New("receive: clock-ahead")
	ErrLeft       = errors.New("receive: left")
	ErrProof      = errors.New("receive: invalid membership proof")
	ErrNameTaken  = errors.New("receive: name taken")
	ErrSponsorCap = errors.New("receive: sponsor limit")
	ErrSuspended  = errors.New("receive: revocation pending durable storage")
)

const (
	unreachablePrefix = "unreachable:"
	knownPrefix       = store.KnownMemberPrefix
	incarnationPrefix = "peer-incarnation:"
	exportEpochKey    = "export-generation"
	sincePrefix       = "since:"
	evictedPrefix     = "evicted:"
	regressedKey      = "state-regressed"
	resyncKey         = "resync-generation"
	unknownRefillKey  = store.UnknownRefillKey
	refillPending     = "pending"
	statusDrop        = 30 * 24 * time.Hour
	statusRefresh     = 15 * 24 * time.Hour
	expiryWait        = 10 * time.Minute
	evictionWait      = 24 * time.Hour
)

// Options supplies wall and elapsed clocks. The default elapsed clock is
// monotonic and is used for expiry witnesses and resync throttling.
type Options struct {
	Now     func() time.Time
	Elapsed func() time.Duration
	// RequestHold is the guard/self-update hold recovered by the host.
	RequestHold string
	// RefuseRequest, if set, is asked about every request that is about to
	// be committed (not a deletion). A non-empty answer refuses it as
	// `not-accepted` with that reason.
	RefuseRequest func(object.Object) string
	// Guard sets the lockout guard windows (defaults 60 s and 120 s).
	Guard GuardOptions
}

// Engine hosts the receiving, membership and local publishing rules for
// one store and key. The host owns the store's lifetime.
type Engine struct {
	db      *store.Store
	key     object.Signer
	now     func() time.Time
	elapsed func() time.Duration

	mu              sync.Mutex
	clock           *hlc.Clock
	mesh            string
	genesis         *object.Version
	view            *member.View
	claims          []member.Endorsement
	departures      map[string]member.Departure
	endorsements    map[string]cachedEndorsement
	exportEpoch     uint64
	known           map[string]string
	evidence        map[string]evidenceUsage
	unknownLeaves   evidenceUsage
	unknownTombs    evidenceUsage
	unknownRefill   string
	evictAt         map[string]time.Duration
	expires         map[string]time.Duration
	blockedLeaves   map[string]string
	unrecorded      map[string]object.Rank
	changed         chan struct{}
	fault           error
	departure       string
	regressed       uint64
	lastWall        time.Time
	lastMono        time.Duration
	resync          uint64
	lastResync      time.Duration
	throttled       bool
	ahead           bool
	incarnation     map[string]uint64
	policyDigest    string
	cachedPolicy    policy
	requestHold     string
	refuseRequest   func(object.Object) string
	onShrunk        func(name string, was int)
	refusalsChanged bool
	requestCutoff   int64
	revokedThrough  map[string]int64
	// requestsDirty says something that can change a request decision has
	// happened since the last complete scan. requestWake is the next time a
	// scan is due without any event (a budget window or a request expiry).
	requestsDirty bool
	requestWake   time.Time
	requestScans  uint64

	// Lockout guard (guard.go): the windows, the direct-channel check, the
	// monotonic clocks of open guards, whether a self-update intent is
	// open and when its candidate became ready.
	guardOpts   GuardOptions
	direct      func(string) bool
	explain     func(*store.Guard) string // see SetGuardExplainer
	guardClocks map[string]*guardClock
	coreOpen    bool
	coreReady   time.Duration
	// rollouts is the in-process state of this node's Rollout attempts
	// (rollout.go).
	rollouts map[string]*rolloutClock
	// acceptLeaver is, while a reachable leaver's listed Distribution is
	// evaluated, that leaver: acceptance evaluates its key.
	acceptLeaver string
	// penalized is the principal whose guard was rolled back last: its
	// requests wait behind other principals' (requests.go).
	penalized string

	// statusOwners says which of the node's own Status objects should
	// exist; statusKeep is what the last sweep kept, which cleanStatus
	// refreshes (status_owners.go).
	statusOwners statusOwners
	statusKeep   map[string]bool
}

type cachedEndorsement struct {
	claim     member.Endorsement
	expires   time.Time
	hasExpiry bool
}

type evidenceUsage struct {
	count int
	bytes int64
}

// Open recovers the pinned membership view and retries parked versions.
func Open(db *store.Store, key object.Signer, opt Options) (*Engine, error) {
	if key == nil || key.Fingerprint() != db.Self() {
		return nil, store.ErrWrongNode
	}
	if !validRequestHold(opt.RequestHold) {
		return nil, fmt.Errorf("receive: invalid request hold %q", opt.RequestHold)
	}
	if opt.Now == nil {
		opt.Now = time.Now
	}
	if opt.Elapsed == nil {
		start := time.Now()
		opt.Elapsed = func() time.Duration { return time.Since(start) }
	}
	e := &Engine{
		db: db, key: key, now: opt.Now, elapsed: opt.Elapsed, clock: hlc.New(opt.Now), requestHold: opt.RequestHold, refuseRequest: opt.RefuseRequest,
		expires: map[string]time.Duration{}, evictAt: map[string]time.Duration{}, unrecorded: map[string]object.Rank{},
		changed: make(chan struct{}), incarnation: map[string]uint64{}, requestsDirty: true, lastWall: opt.Now(), lastMono: opt.Elapsed(),
		guardOpts: opt.Guard, guardClocks: map[string]*guardClock{}, rollouts: map[string]*rolloutClock{},
	}
	e.registerStatusOwners()
	e.clock.Floor(db.HLCFloor())
	var err error
	if e.mesh, _, err = db.Meta(store.MetaMesh); err != nil {
		return nil, err
	}
	if e.departure, _, err = db.Meta(departureKey); err != nil {
		return nil, err
	}
	for key, dst := range map[string]*uint64{regressedKey: &e.regressed, resyncKey: &e.resync, exportEpochKey: &e.exportEpoch} {
		if *dst, err = readGeneration(db, key); err != nil {
			return nil, err
		}
	}
	if err := e.loadRequestState(); err != nil {
		return nil, err
	}
	if err := e.loadGuards(); err != nil {
		return nil, err
	}
	if e.unknownRefill, _, err = db.Meta(unknownRefillKey); err != nil {
		return nil, err
	}
	incarnations, err := db.MetaByPrefix(incarnationPrefix)
	if err != nil {
		return nil, err
	}
	for key, text := range incarnations {
		generation, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return nil, err
		}
		e.incarnation[key] = generation
	}
	if e.mesh != "" {
		d, _, err := db.Meta(store.MetaGenesis)
		if err != nil {
			return nil, err
		}
		e.genesis, err = db.Blob(d)
		if err != nil {
			return nil, err
		}
		if err := checkGenesis(e.mesh, e.genesis); err != nil {
			return nil, err
		}
	}
	if e.known, err = db.MetaByPrefix(knownPrefix); err != nil {
		return nil, err
	}
	if err := e.refresh(); err != nil {
		return nil, err
	}
	if err := e.Sweep(); err != nil {
		return nil, err
	}
	if e.mesh != "" {
		e.mu.Lock()
		err := e.recoverGuards()
		e.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	return e, nil
}

func readGeneration(db *store.Store, key string) (uint64, error) {
	text, ok, err := db.Meta(key)
	if err != nil || !ok {
		return 0, err
	}
	return strconv.ParseUint(text, 10, 64)
}

func (e *Engine) Self() string           { return e.key.Fingerprint() }
func (e *Engine) Elapsed() time.Duration { return e.elapsed() }
func (e *Engine) Now() time.Time         { return e.now() }
func (e *Engine) Store() *store.Store    { return e.db }

// WithStoreLocked runs fn while no engine operation reads or writes the
// store, for a multi-step store edit made behind the engine's back (a
// restored or replayed store) that must not be observed half done: the
// engine treats a store read that contradicts an earlier one as a store
// fault and stops. fn must not call the engine.
func (e *Engine) WithStoreLocked(fn func(*store.Store) error) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return fn(e.db)
}

// State is an immutable observation. Changed closes when the engine changes
// this observation or the available export data.
type State struct {
	Mesh           string
	Members        *member.View
	Changed        <-chan struct{}
	Departing      bool
	ClockAhead     bool
	StateRegressed uint64
	Resync         uint64
	Err            error
}

func (e *Engine) State() State {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state()
}

func (e *Engine) state() State {
	return State{Mesh: e.mesh, Members: e.view, Changed: e.changed,
		Departing: e.departure != "" || e.view.Left(e.Self()), ClockAhead: e.clockAhead(),
		StateRegressed: e.regressed, Resync: e.resync, Err: e.fault}
}

func (e *Engine) signal() {
	close(e.changed)
	e.changed = make(chan struct{})
}

func (e *Engine) clockAhead() bool {
	// Once stopped, a node resumes at the floor or after a reset.
	now := e.now()
	if e.ahead {
		e.ahead = hlc.TooFarAhead(e.clock.Last(), now, 0)
	} else {
		e.ahead = hlc.TooFarAhead(e.clock.Last(), now, 120*time.Second)
	}
	return e.ahead
}

// ResetClock journals a floor at the current wall time.
func (e *Engine) ResetClock() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	t := hlc.Time{Wall: e.now().UnixNano()}
	if err := e.db.SetHLCFloor(t); err != nil {
		return e.failed(err)
	}
	e.clock = hlc.New(e.now)
	e.clock.Floor(t)
	e.ahead = false
	e.signal()
	return nil
}

// markRequests schedules a request scan: membership, policy, committed
// state, a hold or the clock changed.
func (e *Engine) markRequests() { e.requestsDirty = true }

// dbCommit commits a mutation and schedules a request scan, since any
// durable change can affect a pending request.
func (e *Engine) dbCommit(m *store.Mutation) (*store.Result, error) {
	res, err := e.db.Commit(m)
	if err == nil {
		e.markRequests()
	}
	return res, err
}

func (e *Engine) failed(err error) error {
	if err != nil && !errors.Is(err, store.ErrLimit) && !errors.Is(err, store.ErrStale) && !errors.Is(err, store.ErrSeqExhausted) {
		e.fault = err
		e.signal()
	}
	return err
}

func (e *Engine) refresh() error {
	leaves, err := e.db.LeaveProofs()
	if err != nil {
		return e.failed(err)
	}
	departures := map[string]member.Departure{}
	blocked, err := e.db.MetaByPrefix(leaveBlockedPrefix)
	if err != nil {
		return e.failed(err)
	}
	clearedLeave := false
	for key, digest := range e.blockedLeaves {
		if digest != "" && blocked[key] == "" {
			clearedLeave = true
			break
		}
	}
	for _, row := range leaves {
		departure := member.Departure{Equivocated: row.Count == 2, Inventory: map[string]bool{}}
		if !departure.Equivocated {
			digests, err := e.db.LeaveDigests(row.Signer)
			if err != nil {
				return e.failed(err)
			}
			for _, d := range digests {
				departure.Inventory[d] = true
			}
		}
		departures[row.Signer] = departure
	}
	for key, digest := range blocked {
		if digest != "" {
			departures[key] = member.Departure{Equivocated: true}
		}
	}
	rows, err := e.db.Endorsements()
	if err != nil {
		return e.failed(err)
	}
	cache := make(map[string]cachedEndorsement, len(rows))
	claims := make([]member.Endorsement, 0, len(rows))
	var decisions []store.Expiry
	tracked := map[string]time.Duration{}
	now, elapsed := e.now(), e.elapsed()
	for _, row := range rows {
		if row.Tomb || row.Expired || (row.BelowWatermark && !departures[row.Signer].Inventory[row.Digest]) {
			continue
		}
		entry, ok := e.endorsements[row.Digest]
		if !ok {
			v, err := e.db.Blob(row.Digest)
			if err != nil {
				return e.failed(err)
			}
			body, err := v.EndorsementBody()
			if err != nil {
				return e.failed(err)
			}
			expiry, hasExpiry := body.ExpiresAt()
			entry = cachedEndorsement{member.Endorsement{Version: v, Body: *body}, expiry, hasExpiry}
		}
		if entry.hasExpiry && !now.Before(entry.expires) {
			first, seen := e.expires[row.Digest]
			if seen && elapsed-first >= expiryWait {
				decisions = append(decisions, store.Expiry{Endorsement: row.Digest, Decided: true})
				continue
			}
			if !seen {
				first = elapsed
			}
			tracked[row.Digest] = first
		}
		cache[row.Digest] = entry
		claims = append(claims, entry.claim)
	}
	if len(decisions) != 0 {
		if _, err := e.dbCommit(&store.Mutation{Expiries: decisions}); err != nil {
			return e.failed(err)
		}
	}
	e.expires = tracked
	view := member.Build(e.genesis, claims, departures)
	meta := map[string]string{}
	refill := clearedLeave
	refillUnknown := false
	if clearedLeave {
		if e.exportEpoch, err = readGeneration(e.db, exportEpochKey); err != nil {
			return e.failed(err)
		}
	}
	if e.view != nil {
		for _, key := range e.view.Keys() {
			if !view.Reachable(key) {
				e.evictAt[key] = elapsed + evictionWait
				meta[unreachablePrefix+key] = sincePrefix + strconv.FormatInt(now.UnixNano(), 10)
			}
		}
	}
	for _, key := range view.Keys() {
		delete(e.evictAt, key)
		if e.known[key] == "" {
			meta[knownPrefix+key] = "1"
			refillUnknown = e.unknownRefill == refillPending
		}
		if e.view == nil || !e.view.Reachable(key) {
			old, _, err := e.db.Meta(unreachablePrefix + key)
			if err != nil {
				return e.failed(err)
			}
			if old != "" && old != "0" {
				meta[unreachablePrefix+key] = ""
				// Pre-existing timestamps did not distinguish evicted
				// data. Give those signers one conservative refill.
				refill = refill || (e.known[key] != "" && !strings.HasPrefix(old, sincePrefix))
			}
		}
	}
	// Odd incarnations are active. Persist the transition so restarting
	// preserves a valid cursor and a crash cannot hide a membership change.
	transitions := map[string]uint64{}
	for key, generation := range e.incarnation {
		if generation%2 == 1 && !view.Active(key) {
			transitions[key] = generation + 1
		}
	}
	for _, key := range view.Keys() {
		if generation := e.incarnation[key]; view.Active(key) && generation%2 == 0 {
			transitions[key] = generation + 1
		}
	}
	for key, generation := range transitions {
		meta[incarnationPrefix+key] = strconv.FormatUint(generation, 10)
		if generation%2 == 0 {
			rev, err := e.db.Revision()
			if err != nil {
				return e.failed(err)
			}
			meta[requestRevokedPrefix+key] = strconv.FormatInt(rev, 10)
			e.revokedThrough[key] = rev
		}
	}
	if refillUnknown {
		refill = true
		meta[unknownRefillKey] = strconv.FormatUint(e.resync+1, 10)
	}
	if refill {
		meta[resyncKey] = strconv.FormatUint(e.resync+1, 10)
	}
	if len(meta) != 0 {
		if _, err := e.dbCommit(&store.Mutation{Meta: meta}); err != nil {
			return e.failed(err)
		}
		for _, key := range view.Keys() {
			e.known[key] = "1"
		}
	}
	if refill {
		e.resync++
	}
	if refillUnknown {
		e.unknownRefill = meta[unknownRefillKey]
	}
	for key, generation := range transitions {
		e.incarnation[key] = generation
	}
	if e.view == nil || membershipSignature(e.view) != membershipSignature(view) {
		e.markRequests()
	}
	e.view, e.claims, e.departures, e.endorsements = view, claims, departures, cache
	e.blockedLeaves = blocked
	e.evidence = map[string]evidenceUsage{}
	e.unknownTombs = evidenceUsage{}
	for _, row := range rows {
		if e.known[row.Signer] == "" && row.Tomb {
			e.unknownTombs.count++
			e.unknownTombs.bytes += row.Size
		} else if e.known[row.Signer] == "" {
			u := e.evidence[row.Signer]
			u.count++
			u.bytes += row.Size
			e.evidence[row.Signer] = u
		}
	}
	e.unknownLeaves = evidenceUsage{}
	for _, row := range leaves {
		if e.known[row.Signer] == "" {
			e.unknownLeaves.count += row.Count
			e.unknownLeaves.bytes += row.Bytes
		}
	}
	if refill || len(transitions) != 0 {
		e.signal()
	}
	return nil
}

func (e *Engine) belowWatermark(v *object.Version) (bool, error) {
	if r, ok := e.unrecorded[v.Key()]; ok && v.Rank().Compare(r) < 0 {
		return true, nil
	}
	w, err := e.db.EvictedRecord(v.Key(), v.Signer)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	h, err := hlc.Parse(w.HLC)
	if err != nil {
		return false, err
	}
	d, err := object.ParseDigest(w.Digest)
	if err != nil {
		return false, err
	}
	return v.Rank().Compare(object.Rank{Seq: w.Seq, HLC: h, Digest: d}) < 0, nil
}

func watermark(v *object.Version) store.Evicted {
	return store.Evicted{Key: v.Key(), Signer: v.Signer, Seq: v.Seq, HLC: v.HLC.String(), Digest: v.Digest.String()}
}

func manifest(kind, scope, name string, body any) object.Object {
	raw, _ := json.Marshal(body)
	return object.Object{APIVersion: object.GroupWarren, Kind: kind,
		Metadata: object.Metadata{Scope: scope, Name: name}, Body: raw}
}

func endorsement(signer string, body object.EndorsementBody) object.Object {
	return manifest(object.KindEndorsement, signer, object.EndorsementName(body.Subject, body.Claim), body)
}

func (e *Engine) sign(o object.Object, deleted bool, seq uint64, h hlc.Time, mesh string) (*object.Version, error) {
	if o.Metadata.Created.IsZero() {
		o.Metadata.Created = h
	}
	o.Metadata.UID = object.UID(o.Kind, o.Metadata.Scope, o.Metadata.Name, o.Metadata.Created)
	if deleted {
		o.Spec, o.Body, o.Metadata.Labels, o.Metadata.Owners = nil, nil, nil, nil
	}
	return object.Sign(e.key, object.Payload{Object: o, Seq: seq, HLC: h, Deleted: deleted, Mesh: mesh})
}

func (e *Engine) nextVersion(o object.Object, deleted bool, mesh string) (*object.Version, error) {
	seq, err := e.db.NextSeq()
	if err != nil {
		return nil, e.failed(err)
	}
	return e.sign(o, deleted, seq, e.clock.Now(), mesh)
}

func (e *Engine) canSign() error {
	switch {
	case e.fault != nil:
		return e.fault
	case e.departure != "" || e.view.Left(e.Self()):
		return ErrLeft
	case !e.view.Active(e.Self()):
		return ErrNotMember
	case e.clockAhead():
		return ErrClockAhead
	}
	return nil
}

// Publish signs a local version. Publishing and committing node-scoped
// state share the same mutation boundary. Leave and genesis have their own
// entry points because they use fixed sequence numbers.
func (e *Engine) Publish(o object.Object, deleted bool) (*object.Version, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return nil, err
	}
	if object.NodeScoped(o.Kind) && o.Metadata.Scope != e.Self() {
		return nil, fmt.Errorf("receive: use SubmitRequest for %s", o.Identity())
	}
	v, err := e.publish(o, deleted)
	if err == nil && e.refusalsChanged {
		err = e.afterReceive()
	}
	return v, err
}

func (e *Engine) publish(o object.Object, deleted bool) (*object.Version, error) {
	return e.publishAs(o, deleted, e.Self())
}

// SetShrunkNote sets what is told when a Status of this node had to be
// shrunk to be signed (see object.FitStatus).
func (e *Engine) SetShrunkNote(f func(name string, was int)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.onShrunk = f
}

// warrenStatus says whether o is a Status of Warren's own, by its name: the
// reserved prefixes are the names Warren builds itself (program, node,
// rollout, distribution, refused and the like; the lockout guard is
// node.lockout-guard, under node). A program's Status
// (x.<program>...) is never one, whoever signs it again, so it is published
// as written or refused, never rewritten.
func warrenStatus(o object.Object) bool {
	if o.Kind != object.KindStatus {
		return false
	}
	name, err := object.ParseStatusName(o.Metadata.Name)
	return err == nil && name.Warren()
}

func (e *Engine) publishAs(o object.Object, deleted bool, principal string) (*object.Version, error) {
	if !deleted && warrenStatus(o) {
		if fitted, was := object.FitStatus(o); was > 0 {
			o = fitted
			if e.onShrunk != nil {
				e.onShrunk(o.Metadata.Name, was)
			}
		}
	}
	if o.Kind == object.KindLeave || (e.genesis != nil && o.Identity().Key() == e.genesis.Key()) {
		return nil, fmt.Errorf("receive: reserved identity %s", o.Identity())
	}
	fresh := true
	committing := object.NodeScoped(o.Kind) && o.Metadata.Scope == e.Self()
	if committing {
		if err := object.UnknownFields(&o); err != nil && !deleted {
			return nil, err
		}
		o.Metadata.Annotations = object.UserAnnotations(o.Metadata.Annotations)
		o.Metadata.Owners = nil
	}
	if o.Kind == object.KindChild && !deleted {
		if err := e.checkChildLimit(o.Metadata.Name); err != nil {
			return nil, err
		}
	}
	var old *object.Version
	if current, err := e.db.Version(o.Identity().Key(), e.Self()); err == nil {
		if current.Tomb == deleted || deleted {
			old, err = e.db.Blob(current.Digest)
			if err != nil {
				return nil, e.failed(err)
			}
			if committing && !deleted {
				preserveEnabledEdit(&o, old.Object)
			}
			if o.Kind == object.KindRollout && !deleted && !old.Deleted {
				if err := checkRolloutChange(old.Object, o); err != nil {
					return nil, err
				}
			}
			o.Metadata.Created = old.Object.Metadata.Created
			fresh = false
			if !deleted && o.Kind == object.KindEndorsement {
				// Renewing an endorsement whose expiry was decided is a new
				// admission: a fresh created fences requests signed during
				// the lapse. A renewal inside the decision window keeps it.
				decided, err := e.db.ExpiryDecided(old.Digest.String())
				if err != nil {
					return nil, e.failed(err)
				}
				if decided {
					o.Metadata.Created = hlc.Time{}
				}
			}
		} else {
			o.Metadata.Created = hlc.Time{}
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, e.failed(err)
	} else {
		o.Metadata.Created = hlc.Time{}
	}
	if principal != e.Self() {
		if o.Metadata.Annotations == nil {
			o.Metadata.Annotations = map[string]string{}
		}
		o.Metadata.Annotations[object.AnnBy] = principal
	}
	v, err := e.nextVersion(o, deleted, e.mesh)
	if err != nil {
		return nil, err
	}
	m := &store.Mutation{}
	if fresh && v.Object.Kind == object.KindServiceName && !v.Deleted {
		md := v.Object.Metadata
		founder := endorsement(e.Self(), object.EndorsementBody{Subject: e.Self(), Claim: "ServiceName:" + md.UID})
		founder.Metadata.Owners = []object.Owner{{Kind: v.Object.Kind, Scope: md.Scope, Name: md.Name, UID: md.UID}}
		claim, err := e.nextVersion(founder, false, e.mesh)
		if err != nil {
			return nil, err
		}
		m.Versions = []store.Put{{Envelope: claim.Envelope}}
	}
	if v.Role() == object.RoleCommitted {
		before, _, err := e.db.Base(v.Key())
		if err != nil {
			return nil, e.failed(err)
		}
		m.Principal, m.Reason = principal, "publish"
		if before == "" {
			before = object.BaseNone
		}
		m.Changes = []store.Change{versionChange(RequestBase{Digest: before, Version: old}, v)}
	}
	if err := e.commit(v, m, true); err != nil {
		if v.Object.Kind == object.KindEndorsement && v.Deleted && errors.Is(err, store.ErrLimit) {
			return nil, e.suspend(v)
		}
		return nil, err
	}
	return v, nil
}

func (e *Engine) commit(v *object.Version, m *store.Mutation, merge bool) error {
	membershipEvidence := v.Object.Kind == object.KindEndorsement || v.Object.Kind == object.KindLeave
	firstUnknown := v.Object.Kind == object.KindEndorsement && !v.Deleted && v.Signer != e.Self() &&
		e.known[v.Signer] == "" && e.evictAt[v.Signer] == 0
	if firstUnknown {
		if m.Meta == nil {
			m.Meta = map[string]string{}
		}
		m.Meta[unreachablePrefix+v.Signer] = sincePrefix + strconv.FormatInt(e.now().UnixNano(), 10)
	}
	if merge {
		t := e.clock.Last()
		if t.Before(v.HLC) {
			t = v.HLC
		}
		if t != e.db.HLCFloor() {
			m.HLCFloor = &t
		}
	}
	put := store.Put{Envelope: v.Envelope}
	if !v.IsSecurity(e.Self()) {
		p, err := e.policy()
		if err != nil {
			return e.failed(err)
		}
		put.Reserve, err = e.accepted(p, v.Signer, object.GrantAll)
		if err != nil {
			return e.failed(err)
		}
	}
	if v.Object.Kind == object.KindStatus {
		if m.HLCFloor != nil || len(m.Meta) != 0 {
			if _, err := e.dbCommit(m); err != nil {
				return e.failed(err)
			}
		}
		if err := e.db.CommitStatus(&put, nil); err != nil {
			return e.failed(err)
		}
	} else {
		m.Versions = append(m.Versions, put)
		if _, err := e.dbCommit(m); err != nil {
			return e.failed(err)
		}
	}
	if m.HLCFloor != nil {
		e.clock.Floor(*m.HLCFloor)
	}
	if firstUnknown {
		e.evictAt[v.Signer] = e.elapsed() + evictionWait
	}
	if membershipEvidence || (v.Object.Kind == object.KindServiceName && len(m.Versions) > 1) {
		if err := e.refresh(); err != nil {
			return err
		}
	}
	if membershipEvidence || v.Object.Kind == object.KindServiceName || v.Object.Kind == object.KindNodePolicy ||
		(v.Signer == e.Self() && slices.Contains(pluginKinds, v.Object.Kind)) ||
		(v.Object.Kind == object.KindStatus && v.Object.Metadata.Name == "node.summary") {
		e.refusalsChanged = true
	}
	e.signal()
	return nil
}

func membershipSignature(v *member.View) string {
	var b strings.Builder
	for _, key := range v.Keys() {
		b.WriteString(key)
		if v.Active(key) {
			b.WriteByte('+')
		}
		b.WriteByte(' ')
	}
	return b.String()
}
