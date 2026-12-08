package receive

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// Secrets. The engine decides two things: which
// active members a Secret's `nodes` select (for its creator, who seals the
// data key to them), and which Secret version each Program's `secrets` entry
// gets on this node (the delivery gate). It never sees a plaintext: opening
// and decrypting is the host's, with the node key.

// SecretSpec is the part of a Secret's spec the engine and its host read.
type SecretSpec struct {
	Nodes      selector.NodeSelectors `json:"nodes"`
	Programs   []string               `json:"programs,omitempty"`
	Epoch      string                 `json:"epoch"`
	Recipients []SecretRecipient      `json:"recipients"`
	Data       map[string]string      `json:"data,omitempty"`
}

// SecretRecipient is one node the data key is sealed to.
type SecretRecipient struct {
	Key    string `json:"key"`
	Sealed string `json:"sealed"`
}

// ParseSecret decodes a Secret version's spec.
func ParseSecret(v *object.Version) (*SecretSpec, error) {
	if v == nil || v.Deleted || v.Object.Kind != object.KindSecret {
		return nil, errors.New("receive: not a live Secret")
	}
	var s SecretSpec
	if err := json.Unmarshal(v.Object.Spec, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// Sealed is the data key sealed to key, or "".
func (s *SecretSpec) Sealed(key string) string {
	for _, r := range s.Recipients {
		if r.Key == key {
			return r.Sealed
		}
	}
	return ""
}

// SecretEntry is one entry of a committed Program's `secrets`: the Secret
// `Name` created by `From`.
type SecretEntry struct {
	Program string
	Name    string
	From    string
	// Refused marks an entry this node will not deliver at all (the host
	// refuses it). The gate is not asked, but an existing delivery record
	// survives: it lasts until the entry or Program goes.
	Refused bool
}

// Delivery states.
const (
	// SecretDelivered: the current version passes the gate.
	SecretDelivered = "delivered"
	// SecretKept: the creator lost membership or acceptance; the Program
	// keeps the epoch it received.
	SecretKept = "kept"
	// SecretUnavailable: nothing to deliver.
	SecretUnavailable = "unavailable"
)

// SecretDelivery is the gate's answer for one entry. Version is the signed
// Secret version to deliver (delivered or kept), else nil.
type SecretDelivery struct {
	SecretEntry
	State   string
	Reason  string
	Version *object.Version
}

const secretDeliveryPrefix = "secret-delivery:"

// deliveryRecord is what this node keeps of a delivery: the creator and the
// digest of the version, whose blob is retained so that a revoked creator's
// versions can be evicted without taking the delivery with them.
type deliveryRecord struct {
	from, digest string
}

func parseDeliveryRecord(s string) (deliveryRecord, bool) {
	from, digest, ok := strings.Cut(s, " ")
	return deliveryRecord{from, digest}, ok && from != "" && digest != ""
}

func (r deliveryRecord) String() string { return r.from + " " + r.digest }

// deliveryKey is the record's key under secretDeliveryPrefix (MetaByPrefix
// returns keys without the prefix; Mutation.Meta takes them with it).
func deliveryKey(e SecretEntry) string { return e.Program + "/" + e.Name }

// secretFacts are a node's facts for a selector inside a creator's
// mesh-scoped object: `by: self` names the creator.
func (e *Engine) secretFacts(p policy, creator, key string) (nodeFacts, error) {
	f := nodeFacts{engine: e, policy: p, key: key, self: creator, err: new(error)}
	var err error
	f.platform, err = e.nodePlatform(key)
	return f, err
}

// selectsLocked reports whether the creator's restricted node selectors
// pick key, an active member.
func (e *Engine) selectsLocked(p policy, sels selector.NodeSelectors, creator, key string) (bool, error) {
	if !e.view.Active(key) {
		return false, nil
	}
	f, err := e.secretFacts(p, creator, key)
	if err != nil {
		return false, err
	}
	ok := sels.MatchesIn(selector.Restricted|selector.MeshScoped, f)
	return ok, *f.err
}

// SecretSelects lists the active members this node's selectors pick, with
// this node's own claims and endorsements standing for `by: self`. It is
// what the creator seals to.
func (e *Engine) SecretSelects(sels selector.NodeSelectors) ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return nil, e.fault
	}
	if err := sels.ValidateIn(selector.Restricted | selector.MeshScoped); err != nil {
		return nil, err
	}
	p, err := e.policy()
	if err != nil {
		return nil, e.failed(err)
	}
	var out []string
	for _, key := range e.view.Keys() {
		ok, err := e.selectsLocked(p, sels, e.Self(), key)
		if err != nil {
			return nil, e.failed(err)
		}
		if ok {
			out = append(out, key)
		}
	}
	return out, nil
}

// PublishSecret signs a new version of this node's Secret name. fill gets
// the uid the version will carry (fixed before signing, since the values and
// sealed keys are bound to it) and the current live version, if any, and
// returns the object to sign.
func (e *Engine) PublishSecret(name string, fill func(uid string, prev *object.Version) (object.Object, error)) (*object.Version, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.canSign(); err != nil {
		return nil, err
	}
	id := object.Identity{Kind: object.KindSecret, Scope: e.Self(), Name: name}
	var prev *object.Version
	var created hlc.Time
	row, err := e.db.Version(id.Key(), e.Self())
	switch {
	case err == nil && !row.Tomb:
		if prev, err = e.db.Blob(row.Digest); err != nil {
			return nil, e.failed(err)
		}
		created = prev.Object.Metadata.Created
	case err != nil && !errors.Is(err, store.ErrNotFound):
		return nil, e.failed(err)
	}
	if created.IsZero() {
		created = e.clock.Now()
	}
	uid := object.UID(id.Kind, id.Scope, id.Name, created)
	o, err := fill(uid, prev)
	if err != nil {
		return nil, err
	}
	o.APIVersion, o.Kind = object.GroupWarren, object.KindSecret
	o.Metadata.Scope, o.Metadata.Name, o.Metadata.Created, o.Metadata.Owners = id.Scope, id.Name, created, nil
	v, err := e.nextVersion(o, false, e.mesh)
	if err != nil {
		return nil, err
	}
	if v.Object.Metadata.UID != uid {
		return nil, fmt.Errorf("receive: Secret uid changed while signing")
	}
	if err := e.commit(v, &store.Mutation{}, true); err != nil {
		return nil, err
	}
	return v, nil
}

// creatorAccepted is the gate's view of a Secret's creator: this node
// itself, an active member the committed NodePolicy accepts for Secret, or
// a reachable leaver that listed exactly this version in its Leave and that
// a rule still lets in.
func (e *Engine) creatorAccepted(p policy, from string, row *store.Stored) (bool, string, error) {
	switch {
	case from == e.Self():
		return true, "", nil
	case e.view.Active(from):
		ok, err := e.accepted(p, from, object.KindSecret)
		if !ok {
			return false, "the committed NodePolicy does not accept Secrets from the creator", err
		}
		return true, "", err
	case e.view.Left(from) && e.view.Reachable(from) && row != nil && e.view.Listed(from, row.Digest):
		for _, r := range p.rules {
			if !slices.Contains(r.kinds, object.GrantAll) && !slices.Contains(r.kinds, object.KindSecret) {
				continue
			}
			ok, err := e.matchesAccess(p, r, from)
			if ok || err != nil {
				return ok, "", err
			}
		}
		return false, "the committed NodePolicy does not accept Secrets from the creator", nil
	}
	return false, "the creator is not an active member", nil
}

// gate decides one entry: deliver the creator's current version, stop
// delivering (stop true), or, when the creator cannot be followed any more,
// keep what was delivered (both nil and false).
func (e *Engine) gate(p policy, en SecretEntry) (v *object.Version, stop bool, reason string, err error) {
	// The Program must be the creator's own deployment: its committed
	// version was requested by the creator (warren/by), or the creator is
	// this node and applied it locally. Another principal that may deploy
	// Programs here cannot name someone else's Secret into its program.
	principal, err := e.programPrincipal(en.Program)
	if err != nil {
		return nil, false, "", err
	}
	if principal != en.From {
		return nil, true, "the Program was not deployed by the Secret's creator", nil
	}
	id := object.Identity{Kind: object.KindSecret, Scope: en.From, Name: en.Name}
	row, err := e.db.Version(id.Key(), en.From)
	if errors.Is(err, store.ErrNotFound) {
		row, err = nil, nil
	}
	if err != nil {
		return nil, false, "", err
	}
	ok, why, err := e.creatorAccepted(p, en.From, row)
	if err != nil || !ok {
		return nil, false, why, err
	}
	if row == nil {
		return nil, false, "no such Secret", nil
	}
	if row.Tomb {
		return nil, true, "the Secret was deleted", nil
	}
	v, err = e.db.Blob(row.Digest)
	if err != nil {
		return nil, false, "", err
	}
	if v.Mesh != e.mesh || !e.view.Allows(v) {
		return nil, true, "the version is not valid here", nil
	}
	if object.UnknownFields(&v.Object) != nil {
		// A newer creator's version this node cannot read: keep what was
		// delivered rather than guess.
		return nil, false, "the current version has fields this node does not know", nil
	}
	spec, err := ParseSecret(v)
	if err != nil {
		return nil, true, "the version does not parse", nil
	}
	selected, err := e.selectsLocked(p, spec.Nodes, en.From, e.Self())
	if err != nil {
		return nil, false, "", err
	}
	switch {
	case !selected:
		return nil, true, "the Secret does not select this node", nil
	case !slices.Contains(spec.Programs, en.Program):
		return nil, true, "the Secret does not list this program", nil
	case spec.Sealed(e.Self()) == "":
		return nil, true, "not sealed to this node yet", nil
	}
	return v, false, "", nil
}

// SecretDeliveries runs the delivery gate for the entries of every committed
// Program and records the outcome: a delivered version is retained and
// recorded per (program, entry), a stopped delivery forgets its record, and
// a record whose creator can no longer be followed is kept. Records of
// entries that are gone are dropped. It returns one answer per entry.
func (e *Engine) SecretDeliveries(entries []SecretEntry) ([]SecretDelivery, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fault != nil {
		return nil, e.fault
	}
	if e.mesh == "" {
		return nil, nil
	}
	records, err := e.db.MetaByPrefix(secretDeliveryPrefix)
	if err != nil {
		return nil, e.failed(err)
	}
	p, err := e.policy()
	if err != nil {
		return nil, e.failed(err)
	}
	m := &store.Mutation{Meta: map[string]string{}}
	drop := func(k string, rec deliveryRecord, ok bool) {
		m.Meta[secretDeliveryPrefix+k] = ""
		if ok {
			m.Release = append(m.Release, rec.digest)
		}
	}
	out := make([]SecretDelivery, 0, len(entries))
	wanted := map[string]bool{}
	active := e.departure == "" && e.view.Active(e.Self())
	for _, en := range entries {
		k := deliveryKey(en)
		wanted[k] = true
		rec, has := parseDeliveryRecord(records[k])
		if has && rec.from != en.From {
			drop(k, rec, true)
			has = false
		}
		d := SecretDelivery{SecretEntry: en, State: SecretUnavailable}
		var v *object.Version
		var stop bool
		if en.Refused {
			// Keep the record, deliver nothing.
			if has {
				void, _, err := e.creatorVoid(rec.from)
				if err != nil {
					return nil, e.failed(err)
				}
				if void {
					drop(k, rec, true)
				}
			}
			out = append(out, d)
			continue
		}
		if active {
			v, stop, d.Reason, err = e.gate(p, en)
			if err != nil {
				return nil, e.failed(err)
			}
		} else {
			d.Reason = "this node is not an active member"
		}
		switch {
		case v != nil:
			d.State, d.Version = SecretDelivered, v
			if !has || rec.digest != v.Digest.String() {
				m.Meta[secretDeliveryPrefix+k] = deliveryRecord{en.From, v.Digest.String()}.String()
				m.Retain = append(m.Retain, v.Digest.String())
				if has {
					m.Release = append(m.Release, rec.digest)
				}
			}
		case stop:
			if has {
				drop(k, rec, true)
			}
		case has:
			void, paused, err := e.creatorVoid(rec.from)
			if err != nil {
				return nil, e.failed(err)
			}
			if void {
				// An equivocating creator's versions are void, the
				// kept epoch included.
				drop(k, rec, true)
				d.Reason = "the creator equivocated"
				break
			}
			if paused {
				// A Leave that could not be stored yet: nothing is
				// delivered meanwhile, the record stays.
				d.Reason = "the creator's Leave is pending"
				break
			}
			kept, err := e.db.Blob(rec.digest)
			if err != nil {
				return nil, e.failed(err)
			}
			d.State, d.Version = SecretKept, kept
		}
		out = append(out, d)
	}
	for k, s := range records {
		if !wanted[k] {
			rec, ok := parseDeliveryRecord(s)
			drop(k, rec, ok)
		}
	}
	if len(m.Meta) > 0 {
		if _, err := e.dbCommit(m); err != nil {
			return nil, e.failed(err)
		}
		e.signal()
	}
	return out, nil
}

// creatorVoid reports whether a creator provably equivocated (two distinct
// Leaves stored), and whether a Leave of it is merely blocked (treated as an
// equivocation fail-closed until it can be stored), which only pauses.
func (e *Engine) creatorVoid(key string) (void, paused bool, err error) {
	if _, err := e.db.Equivocation(key); err == nil {
		return true, false, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return false, false, err
	}
	return false, e.blockedLeaves[key] != "", nil
}

// dropSecretDeliveries adds to m the removal of every delivery record of a
// Secret created by key (`warren delete --by <key>`).
func (e *Engine) dropSecretDeliveries(m *store.Mutation, key string) error {
	records, err := e.db.MetaByPrefix(secretDeliveryPrefix)
	if err != nil {
		return err
	}
	for k, s := range records {
		if rec, ok := parseDeliveryRecord(s); ok && rec.from == key {
			if m.Meta == nil {
				m.Meta = map[string]string{}
			}
			m.Meta[secretDeliveryPrefix+k] = ""
			m.Release = append(m.Release, rec.digest)
		}
	}
	return nil
}

// programPrincipal is the deployment principal of a committed Program:
// its warren/by, or this node for one applied here. "" when there is no
// live committed Program of that name.
func (e *Engine) programPrincipal(name string) (string, error) {
	id := object.Identity{Kind: object.KindProgram, Scope: e.Self(), Name: name}
	row, err := e.db.Committed(id.Key())
	if errors.Is(err, store.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	v, err := e.db.Blob(row.Digest)
	if err != nil || v.Deleted {
		return "", err
	}
	if by := v.Object.Metadata.Annotations[object.AnnBy]; by != "" {
		return by, nil
	}
	return e.Self(), nil
}
