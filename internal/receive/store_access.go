package receive

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/store"
)

var ErrStoreAccess = errors.New("store access is not granted")

// StoreRole identifies the committed grant behind one program's store.sock.
type StoreRole struct {
	Name, UID, Program string
}

type storeAccess struct {
	Program         string
	Read, Write     []string
	Apply, Children bool
	Keys            bool
	Secrets         bool
}

// StoreMode is what a store call does. A node that is leaving still serves
// reads from its own view; every write is refused, and so is a read of
// Secret values.
type StoreMode int

const (
	StoreRead StoreMode = iota
	StoreWrite
	// StoreSecretRead is a read that returns Secret values.
	StoreSecretRead
)

// ErrNoKey is a derivation asked of an engine whose key cannot derive.
var ErrNoKey = errors.New("no node key is loaded")

// deriver is what a signing key offers to make program keys; *nodekey.Key
// does.
type deriver interface {
	Derive(mesh, program, purpose string) []byte
}

func (e *Engine) storeGrant(role StoreRole, mode StoreMode) (storeAccess, error) {
	var grant storeAccess
	if e.fault != nil {
		return grant, e.fault
	}
	// A departure comes first: PrepareLeave stores this node's own Leave at
	// once, so the view already counts it as left, yet its programs must
	// keep their reads until the wipe (they run the link that carries the
	// Leave out).
	if e.departure != "" {
		if mode != StoreRead {
			return grant, ErrStoreAccess
		}
	} else if !e.view.Active(e.Self()) {
		return grant, ErrStoreAccess
	}
	v, err := e.committedVersion(object.KindStoreAccess, role.Name)
	if err != nil {
		return grant, err
	}
	if v == nil || v.Object.Metadata.UID != role.UID || object.UnknownFields(&v.Object) != nil {
		return grant, ErrStoreAccess
	}
	if err := json.Unmarshal(v.Object.Spec, &grant); err != nil {
		return grant, err
	}
	if grant.Program != role.Program {
		return grant, ErrStoreAccess
	}
	for _, kind := range []string{object.KindProgram, object.KindExternalProgram} {
		v, err := e.committedVersion(kind, role.Program)
		if err != nil {
			return grant, err
		}
		if v != nil {
			return grant, nil
		}
	}
	return grant, ErrStoreAccess
}

func (e *Engine) committedVersion(kind, name string) (*object.Version, error) {
	id := object.Identity{Kind: kind, Name: name, Scope: e.Self()}
	row, err := e.db.Committed(id.Key())
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	v, err := e.db.Blob(row.Digest)
	if err == nil && v.Deleted {
		return nil, nil
	}
	return v, err
}

// StoreView is the current view of live objects for this role. The signal
// is obtained in the same critical section, so watches cannot miss a change.
// A non-empty names keeps only objects with one of those exact names.
func (e *Engine) StoreView(role StoreRole, kind, scope string, names []string) ([]*object.Version, <-chan struct{}, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	grant, err := e.storeGrant(role, StoreRead)
	if err != nil {
		return nil, nil, err
	}
	var out []*object.Version
	kinds := slices.Clone(grant.Read)
	slices.Sort(kinds)
	for _, k := range slices.Compact(kinds) {
		if kind != "" && kind != k {
			continue
		}
		rows, err := e.db.ByKind(k)
		if err != nil {
			return nil, nil, err
		}
		for _, row := range rows {
			if row.Tomb || (scope != "" && scope != row.Signer) ||
				(object.NodeScoped(k) && row.Signer != e.Self()) {
				continue
			}
			v, err := e.db.Blob(row.Digest)
			if err != nil {
				return nil, nil, err
			}
			if len(names) > 0 && !slices.Contains(names, v.Object.Metadata.Name) {
				continue
			}
			visible, err := e.visibleStoreObject(v)
			if err != nil {
				return nil, nil, err
			}
			if visible {
				out = append(out, v)
			}
		}
	}
	return out, e.changed, nil
}

func (e *Engine) visibleStoreObject(v *object.Version) (bool, error) {
	switch v.Role() {
	case object.RoleCommitted:
		current, err := e.committedVersion(v.Object.Kind, v.Object.Metadata.Name)
		return err == nil && current != nil && v.Digest == current.Digest, err
	case object.RoleWish:
		return e.view.Allows(v) && object.UnknownFields(&v.Object) == nil, nil
	case object.RoleFact:
		if v.Object.Kind == object.KindLeave {
			return e.view.Reachable(v.Signer) && !e.departures[v.Signer].Equivocated, nil
		}
		if !e.view.Allows(v) {
			return false, nil
		}
		if v.Object.Kind == object.KindEndorsement {
			body, err := v.EndorsementBody()
			if err != nil {
				return false, err
			}
			if decided, err := e.db.ExpiryDecided(v.Digest.String()); decided || err != nil {
				return false, err
			}
			if uid, ok := strings.CutPrefix(body.Claim, "ServiceName:"); ok {
				owner, err := e.serviceNameClaim(v.Signer, uid)
				return owner.UID != "" && slices.Contains(v.Object.Metadata.Owners, owner), err
			}
		}
		return true, nil
	}
	return false, nil
}

// StoreCanApply checks the permission separately from distribution apply,
// whose implementation is supplied by the bundle reconciler. The caller says
// whether it writes (apply, artifact upload) or reads (artifact download).
func (e *Engine) StoreCanApply(role StoreRole, mode StoreMode) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	grant, err := e.storeGrant(role, mode)
	if err == nil && !grant.Apply {
		err = ErrStoreAccess
	}
	return err
}

func (e *Engine) StorePublish(role StoreRole, o object.Object, deleted bool) (*object.Version, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	grant, err := e.storeGrant(role, StoreWrite)
	if err != nil {
		return nil, err
	}
	if o.Metadata.Scope != e.Self() {
		return nil, ErrStoreAccess
	}
	switch o.Kind {
	case object.KindStatus:
		name, err := object.ParseStatusName(o.Metadata.Name)
		if err != nil || deleted || name.Program != role.Program || !slices.Contains(grant.Write, object.KindStatus) {
			return nil, ErrStoreAccess
		}
	case object.KindChild:
		if !grant.Children {
			return nil, ErrStoreAccess
		}
		current, err := e.committedVersion(object.KindChild, o.Metadata.Name)
		if err != nil {
			return nil, err
		}
		// A program only changes the Children it made itself: those made
		// by an operator or another program are not its to rewrite.
		if current != nil && current.Object.Metadata.Annotations[object.AnnBy] != "local:"+role.Program {
			return nil, ErrStoreAccess
		}
		if deleted && current == nil {
			return nil, store.ErrNotFound
		}
	default:
		return nil, ErrStoreAccess
	}
	if err := e.canSign(); err != nil {
		return nil, err
	}
	return e.publishAs(o, deleted, "local:"+role.Program)
}

// StoreSelf is what a program may know about the node behind its socket.
type StoreSelf struct {
	Mesh    string `json:"mesh"`
	Node    string `json:"node"`
	Program string `json:"program"`
	State   string `json:"state"` // active or leaving
}

// StoreSelf answers for any committed role, while active or leaving.
func (e *Engine) StoreSelf(role StoreRole) (StoreSelf, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, err := e.storeGrant(role, StoreRead); err != nil {
		return StoreSelf{}, err
	}
	state := "active"
	if e.departure != "" {
		state = "leaving"
	}
	return StoreSelf{Mesh: e.mesh, Node: e.Self(), Program: role.Program, State: state}, nil
}

// StoreDerive is a key for the role's program and a purpose, from the node
// key. It needs a role with keys: true. The program is the one behind the
// socket, never a request value. The caller zeroes the result.
func (e *Engine) StoreDerive(role StoreRole, purpose string) ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	grant, err := e.storeGrant(role, StoreRead)
	if err != nil {
		return nil, err
	}
	if !grant.Keys {
		return nil, ErrStoreAccess
	}
	d, ok := e.key.(deriver)
	if !ok {
		return nil, ErrNoKey
	}
	return d.Derive(e.mesh, role.Program, purpose), nil
}
