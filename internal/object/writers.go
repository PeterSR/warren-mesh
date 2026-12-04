package object

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Role is what a version is, given who signed it and whose scope it is in.
type Role int

const (
	// RoleCommitted: a node-scoped object signed by its own target. The
	// node's actual state.
	RoleCommitted Role = iota + 1
	// RoleRequest: a node-scoped object signed by anyone else. A proposal
	// the target may commit.
	RoleRequest
	// RoleWish: a mesh-scoped wish; the creator is the only writer.
	RoleWish
	// RoleFact: an Endorsement, Leave or Status; the author is the only
	// writer.
	RoleFact
)

func (r Role) String() string {
	switch r {
	case RoleCommitted:
		return "committed"
	case RoleRequest:
		return "request"
	case RoleWish:
		return "wish"
	case RoleFact:
		return "fact"
	}
	return "invalid"
}

// Classify is the writer table. Node-scoped kinds may be written by
// anyone (the target commits, others request; membership and policy decide
// whether a request is heard). Every other kind has exactly one writer, the
// key in its scope. Whether the signer is an active member is not decided
// here.
func Classify(kind, scope, signer string) (Role, error) {
	def, ok := kinds[kind]
	if !ok {
		return 0, ErrUnknownKind
	}
	switch def.scope {
	case ScopeNode:
		if signer == scope {
			return RoleCommitted, nil
		}
		return RoleRequest, nil
	case ScopeCreator:
		if signer != scope {
			return 0, invalidf("%s is written only by its creator %s", kind, scope)
		}
		return RoleWish, nil
	default:
		if signer != scope {
			return 0, invalidf("%s is written only by its author %s", kind, scope)
		}
		return RoleFact, nil
	}
}

// Role classifies the version. A parsed Version always has a valid role.
func (v *Version) Role() Role {
	r, _ := Classify(v.Object.Kind, v.Object.Metadata.Scope, v.Signer)
	return r
}

// NodeScoped reports whether kind is committed per node.
func NodeScoped(kind string) bool {
	def, ok := kinds[kind]
	return ok && def.scope == ScopeNode
}

// IsFact reports whether kind carries a body rather than a spec.
func IsFact(kind string) bool {
	def, ok := kinds[kind]
	return ok && def.fact
}

// Known reports whether kind is a kind of this binary.
func Known(kind string) bool { _, ok := kinds[kind]; return ok }

// Group returns the apiVersion of kind; ok is false for an unknown kind.
func Group(kind string) (string, bool) {
	def, ok := kinds[kind]
	if !ok {
		return "", false
	}
	return def.group, true
}

// Kinds lists every known kind.
func Kinds() []string {
	out := make([]string, 0, len(kinds))
	for k := range kinds {
		out = append(out, k)
	}
	return out
}

// IsReservedProgram reports whether name is Warren's own Program, which only
// the node itself (or a `core:` preset) may change.
func IsReservedProgram(kind, name string) bool {
	return kind == KindProgram && name == WarrenProgram
}

// IsSecurity reports whether the version is security content that may use the
// store's reserve: membership and name Endorsements, Endorsement
// tombstones (revocations), Leaves, and anything the node signed itself.
func (v *Version) IsSecurity(self string) bool {
	if v.Signer == self {
		return true
	}
	switch v.Object.Kind {
	case KindLeave:
		return true
	case KindEndorsement:
		if v.Deleted {
			return true
		}
		if b, err := v.EndorsementBody(); err == nil {
			return b.Claim == "member" || b.Claim == "name"
		}
	}
	return false
}

// RequestBase returns the `warren/base` of a request: the digest of the
// target's committed version, or none=true.
func (v *Version) RequestBase() (base Digest, none bool, err error) {
	s, ok := v.Object.Metadata.Annotations[AnnBase]
	if !ok {
		return base, false, fmt.Errorf("request has no %s", AnnBase)
	}
	if s == BaseNone {
		return base, true, nil
	}
	base, err = ParseDigest(s)
	return base, false, err
}

// CheckRequestShape checks the shape rules of 1.2 for a request: it carries
// `warren/base`, may carry only `warren/base` and `warren/guard` in the
// reserved prefix, and never `metadata.owners`. A failure is a `not-accepted`
// outcome at the target, not an invalid version, which is why Parse does not
// run it. It is an error to call it on a version that is not a request.
func CheckRequestShape(v *Version) error {
	if v.Role() != RoleRequest {
		return fmt.Errorf("object: %s is not a request", v.Key())
	}
	m := v.Object.Metadata
	var wire struct {
		Object struct {
			Metadata struct{ Owners json.RawMessage }
		}
	}
	// The decoded slice cannot distinguish null from a missing field.
	if len(v.PayloadBytes) != 0 {
		if err := json.Unmarshal(v.PayloadBytes, &wire); err != nil {
			return err
		}
	}
	if m.Owners != nil || len(wire.Object.Metadata.Owners) != 0 {
		return fmt.Errorf("request carries metadata.owners")
	}
	for k := range m.Annotations {
		if strings.HasPrefix(k, AnnPrefix) && k != AnnBase && k != AnnGuard {
			return fmt.Errorf("request carries reserved annotation %q", k)
		}
	}
	if _, _, err := v.RequestBase(); err != nil {
		return err
	}
	return nil
}
