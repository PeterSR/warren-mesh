package object

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/internal/hlc"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// API groups.
const (
	GroupWarren = "warren/v1"
	GroupPlugin = "plugin.warren/v1"
)

// Kinds.
const (
	KindProgram         = "Program"
	KindExternalProgram = "ExternalProgram"
	KindService         = "Service"
	KindChild           = "Child"
	KindLink            = "Link"
	KindAdmission       = "Admission"
	KindSupervisor      = "Supervisor"
	KindStoreAccess     = "StoreAccess"
	KindNodePolicy      = "NodePolicy"
	KindNode            = "Node"
	KindDistribution    = "Distribution"
	KindRollout         = "Rollout"
	KindSecret          = "Secret"
	KindServiceName     = "ServiceName"
	KindEndorsement     = "Endorsement"
	KindLeave           = "Leave"
	KindStatus          = "Status"
)

// Scope classes: whose key an object's scope is.
type ScopeClass int

const (
	// ScopeNode objects belong to the node they run on (the target).
	ScopeNode ScopeClass = iota + 1
	// ScopeCreator objects belong to their creator, the only writer.
	ScopeCreator
	// ScopeAuthor objects are facts belonging to their author.
	ScopeAuthor
)

// Reserved annotation keys in the `warren/` prefix.
const (
	AnnPrefix  = "warren/"
	AnnBase    = "warren/base"
	AnnGuard   = "warren/guard"
	AnnBy      = "warren/by"
	AnnRequest = "warren/request"
	AnnBundle  = "warren/bundle"
	AnnOrphan  = "warren/orphan"
)

// UserAnnotations returns a copy of a without the reserved `warren/` keys,
// never nil, with room for the keys a signer adds.
func UserAnnotations(a map[string]string) map[string]string {
	out := make(map[string]string, len(a)+2)
	for k, v := range a {
		if !strings.HasPrefix(k, AnnPrefix) {
			out[k] = v
		}
	}
	return out
}

// BaseNone is the `warren/base` value of a request for an identity the
// target has never committed.
const BaseNone = "none"

// Object is a manifest: the shape of every stored or sent thing.
type Object struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Metadata   Metadata        `json:"metadata"`
	Spec       json.RawMessage `json:"spec,omitempty"` // wishes
	Body       json.RawMessage `json:"body,omitempty"` // facts

	// ctx is the selector position of the object while it is validated: zero
	// for a node-scoped object, selector.MeshScoped inside a Distribution.
	ctx selector.Context
}

// Metadata is an object's identity and bookkeeping. A tombstone keeps only
// Name, Scope, Created, UID and Annotations.
type Metadata struct {
	Name        string            `json:"name"`
	Scope       string            `json:"scope"`
	Created     hlc.Time          `json:"created"`
	UID         string            `json:"uid"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
	Owners      []Owner           `json:"owners,omitempty"`
}

// Owner is a reference from an object to what owns it.
type Owner struct {
	Kind  string `json:"kind"`
	Scope string `json:"scope"`
	Name  string `json:"name"`
	UID   string `json:"uid"`
}

// Identity names an object independent of its versions: (kind, scope, name).
type Identity struct {
	Kind, Scope, Name string
}

// Key is the identity's text form `Kind/scope/name`, used as the storage key.
func (id Identity) Key() string { return id.Kind + "/" + id.Scope + "/" + id.Name }

func (id Identity) String() string { return id.Key() }

// ParseKey is the reverse of Key.
func ParseKey(k string) (Identity, error) {
	parts := strings.Split(k, "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Identity{}, invalidf("identity key %q", k)
	}
	return Identity{parts[0], parts[1], parts[2]}, nil
}

// Identity returns the object's identity.
func (o *Object) Identity() Identity {
	return Identity{o.Kind, o.Metadata.Scope, o.Metadata.Name}
}

// Digest is the sha256 of a version's signed payload bytes. It names one
// exact version everywhere.
type Digest [32]byte

// DigestOf hashes payload bytes.
func DigestOf(payload []byte) Digest { return sha256.Sum256(payload) }

const digestPrefix = "sha256:"

// String is `sha256:<lowercase hex>`.
func (d Digest) String() string { return digestPrefix + hex.EncodeToString(d[:]) }

// IsZero reports whether d is the zero digest.
func (d Digest) IsZero() bool { return d == Digest{} }

// ParseDigest reads the String form (lowercase hex only).
func ParseDigest(s string) (Digest, error) {
	var d Digest
	h, ok := strings.CutPrefix(s, digestPrefix)
	if !ok || len(h) != 64 || h != strings.ToLower(h) {
		return d, fmt.Errorf("%w: bad digest %q", ErrInvalid, s)
	}
	b, err := hex.DecodeString(h)
	if err != nil {
		return d, fmt.Errorf("%w: bad digest %q", ErrInvalid, s)
	}
	copy(d[:], b)
	return d, nil
}

// MarshalText implements encoding.TextMarshaler.
func (d Digest) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (d *Digest) UnmarshalText(b []byte) error {
	p, err := ParseDigest(string(b))
	if err != nil {
		return err
	}
	*d = p
	return nil
}

// UID derives an object's uid: lowercase base32 (no padding) of the first 20
// bytes of sha256("warren-uid-v1" 0x00 kind 0x1f scope 0x1f name 0x1f
// created), with created in its fixed-width text form. Every receiver
// recomputes it.
func UID(kind, scope, name string, created hlc.Time) string {
	h := sha256.New()
	h.Write([]byte("warren-uid-v1"))
	h.Write([]byte{0})
	h.Write([]byte(kind))
	h.Write([]byte{0x1f})
	h.Write([]byte(scope))
	h.Write([]byte{0x1f})
	h.Write([]byte(name))
	h.Write([]byte{0x1f})
	h.Write([]byte(created.String()))
	return base32ID(h.Sum(nil))
}

// EndorsementName derives an Endorsement's name from its subject and claim:
// lowercase base32 of sha256(subject 0x1f claim)[:20].
func EndorsementName(subject, claim string) string {
	sum := sha256.Sum256([]byte(subject + "\x1f" + claim))
	return base32ID(sum[:])
}

// CanonicalKey checks that s is a canonical `ed25519:<base64url>` key.
func CanonicalKey(s string) error {
	pub, err := nodekey.ParseFingerprint(s)
	if err != nil || nodekey.Fingerprint(pub) != s {
		return invalidf("malformed key %q", s)
	}
	return nil
}
