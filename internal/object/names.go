package object

import (
	"encoding/base32"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"regexp"
	"slices"
	"strings"
)

// Name limits.
const (
	MaxNodeScopedName = 24
	MaxMeshScopedName = 63
	MaxLocalMeshName  = 16
	MaxStatusName     = 128
	// FixedName is the only name of NodePolicy, Node and Leave objects.
	FixedName = "node"
	// WarrenProgram is the reserved name of Warren's own Program.
	WarrenProgram = "warren"
)

var (
	statusNameRE = regexp.MustCompile(`^[a-z0-9-]{1,63}$`)
	base32RE     = regexp.MustCompile(`^[a-z2-7]{32}$`)
	enc32        = base32.StdEncoding.WithPadding(base32.NoPadding)
)

// IsDNSLabel reports whether s is a DNS label of at most 63 bytes.
func IsDNSLabel(s string) bool { return grammar.DNSLabel(s) }

// IsBase32ID reports whether s is 32 lowercase base32 characters, the shape
// of uids, mesh ids, Endorsement names and Status uids.
func IsBase32ID(s string) bool { return base32RE.MatchString(s) }

// base32ID encodes the first 20 bytes of sum as 32 lowercase base32 chars.
func base32ID(sum []byte) string {
	return strings.ToLower(enc32.EncodeToString(sum[:20]))
}

// ValidLocalMeshName reports whether s is usable as a local mesh name: a DNS
// label of at most 16 bytes that is not reserved (grammar.MeshName).
func ValidLocalMeshName(s string) bool { return grammar.MeshName(s) }

// Status name prefixes Warren owns.
var reservedStatusPrefixes = map[string]bool{
	"node": true, "distribution": true, "rollout": true, "refused": true, "program": true,
}

// StatusPrefixes lists every prefix a Status name can have: Warren's
// reserved words and "x", a program's own. Each needs an owner that says
// which of a node's own Statuses under it should exist.
func StatusPrefixes() []string {
	out := []string{"x"}
	for p := range reservedStatusPrefixes {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

// StatusName is a parsed Status object name `<prefix>.<name>[.<uid>]`.
type StatusName struct {
	Prefix  string // a reserved word, or "x"
	Program string // set only when Prefix is "x"
	Name    string
	UID     string // optional
}

// Warren reports whether the name is in Warren's reserved space; otherwise it
// is a program's own Status (`x.<program>...`).
func (s StatusName) Warren() bool { return s.Prefix != "x" }

// ParseStatusName parses and validates a Status name. Names inside the
// grammar contain no dots, so the split is unambiguous.
func ParseStatusName(n string) (StatusName, error) {
	if len(n) == 0 || len(n) > MaxStatusName {
		return StatusName{}, invalidf("status name length %d", len(n))
	}
	parts := strings.Split(n, ".")
	var s StatusName
	switch {
	case parts[0] == "x":
		if len(parts) < 3 || len(parts) > 4 {
			return StatusName{}, invalidf("status name %q", n)
		}
		s.Prefix, s.Program = "x", parts[1]
		if !IsDNSLabel(s.Program) || len(s.Program) > MaxNodeScopedName {
			return StatusName{}, invalidf("status program %q", s.Program)
		}
		parts = parts[2:]
	case reservedStatusPrefixes[parts[0]]:
		if len(parts) < 2 || len(parts) > 3 {
			return StatusName{}, invalidf("status name %q", n)
		}
		s.Prefix = parts[0]
		parts = parts[1:]
	default:
		return StatusName{}, invalidf("status prefix %q", parts[0])
	}
	s.Name = parts[0]
	if !statusNameRE.MatchString(s.Name) {
		return StatusName{}, invalidf("status name part %q", s.Name)
	}
	if len(parts) == 2 {
		if !IsBase32ID(parts[1]) {
			return StatusName{}, invalidf("status uid %q", parts[1])
		}
		s.UID = parts[1]
	}
	return s, nil
}

// ValidName checks name against the rules of kind: DNS labels (at most 24
// bytes for node-scoped kinds, 63 for mesh-scoped ones), the fixed name for
// NodePolicy, Node and Leave, 32 base32 characters for Endorsements, and the
// Status grammar. The Program name `warren` is valid here; whether a signer
// may use it is a policy question.
func ValidName(kind, name string) error {
	def, ok := kinds[kind]
	if !ok {
		return ErrUnknownKind
	}
	switch {
	case def.fixedName:
		if name != FixedName {
			return invalidf("%s name must be %q", kind, FixedName)
		}
	case kind == KindEndorsement:
		if !IsBase32ID(name) {
			return invalidf("endorsement name %q is not 32 base32 characters", name)
		}
	case kind == KindStatus:
		if _, err := ParseStatusName(name); err != nil {
			return err
		}
	default:
		max := MaxMeshScopedName
		if def.scope == ScopeNode {
			max = MaxNodeScopedName
		}
		if len(name) > max || !IsDNSLabel(name) {
			return invalidf("%s name %q is not a DNS label of at most %d bytes", kind, name, max)
		}
	}
	return nil
}
