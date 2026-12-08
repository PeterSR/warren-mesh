package selector

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"go.yaml.in/yaml/v3"
)

// Values of NodeSelector.By besides a key. A rule reference is
// ByRulePrefix followed by the name of a NodePolicy accept rule.
const (
	BySelf       = "self"
	ByRulePrefix = "rule:"
)

// Context says where a selector sits, and so which forms it may take. The
// zero value is a node-scoped peer position (Service and Child allow and
// reach, NodePolicy inbound, queries): names, self-set labels, "*" and
// `by: rule:<name>` are all allowed.
type Context uint8

const (
	// Restricted is a position that decides what reaches a node (NodePolicy
	// accept.from, Distribution, Rollout, Secret): only exact keys or endorsed
	// claims, with platform allowed to narrow.
	Restricted Context = 1 << iota
	// MeshScoped marks a selector inside a mesh-scoped object; `by:
	// rule:<name>` is refused there because a rule belongs to one node.
	MeshScoped
	// InAccept marks a selector inside NodePolicy accept; `by: rule:<name>`
	// is refused there to avoid a rule defined by itself.
	InAccept
)

func (c Context) restricted() bool { return c&Restricted != 0 }
func (c Context) noRules() bool    { return c&(Restricted|MeshScoped|InAccept) != 0 }

// NodeFacts is what a node selector needs to know about a node. The caller
// resolves what each `by` value means inside HasClaim.
type NodeFacts interface {
	// Name is the node's name. A name held by more than one member is not
	// passed here at all: such a node has no name and matches no name rule.
	Name() string
	// Key is the node's key, "ed25519:<base64url>".
	Key() string
	// Labels are the labels the node set on itself.
	Labels() map[string]string
	// Platform is "os/arch", for example "linux/amd64".
	Platform() string
	// HasClaim reports whether the node holds a claim matching pattern. For a
	// `label:` claim by says whose endorsement counts: "self" (this node in
	// node-scoped objects, the scope key in mesh-scoped ones), a key, or
	// "rule:<name>" (a key the named NodePolicy accept rule lets in). For
	// every other claim by is "" and the claim is held by reachability.
	HasClaim(pattern, by string) bool
}

// NodeSelector picks nodes. In YAML and JSON it is either a string, which
// is shorthand for Labels (and "*" means every node), or a map with the
// fields below. Every field that is set must hold (they are ANDed). A
// selector with nothing set matches no node.
type NodeSelector struct {
	// Labels is a label selector over the labels the node set on itself.
	Labels string `json:"labels,omitempty" yaml:"labels,omitempty"`
	// Endorsed is a claim pattern the node must hold.
	Endorsed string `json:"endorsed,omitempty" yaml:"endorsed,omitempty"`
	// By says who must have endorsed a `label:` claim: "self" (the default),
	// a key, or "rule:<name>". It is valid only together with a `label:`
	// Endorsed pattern; other claims are held by reachability.
	By string `json:"by,omitempty" yaml:"by,omitempty"`
	// Names are node name globs; one must match.
	Names []string `json:"names,omitempty" yaml:"names,omitempty"`
	// Keys are exact node keys; one must be equal.
	Keys []string `json:"keys,omitempty" yaml:"keys,omitempty"`
	// Platform is a glob over "os/arch", such as "linux/*".
	Platform string `json:"platform,omitempty" yaml:"platform,omitempty"`

	all bool
}

// Everything returns the selector written "*", which matches every node.
func Everything() NodeSelector { return NodeSelector{all: true} }

// IsEverything reports whether s is the match-every-node selector.
func (s NodeSelector) IsEverything() bool { return s.all }

func (s NodeSelector) empty() bool {
	return !s.all && s.Labels == "" && s.Endorsed == "" && s.By == "" &&
		len(s.Names) == 0 && len(s.Keys) == 0 && s.Platform == ""
}

// check validates syntax without requiring a field to be set.
func (s NodeSelector) check(ctx Context) error {
	if s.all {
		if s.Labels != "" || s.Endorsed != "" || s.By != "" || len(s.Names) > 0 || len(s.Keys) > 0 || s.Platform != "" {
			return errors.New("node selector: * cannot be combined with other fields")
		}
		if ctx.restricted() {
			return errors.New("node selector: * is refused here; use endorsed: member")
		}
		return nil
	}
	if ctx.restricted() {
		if s.Labels != "" {
			return errors.New("node selector: labels are set by the node itself and are refused here; use keys or endorsed")
		}
		if len(s.Names) > 0 {
			return errors.New("node selector: names are refused here; use keys or endorsed (the CLI resolves names to keys)")
		}
		if len(s.Keys) == 0 && s.Endorsed == "" {
			return errors.New("node selector: needs keys or endorsed here (platform only narrows)")
		}
	}
	if _, err := ParseLabels(s.Labels); err != nil {
		return err
	}
	if err := s.checkBy(ctx); err != nil {
		return err
	}
	if s.Endorsed != "" {
		if err := checkClaimPattern(s.Endorsed); err != nil {
			return err
		}
		if ctx.restricted() {
			if err := checkRestrictedClaim(s.Endorsed); err != nil {
				return err
			}
		}
	}
	for _, n := range s.Names {
		if n == "" {
			return errors.New("node selector: empty name")
		}
		if _, err := pathMatchErr(n); err != nil {
			return fmt.Errorf("node selector: bad name glob %q", n)
		}
	}
	for _, k := range s.Keys {
		if err := checkKey(k); err != nil {
			return fmt.Errorf("node selector: %w", err)
		}
		if ctx.restricted() {
			if err := checkCanonicalKey(k); err != nil {
				return fmt.Errorf("node selector: %w", err)
			}
		}
	}
	if s.Platform != "" {
		if _, err := pathMatchErr(s.Platform); err != nil {
			return fmt.Errorf("node selector: bad platform glob %q", s.Platform)
		}
	}
	return nil
}

func (s NodeSelector) checkBy(ctx Context) error {
	if s.By == "" {
		return nil
	}
	if s.Endorsed == "" {
		return errors.New("node selector: by needs endorsed")
	}
	if !strings.HasPrefix(s.Endorsed, "label:") {
		return fmt.Errorf("node selector: by applies only to label: claims, not %q (member, name and ServiceName claims are held by reachability)", s.Endorsed)
	}
	switch {
	case s.By == BySelf:
	case strings.HasPrefix(s.By, ByRulePrefix):
		name := strings.TrimPrefix(s.By, ByRulePrefix)
		if !grammar.DNSLabel(name) {
			return fmt.Errorf("node selector: bad rule name in by %q", s.By)
		}
		if ctx.noRules() {
			return fmt.Errorf("node selector: by %q is refused inside NodePolicy accept and in mesh-scoped objects", s.By)
		}
	default:
		if err := checkKey(s.By); err != nil {
			return fmt.Errorf("node selector: by must be self, rule:<name> or a key: %w", err)
		}
		if ctx.restricted() {
			if err := checkCanonicalKey(s.By); err != nil {
				return fmt.Errorf("node selector: by: %w", err)
			}
		}
	}
	return nil
}

// Validate checks every field in a node-scoped peer position and refuses a
// selector with nothing set.
func (s NodeSelector) Validate() error { return s.ValidateIn(0) }

// ValidateIn checks the selector for the position ctx names, and refuses a
// selector with nothing set.
func (s NodeSelector) ValidateIn(ctx Context) error {
	if s.empty() {
		return errors.New("node selector: empty (use \"*\" to match every node)")
	}
	return s.check(ctx)
}

// Matches reports whether the node satisfies every field that is set. An
// invalid or empty selector matches nothing.
func (s NodeSelector) Matches(n NodeFacts) bool {
	if s.empty() || s.check(0) != nil {
		return false
	}
	if s.all {
		return true
	}
	if s.Labels != "" {
		sel, _ := ParseLabels(s.Labels)
		if !sel.Matches(n.Labels()) {
			return false
		}
	}
	if s.Endorsed != "" {
		// by only means something for label: claims; every other claim is
		// held by reachability and gets "" (the HasClaim contract).
		by := ""
		if strings.HasPrefix(s.Endorsed, "label:") {
			by = s.By
			if by == "" {
				by = BySelf
			}
		}
		if !n.HasClaim(s.Endorsed, by) {
			return false
		}
	}
	if len(s.Names) > 0 && !anyGlob(s.Names, n.Name()) {
		return false
	}
	if len(s.Keys) > 0 && !containsStr(s.Keys, n.Key()) {
		return false
	}
	if s.Platform != "" && !globMatch(s.Platform, n.Platform()) {
		return false
	}
	return true
}

func anyGlob(patterns []string, s string) bool {
	for _, p := range patterns {
		if globMatch(p, s) {
			return true
		}
	}
	return false
}

func containsStr(l []string, s string) bool {
	for _, v := range l {
		if v == s {
			return true
		}
	}
	return false
}

func pathMatchErr(p string) (bool, error) {
	// Reuse path.Match only for its pattern check.
	ok, err := pathMatch(p)
	return ok, err
}

// relies reports whether the selector's only anchor is self-set labels.
func (s NodeSelector) reliesOnSelfLabels() bool {
	return s.Labels != "" && s.Endorsed == "" && len(s.Keys) == 0 && len(s.Names) == 0
}

// UnmarshalJSON accepts a string or a map. Unknown fields in the map are
// refused.
func (s *NodeSelector) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '"' {
		var str string
		if err := json.Unmarshal(b, &str); err != nil {
			return err
		}
		return s.fromString(str)
	}
	type plain NodeSelector
	var p plain
	if err := strictJSON(b, &p); err != nil {
		return fmt.Errorf("node selector: %w", err)
	}
	*s = NodeSelector(p)
	return s.Validate()
}

// UnmarshalYAML accepts a string or a map. Unknown fields in the map are
// refused.
func (s *NodeSelector) UnmarshalYAML(n *yaml.Node) error {
	switch n.Kind {
	case yaml.ScalarNode:
		var str string
		if err := n.Decode(&str); err != nil {
			return err
		}
		return s.fromString(str)
	case yaml.MappingNode:
		if err := yamlKnownKeys(n, "node selector", "labels", "endorsed", "by", "names", "keys", "platform"); err != nil {
			return err
		}
		type plain NodeSelector
		var p plain
		if err := n.Decode(&p); err != nil {
			return err
		}
		*s = NodeSelector(p)
		return s.Validate()
	}
	return fmt.Errorf("line %d: node selector must be a string or a map", n.Line)
}

func (s *NodeSelector) fromString(str string) error {
	if str == "*" {
		*s = Everything()
		return nil
	}
	*s = NodeSelector{Labels: str}
	return s.Validate()
}

// MarshalJSON writes the shortest form: a string for "*" or labels only.
func (s NodeSelector) MarshalJSON() ([]byte, error) {
	if short, ok := s.shorthand(); ok {
		return json.Marshal(short)
	}
	type plain NodeSelector
	return json.Marshal(plain(s))
}

// MarshalYAML writes the shortest form: a string for "*" or labels only.
func (s NodeSelector) MarshalYAML() (any, error) {
	if short, ok := s.shorthand(); ok {
		return short, nil
	}
	type plain NodeSelector
	return plain(s), nil
}

func (s NodeSelector) shorthand() (string, bool) {
	if s.all {
		return "*", true
	}
	if s.Labels != "" && s.Endorsed == "" && s.By == "" && len(s.Names) == 0 && len(s.Keys) == 0 && s.Platform == "" {
		return s.Labels, true
	}
	return "", false
}

// NodeSelectors is a list of node selectors; a node matches when any one
// does. An empty list matches nothing.
type NodeSelectors []NodeSelector

// Matches reports whether any selector matches the node.
func (l NodeSelectors) Matches(n NodeFacts) bool {
	for _, s := range l {
		if s.Matches(n) {
			return true
		}
	}
	return false
}

// MatchesIn is Matches for a selector list in position ctx: a list that does
// not validate there matches nothing.
func (l NodeSelectors) MatchesIn(ctx Context, n NodeFacts) bool {
	if l.ValidateIn(ctx) != nil {
		return false
	}
	return l.Matches(n)
}

// Validate validates every selector in a node-scoped peer position.
func (l NodeSelectors) Validate() error { return l.ValidateIn(0) }

// ValidateIn validates every selector for the position ctx names.
func (l NodeSelectors) ValidateIn(ctx Context) error {
	for i, s := range l {
		if err := s.ValidateIn(ctx); err != nil {
			return fmt.Errorf("selector %d: %w", i, err)
		}
	}
	return nil
}

func strictJSON(b []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("trailing data")
	}
	return nil
}

func yamlKnownKeys(n *yaml.Node, what string, known ...string) error {
	for i := 0; i+1 < len(n.Content); i += 2 {
		k := n.Content[i].Value
		if !containsStr(known, k) {
			return fmt.Errorf("line %d: unknown %s field %q (known: %s)", n.Content[i].Line, what, k, strings.Join(known, ", "))
		}
	}
	return nil
}

// ParseNodeSelector parses the string shorthand ("*" or a label selector)
// and validates it for ctx. In a Restricted position only the map forms can
// pass, so this always refuses there.
func ParseNodeSelector(str string, ctx Context) (NodeSelector, error) {
	var s NodeSelector
	if err := s.fromString(str); err != nil {
		return NodeSelector{}, err
	}
	return s, s.ValidateIn(ctx)
}

// ParseNodeSelectorJSON decodes a selector (string or map, unknown fields
// refused) and validates it for ctx.
func ParseNodeSelectorJSON(b []byte, ctx Context) (NodeSelector, error) {
	var s NodeSelector
	if err := s.UnmarshalJSON(b); err != nil {
		return NodeSelector{}, err
	}
	return s, s.ValidateIn(ctx)
}

// ParseNodeSelectorYAML decodes a selector (string or map, unknown fields
// refused) and validates it for ctx.
func ParseNodeSelectorYAML(b []byte, ctx Context) (NodeSelector, error) {
	var s NodeSelector
	if err := yaml.Unmarshal(b, &s); err != nil {
		return NodeSelector{}, err
	}
	return s, s.ValidateIn(ctx)
}

// checkCanonicalKey requires "ed25519:" plus the unpadded base64url of 32
// bytes, in the exact form that encoding produces.
func checkCanonicalKey(k string) error {
	body, ok := strings.CutPrefix(k, KeyPrefix)
	if !ok {
		return fmt.Errorf("key %q must start with %s", k, KeyPrefix)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(body)
	if err != nil || len(raw) != 32 || base64.RawURLEncoding.EncodeToString(raw) != body {
		return fmt.Errorf("key %q is not a canonical full fingerprint", k)
	}
	return nil
}

// checkClaimPattern checks the characters of an endorsed claim pattern.
func checkClaimPattern(p string) error {
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c <= ' ' || c == 0x7f {
			return fmt.Errorf("node selector: bad character %q in endorsed %q", c, p)
		}
	}
	return nil
}

// checkRestrictedClaim accepts exact "member", "ServiceName:<full uid>", or a
// pattern confined to "label:<k>=<v>" claims.
func checkRestrictedClaim(p string) error {
	switch {
	case p == "member":
		return nil
	case strings.HasPrefix(p, "ServiceName:"):
		if !ValidUID(strings.TrimPrefix(p, "ServiceName:")) {
			return fmt.Errorf("node selector: endorsed %q needs a full ServiceName uid, not a prefix or a wildcard", p)
		}
		return nil
	case strings.HasPrefix(p, "label:"):
		rest := strings.TrimPrefix(p, "label:")
		if rest == "" {
			return fmt.Errorf("node selector: endorsed %q has no label", p)
		}
		for i := 0; i < len(rest); i++ {
			if c := rest[i]; !IsWordChar(c) && c != '=' && c != '*' {
				return fmt.Errorf("node selector: bad character %q in endorsed %q", c, p)
			}
		}
		if !strings.Contains(rest, "*") {
			k, v, ok := strings.Cut(rest, "=")
			if !ok || k == "" || strings.Contains(v, "=") {
				return fmt.Errorf("node selector: endorsed %q must be label:<k>=<v>", p)
			}
		}
		return nil
	case p == "name" || strings.HasPrefix(p, "name:"):
		return fmt.Errorf("node selector: endorsed %q is refused here; names are not endorsements you can trust, use keys", p)
	case strings.Contains(p, "*"):
		return fmt.Errorf("node selector: endorsed %q spans claim types; confine the pattern to label:<k>=<v>", p)
	}
	return fmt.Errorf("node selector: endorsed %q is not member, ServiceName:<uid> or a label: claim", p)
}

// ValidUID reports whether s is a full uid: 32 lowercase base32 characters.
func ValidUID(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '2' && c <= '7') {
			return false
		}
	}
	return true
}

// ReadKinds are the remote reads that accept rules can grant by name; "*"
// includes them.
var ReadKinds = []string{"logs", "status"}

// CheckAcceptRule validates one NodePolicy accept rule: an optional name (a
// DNS label), at least one kind, and a restricted, rule-free `from`. A rule
// that grants "*" or NodePolicy must name exact keys and nothing else.
func CheckAcceptRule(name string, kinds []string, from NodeSelector) error {
	if name != "" && !grammar.DNSLabel(name) {
		return fmt.Errorf("accept rule: bad name %q", name)
	}
	if len(kinds) == 0 {
		return errors.New("accept rule: no kinds")
	}
	strict := false
	for _, k := range kinds {
		if k == "" {
			return errors.New("accept rule: empty kind")
		}
		if k == "*" || k == "NodePolicy" {
			strict = true
		}
	}
	if err := from.ValidateIn(Restricted | InAccept); err != nil {
		return fmt.Errorf("accept rule: %w", err)
	}
	if strict && (len(from.Keys) == 0 || from.Endorsed != "" || from.Platform != "") {
		return errors.New("accept rule: a rule granting * or NodePolicy must name exact keys only")
	}
	return nil
}
