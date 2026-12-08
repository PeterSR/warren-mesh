package selector

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// PeerRule picks peers (a service on a node). In YAML and JSON it is either
// a string, which is shorthand for Address, or a map with the fields below.
// Every field that is set must hold (they are ANDed). A rule with nothing
// set matches no peer.
type PeerRule struct {
	// Address is an address glob "service@node[link]".
	Address string `json:"address,omitempty" yaml:"address,omitempty"`
	// Name is a glob over the service name.
	Name string `json:"name,omitempty" yaml:"name,omitempty"`
	// Labels is a label selector over the service's labels.
	Labels string `json:"labels,omitempty" yaml:"labels,omitempty"`
	// Protocol is a protocol the service must offer, compared exactly.
	Protocol string `json:"protocol,omitempty" yaml:"protocol,omitempty"`
	// Verified, when set, must equal Peer.Verified.
	Verified *bool `json:"verified,omitempty" yaml:"verified,omitempty"`
	// ServiceName is a full ServiceName uid, matched by equality against
	// every ServiceName claim of the peer's node.
	ServiceName string `json:"serviceName,omitempty" yaml:"serviceName,omitempty"`
	// Node selects the node the peer runs on.
	Node *NodeSelector `json:"node,omitempty" yaml:"node,omitempty"`
	// Operator, when true, requires the peer to be an operator.
	Operator bool `json:"operator,omitempty" yaml:"operator,omitempty"`
}

// Peer is what a peer rule is matched against.
type Peer struct {
	Service   string
	Labels    map[string]string
	Protocols []string
	// Verified is true when the caller holds the same ServiceName claim as
	// the callee.
	Verified bool
	// ServiceNameUIDs are the full uids of every ServiceName claim the
	// peer's node holds.
	ServiceNameUIDs []string
	// Child is the name of the child the peer is, or "" for a service of the
	// node itself. For a child caller Service is "-" and Node is the hosting
	// node. Labels, serviceName, verified and node rules never match a child.
	Child string
	// Operator is true for callers on admin sockets.
	Operator bool
	Node     NodeFacts
}

func (r PeerRule) empty() bool {
	return r.Address == "" && r.Name == "" && r.Labels == "" && r.Protocol == "" &&
		r.Verified == nil && r.ServiceName == "" && r.Node == nil && !r.Operator
}

func (r PeerRule) check(ctx Context) error {
	if r.Address != "" {
		if _, err := ParseAddress(r.Address); err != nil {
			return err
		}
	}
	if r.Name != "" {
		if err := checkServiceGlob(r.Name); err != nil {
			return fmt.Errorf("name: %w", err)
		}
	}
	if _, err := ParseLabels(r.Labels); err != nil {
		return err
	}
	if r.ServiceName != "" {
		if !ValidUID(r.ServiceName) {
			return fmt.Errorf("serviceName %q: want a full uid (32 lowercase base32 characters)", r.ServiceName)
		}
	}
	if r.Node != nil {
		if err := r.Node.ValidateIn(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Validate checks every field and refuses a rule with nothing set.
func (r PeerRule) Validate() error { return r.ValidateIn(0) }

// ValidateIn is Validate for a rule in position ctx; use MeshScoped for a
// rule inside a mesh-scoped object, which may not use `by: rule:<name>`.
func (r PeerRule) ValidateIn(ctx Context) error {
	if r.empty() {
		return errors.New("peer rule: empty")
	}
	return r.check(ctx)
}

// Matches reports whether the peer satisfies every field that is set. An
// invalid or empty rule matches nothing.
func (r PeerRule) Matches(p Peer) bool {
	if r.empty() || r.check(0) != nil {
		return false
	}
	isChild := p.Child != ""
	needsNode := r.Address != "" || r.Node != nil
	if needsNode && p.Node == nil {
		return false
	}
	// A child caller is matched only through an address whose node part has a
	// dot: name, protocol or operator alone never reach a child.
	if isChild && r.Address == "" {
		return false
	}
	if isChild && (r.Node != nil || r.Labels != "" || r.ServiceName != "" || r.Verified != nil) {
		return false
	}
	if r.Address != "" {
		a, _ := ParseAddress(r.Address)
		if isChild {
			if !a.MatchesChild(p.Service, p.Child, p.Node.Name()) {
				return false
			}
		} else if !a.Matches(p.Service, p.Node.Name(), p.Node.Key()) {
			return false
		}
	}
	if r.Name != "" && !globMatch(r.Name, p.Service) {
		return false
	}
	if r.Labels != "" {
		sel, _ := ParseLabels(r.Labels)
		if !sel.Matches(p.Labels) {
			return false
		}
	}
	if r.Protocol != "" && !slices.Contains(p.Protocols, r.Protocol) {
		return false
	}
	if r.Verified != nil && *r.Verified != p.Verified {
		return false
	}
	if r.ServiceName != "" {
		if !slices.Contains(p.ServiceNameUIDs, r.ServiceName) {
			return false
		}
	}
	if r.Node != nil && !r.Node.Matches(p.Node) {
		return false
	}
	if r.Operator && !p.Operator {
		return false
	}
	return true
}

var peerRuleFields = []string{"address", "name", "labels", "protocol", "verified", "serviceName", "node", "operator"}

// UnmarshalJSON accepts a string or a map. Unknown fields are refused.
func (r *PeerRule) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*r = PeerRule{Address: s}
		return r.Validate()
	}
	type plain PeerRule
	var p plain
	if err := strictJSON(b, &p); err != nil {
		return fmt.Errorf("peer rule: %w", err)
	}
	*r = PeerRule(p)
	return r.Validate()
}

// UnmarshalYAML accepts a string or a map. Unknown fields are refused.
func (r *PeerRule) UnmarshalYAML(n *yaml.Node) error {
	switch n.Kind {
	case yaml.ScalarNode:
		var s string
		if err := n.Decode(&s); err != nil {
			return err
		}
		*r = PeerRule{Address: s}
		return r.Validate()
	case yaml.MappingNode:
		if err := yamlKnownKeys(n, "peer rule", peerRuleFields...); err != nil {
			return err
		}
		type plain PeerRule
		var p plain
		if err := n.Decode(&p); err != nil {
			return err
		}
		*r = PeerRule(p)
		return r.Validate()
	}
	return fmt.Errorf("line %d: peer rule must be a string or a map", n.Line)
}

// MarshalJSON writes a string when only Address is set.
func (r PeerRule) MarshalJSON() ([]byte, error) {
	if r.onlyAddress() {
		return json.Marshal(r.Address)
	}
	type plain PeerRule
	return json.Marshal(plain(r))
}

// MarshalYAML writes a string when only Address is set.
func (r PeerRule) MarshalYAML() (any, error) {
	if r.onlyAddress() {
		return r.Address, nil
	}
	type plain PeerRule
	return plain(r), nil
}

func (r PeerRule) onlyAddress() bool {
	c := r
	c.Address = ""
	return r.Address != "" && c.empty()
}

// PeerRules is a list of peer rules; a peer matches when any one does. An
// empty list matches nobody.
type PeerRules []PeerRule

// Matches reports whether any rule matches the peer.
func (l PeerRules) Matches(p Peer) bool {
	for _, r := range l {
		if r.Matches(p) {
			return true
		}
	}
	return false
}

// Validate validates every rule.
func (l PeerRules) Validate() error { return l.ValidateIn(0) }

// ValidateIn validates every rule for position ctx.
func (l PeerRules) ValidateIn(ctx Context) error {
	for i, r := range l {
		if err := r.ValidateIn(ctx); err != nil {
			return fmt.Errorf("rule %d: %w", i, err)
		}
	}
	return nil
}

const selfLabelsWarning = "relies only on self-set labels, which any node can claim for itself; add endorsed, keys or names to the node selector"

// TrustWarnings returns one warning for each rule whose node part relies
// only on self-set labels. Used by "warren apply" for trust fields.
func TrustWarnings(rules PeerRules) []string {
	var out []string
	for i, r := range rules {
		if r.Node != nil && r.Node.reliesOnSelfLabels() {
			out = append(out, fmt.Sprintf("rule %d: node selector %q %s", i, r.Node.Labels, selfLabelsWarning))
		}
	}
	return out
}

// NodeTrustWarnings is TrustWarnings for a list of node selectors.
func NodeTrustWarnings(sels NodeSelectors) []string {
	var out []string
	for i, s := range sels {
		if s.reliesOnSelfLabels() {
			out = append(out, fmt.Sprintf("selector %d: node selector %q %s", i, s.Labels, selfLabelsWarning))
		}
	}
	return out
}

// PeerRuleFromQuery builds a rule from query parameters: address, name,
// labels, protocol, verified, serviceName, operator, node (only "*"),
// node.labels, node.endorsed, node.by, node.names (comma list), node.keys
// (comma list) and node.platform. Other parameters are ignored. A query
// with none of them gives an empty rule, which matches nothing.
func PeerRuleFromQuery(q url.Values) (PeerRule, error) {
	r := PeerRule{
		Address:     q.Get("address"),
		Name:        q.Get("name"),
		Labels:      q.Get("labels"),
		Protocol:    q.Get("protocol"),
		ServiceName: q.Get("serviceName"),
	}
	if v := q.Get("verified"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return PeerRule{}, fmt.Errorf("verified: %q is not a boolean", v)
		}
		r.Verified = &b
	}
	if v := q.Get("operator"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return PeerRule{}, fmt.Errorf("operator: %q is not a boolean", v)
		}
		r.Operator = b
	}
	n := NodeSelector{
		Labels:   q.Get("node.labels"),
		Endorsed: q.Get("node.endorsed"),
		By:       q.Get("node.by"),
		Names:    splitList(q.Get("node.names")),
		Keys:     splitList(q.Get("node.keys")),
		Platform: q.Get("node.platform"),
	}
	switch all := q.Get("node"); {
	case all == "*":
		n.all = true
	case all != "":
		return PeerRule{}, fmt.Errorf("node: %q is not *; use node.labels and friends", all)
	}
	if !n.empty() {
		r.Node = &n
	}
	if err := r.check(0); err != nil {
		return PeerRule{}, err
	}
	return r, nil
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

// Query renders the rule as query parameters that PeerRuleFromQuery reads
// back to an equal rule.
func (r PeerRule) Query() url.Values {
	q := url.Values{}
	set := func(k, v string) {
		if v != "" {
			q.Set(k, v)
		}
	}
	set("address", r.Address)
	set("name", r.Name)
	set("labels", r.Labels)
	set("protocol", r.Protocol)
	set("serviceName", r.ServiceName)
	if r.Verified != nil {
		q.Set("verified", strconv.FormatBool(*r.Verified))
	}
	if r.Operator {
		q.Set("operator", "true")
	}
	if n := r.Node; n != nil {
		if n.all {
			q.Set("node", "*")
		}
		set("node.labels", n.Labels)
		set("node.endorsed", n.Endorsed)
		set("node.by", n.By)
		set("node.names", strings.Join(n.Names, ","))
		set("node.keys", strings.Join(n.Keys, ","))
		set("node.platform", n.Platform)
	}
	return q
}
