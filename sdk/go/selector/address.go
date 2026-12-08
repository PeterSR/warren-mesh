package selector

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

// KeyPrefix starts every node key.
const KeyPrefix = "ed25519:"

// ChildCallerService is the service part of a child caller, "-@<child>.<node>".
const ChildCallerService = "-"

// Address is a parsed address glob "service@node" with an optional "[link]"
// suffix. Service and Node may contain "*" (and the other path.Match
// wildcards); "*" never crosses a "/". Node is a node name, a key
// "ed25519:<base64url>", or a child "<child>.<node>". Service may also be
// "-", the service part of a child caller.
type Address struct {
	Service string
	Node    string
	// Link is the text between the brackets, or "" when there was none. It is
	// kept so callers can pick a link but plays no part in Matches.
	Link string
}

// ParseAddress parses "service@node" or "service@node[link]".
func ParseAddress(s string) (Address, error) {
	svcPart, rest, ok := strings.Cut(s, "@")
	if !ok {
		return Address{}, fmt.Errorf("address %q: missing @", s)
	}
	a := Address{Service: svcPart, Node: rest}
	if strings.HasSuffix(rest, "]") {
		i := strings.IndexByte(rest, '[')
		if i < 0 {
			return Address{}, fmt.Errorf("address %q: unbalanced ]", s)
		}
		a.Node, a.Link = rest[:i], rest[i+1:len(rest)-1]
		if a.Link == "" || strings.ContainsAny(a.Link, "[]@") {
			return Address{}, fmt.Errorf("address %q: bad link", s)
		}
	}
	if err := checkServiceGlob(a.Service); err != nil {
		return Address{}, fmt.Errorf("address %q: %w", s, err)
	}
	if err := checkNodeGlob(a.Node); err != nil {
		return Address{}, fmt.Errorf("address %q: %w", s, err)
	}
	return a, nil
}

// String renders the address as ParseAddress accepts it.
func (a Address) String() string {
	s := a.Service + "@" + a.Node
	if a.Link != "" {
		s += "[" + a.Link + "]"
	}
	return s
}

// Matches reports whether the service name matches the service glob and
// either the node name or the node key matches the node glob. A node glob
// that contains a dot addresses children only, so it never matches a node.
func (a Address) Matches(service, nodeName, nodeKey string) bool {
	if !globMatch(a.Service, service) || strings.Contains(a.Node, ".") {
		return false
	}
	return globMatch(a.Node, nodeName) || (nodeKey != "" && globMatch(a.Node, nodeKey))
}

// MatchesChild reports whether the address matches the service of child on
// the node called nodeName. Only a node glob that itself contains a dot can
// match, so "x@*", "x@server" and "x@ed25519:..." never match a child while
// "x@researcher.server", "x@*.server" and "x@*.*" do.
func (a Address) MatchesChild(service, child, nodeName string) bool {
	if !strings.Contains(a.Node, ".") || strings.HasPrefix(a.Node, KeyPrefix) {
		return false
	}
	return globMatch(a.Service, service) && globMatch(a.Node, child+"."+nodeName)
}

func globMatch(pattern, s string) bool {
	ok, err := path.Match(pattern, s)
	return err == nil && ok
}

func checkServiceGlob(p string) error {
	if p == "" {
		return errors.New("empty service")
	}
	if _, err := path.Match(p, ""); err != nil {
		return fmt.Errorf("bad service glob %q", p)
	}
	if p == ChildCallerService {
		return nil
	}
	if !grammar.Service(strings.ReplaceAll(p, "*", "a")) {
		return fmt.Errorf("bad service %q", p)
	}
	return nil
}

func checkNodeGlob(p string) error {
	if p == "" {
		return errors.New("empty node")
	}
	if _, err := path.Match(p, ""); err != nil {
		return fmt.Errorf("bad node glob %q", p)
	}
	if strings.HasPrefix(p, KeyPrefix) {
		return checkKeyGlob(p)
	}
	if !grammar.RelayID(strings.ReplaceAll(p, "*", "a")) {
		return fmt.Errorf("bad node %q", p)
	}
	return nil
}

func checkKeyGlob(p string) error {
	body := strings.TrimPrefix(p, KeyPrefix)
	if body == "" {
		return fmt.Errorf("empty key in %q", p)
	}
	for i := 0; i < len(body); i++ {
		c := body[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '=' || c == '*') {
			return fmt.Errorf("bad character %q in key %q", c, p)
		}
	}
	return nil
}

// checkKey validates an exact key (no globs).
func checkKey(k string) error {
	if strings.Contains(k, "*") {
		return fmt.Errorf("key %q must not contain *", k)
	}
	if !strings.HasPrefix(k, KeyPrefix) {
		return fmt.Errorf("key %q must start with %s", k, KeyPrefix)
	}
	return checkKeyGlob(k)
}

// ClaimMatches reports whether claim matches pattern, where "*" in the
// pattern stands for any run of characters (including none, and including
// "/", ":" and "="). Everything else must match exactly. Claims look like
// "member", "label:site=home", "ServiceName:<uid>" or "operator".
func ClaimMatches(pattern, claim string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == claim
	}
	rest, ok := strings.CutPrefix(claim, parts[0])
	if !ok {
		return false
	}
	last := parts[len(parts)-1]
	for _, mid := range parts[1 : len(parts)-1] {
		i := strings.Index(rest, mid)
		if i < 0 {
			return false
		}
		rest = rest[i+len(mid):]
	}
	return strings.HasSuffix(rest, last)
}

// pathMatch is path.Match against the empty string, used to check a glob.
func pathMatch(p string) (bool, error) { return path.Match(p, "") }
