package selector

import (
	"fmt"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

// ParseURL parses "warren:service@node", one exact address to dial.
// "warren://service@node" is taken too and means the same; the bare form is
// preferred. The node is a node name, a child "<child>.<node>" or a key
// "ed25519:<base64url>".
// It is stricter than ParseAddress, which is made for rules: whatever
// ParseURL accepts, Warren accepts as a dial target.
func ParseURL(s string) (Address, error) {
	service, node, err := grammar.ParseServiceURL(s)
	if err != nil {
		return Address{}, err
	}
	return Address{Service: service, Node: node}, nil
}

// URL renders an exact address as ParseURL accepts it, always in the bare
// form, so a "//" URL that is written again loses the slashes. It fails for an
// Address that ParseURL would not give back: a glob, a Link, the service "-".
func (a Address) URL() (string, error) {
	// grammar knows no links, so this one is refused here.
	if a.Link != "" {
		return "", fmt.Errorf("address %q has no URL form: %w", a.String(), grammar.ErrServiceURLLink)
	}
	return grammar.ServiceURL(a.Service, a.Node)
}
