package svc

import (
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// Whatever selector.ParseURL accepts, parseAddress accepts, with the same
// service and node.
func TestServiceURLIsADaemonAddress(t *testing.T) {
	const key = "ed25519:zjDWVm0-zGKwbioRMbSobj04vN8DUMsq1vyj6LiQZyM"
	part := strings.Repeat("a", selector.MaxChildName)
	for _, node := range []string{
		"laptop", "0", "my_node-", strings.Repeat("a", 63),
		"researcher.server", part + "." + part,
		key,
	} {
		for _, service := range []string{"browser", "a_b-", strings.Repeat("s", 32)} {
			a, err := selector.ParseURL("warren:" + service + "@" + node)
			if err != nil {
				t.Errorf("ParseURL: %v", err)
				continue
			}
			gotService, gotNode, ok := parseAddress(a.String())
			if !ok || gotService != service || gotNode != node {
				t.Errorf("parseAddress(%q) = %q, %q, %v", a.String(), gotService, gotNode, ok)
			}
		}
	}

	// ParseAddress takes these, for rules; a dial would be refused.
	for _, node := range []string{key + "=", "my_kid.server"} {
		address := "browser@" + node
		if _, err := selector.ParseAddress(address); err != nil {
			t.Errorf("ParseAddress(%q): %v", address, err)
		}
		if _, err := selector.ParseURL("warren:" + address); err == nil {
			t.Errorf("ParseURL accepts %q", address)
		}
		if _, _, ok := parseAddress(address); ok {
			t.Errorf("parseAddress accepts %q", address)
		}
	}
}
