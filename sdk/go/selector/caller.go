package selector

import (
	"fmt"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
)

// MaxChildName is the longest Child name: Child is a node-scoped kind, whose
// names are at most 24 bytes.
const MaxChildName = 24

// Caller is a parsed From of a remote stream open: who the hosting node says
// is calling.
type Caller struct {
	// Service is the calling service, or "-" for a child.
	Service string
	// Child is the child's name, or "" when a service of the node itself calls.
	Child string
	// Node is the name of the node that hosts the caller.
	Node string
}

// IsChild reports whether the caller is a child.
func (c Caller) IsChild() bool { return c.Child != "" }

// ParseRemoteFrom checks the From of a stream that arrived over TLS from the
// node tlsName (key tlsKey). The node part must be that node, by name or key,
// or "<child>." followed by its name, where child is a valid Child name. A
// child caller must use "-" as its service and nothing else may; "admin" is
// reserved for the local operator and refused on every remote stream.
func ParseRemoteFrom(from, tlsName, tlsKey string) (Caller, error) {
	svcPart, node, ok := strings.Cut(from, "@")
	if !ok || node == "" || strings.Contains(node, "@") {
		return Caller{}, fmt.Errorf("from %q: want service@node", from)
	}
	if svcPart == "admin" {
		return Caller{}, fmt.Errorf("from %q: admin is reserved for the local operator", from)
	}
	switch {
	case node == tlsName || (tlsKey != "" && node == tlsKey):
		if svcPart == ChildCallerService {
			return Caller{}, fmt.Errorf("from %q: - is only for a child caller", from)
		}
		if !grammar.Service(svcPart) {
			return Caller{}, fmt.Errorf("from %q: bad service", from)
		}
		return Caller{Service: svcPart, Node: tlsName}, nil
	case tlsName != "" && strings.HasSuffix(node, "."+tlsName):
		child := strings.TrimSuffix(node, "."+tlsName)
		if len(child) > MaxChildName || !grammar.DNSLabel(child) {
			return Caller{}, fmt.Errorf("from %q: bad child name", from)
		}
		if svcPart != ChildCallerService {
			return Caller{}, fmt.Errorf("from %q: a child caller is written -@<child>.<node>", from)
		}
		return Caller{Service: svcPart, Child: child, Node: tlsName}, nil
	}
	return Caller{}, fmt.Errorf("from %q: node part is not the connecting node", from)
}
