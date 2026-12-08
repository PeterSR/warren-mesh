package selector

import "github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"

// IsLabel reports whether s is a label in Warren's sense,
// [a-z0-9][a-z0-9_-]{0,62}: the form of a node name and of the name part
// of an address. A plugin that derives a node name from elsewhere (a
// tailnet machine name, say) checks it with this before vouching for it;
// Warren checks names again when it admits a node.
func IsLabel(s string) bool { return grammar.Label(s) }
