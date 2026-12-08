package meshtest_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/meshtest"
)

// This example is compiled and not run (it has no output to check). The page
// docs/testing-with-warren.md carries the same code, between the markers, and a
// test in internal/e2e/meshtest keeps the two the same.
func ExampleNew() {
	var t *testing.T
	var myBinary string

	// begin example
	// Skips (or fails) when there are no binaries. Extra puts your own
	// binary beside Warren's, on every node's PATH.
	m := meshtest.New(t, meshtest.Options{Nodes: 2, Extra: []string{myBinary}})

	for _, n := range m.Nodes() {
		// Each node on this one host needs its own XDG_RUNTIME_DIR if your
		// program uses it, and the directory must exist.
		xdg := filepath.Join(n.Dir(), "x")
		if err := os.MkdirAll(xdg, 0o700); err != nil {
			t.Fatal(err)
		}
		// A bare name is looked up in the node's PATH, so this is the copy
		// of your binary that Extra put there.
		out, err := n.Run([]string{"XDG_RUNTIME_DIR=" + xdg}, filepath.Base(myBinary), "warren-service")
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if err := n.Apply(out); err != nil {
			t.Fatal(err)
		}
	}
	m.Nodes()[0].WaitProgram(t, filepath.Base(myBinary), "running")
	// end example
}
