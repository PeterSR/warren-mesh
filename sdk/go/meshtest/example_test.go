package meshtest_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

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

	// A bound on the commands that run for a while, so a hang ends the test.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	for _, n := range m.Nodes() {
		// Each node on this one host needs its own XDG_RUNTIME_DIR if your
		// program uses it, and the directory must exist.
		xdg := filepath.Join(n.Dir(), "x")
		if err := os.MkdirAll(xdg, 0o700); err != nil {
			t.Fatal(err)
		}
		// A bare name is looked up in the node's PATH, artifacts first, so this
		// is the copy of your binary that Extra put there. Only its standard
		// output is the manifest, so use Command and Output, not Run.
		cmd := n.Command(ctx, filepath.Base(myBinary), "warren-service")
		cmd.Env = append(cmd.Env, "XDG_RUNTIME_DIR="+xdg)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%v\n%s", err, stderr.Bytes())
		}
		if err := n.Apply(string(out)); err != nil {
			t.Fatal(err)
		}
	}
	m.Nodes()[0].WaitProgram(t, filepath.Base(myBinary), "running")
	// end example
}
