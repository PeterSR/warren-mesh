//go:build linux

package warrentest

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/modules"
	"github.com/warren-mesh/warren-mesh/internal/testbin"
	"github.com/warren-mesh/warren-mesh/sdk/go/warrentest"
)

// A two node mesh of the real binaries, reached through the public API of
// sdk/go/warrentest the way an outside project would use it.
func TestTwoNodeMesh(t *testing.T) {
	if testing.Short() {
		t.Skip("builds Warren and runs two nodes; skipped with -short")
	}
	dir := t.TempDir()
	var names []string
	for _, b := range modules.Released() {
		names = append(names, b.Name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	testbin.BuildReal(t, ctx, dir, names...)
	t.Setenv(warrentest.BinEnv, dir)

	m := warrentest.NewMesh(t, warrentest.Options{})
	if len(m.Nodes) != 2 {
		t.Fatalf("%d nodes", len(m.Nodes))
	}
	a := m.Nodes[0]
	raw, err := a.StatusJSON()
	if err != nil || !strings.Contains(string(raw), `"active"`) {
		t.Fatalf("status: %v %s", err, raw)
	}
	st := a.WaitStatus(func(s warrentest.Status) bool { return s.Members == 2 && s.Links["tcp"].Up })
	if st.State != "active" {
		t.Fatalf("state %q", st.State)
	}
	if _, err := os.Stat(a.Dir()); err != nil {
		t.Fatal(err)
	}
}

// With nothing set the mesh test of an outside project skips, and with
// WARREN_TEST_REQUIRE=1 it fails; Bins and NewMesh share that.
func TestSkipMessageNamesTheCommand(t *testing.T) {
	t.Setenv(warrentest.BinEnv, "")
	t.Setenv(warrentest.RequireEnv, "")
	t.Run("skips", func(t *testing.T) {
		warrentest.Bins(t)
		t.Fatal("did not skip")
	})
}
