//go:build unix

package daemon

import (
	"context"
	"slices"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// Learned routes follow the Link objects, not whether a Link's program can be
// resolved: a Link whose program is gone keeps them across reconciles, and
// deleting the Link object forgets them.
func TestLearnedRoutesFollowLinkObjects(t *testing.T) {
	ns := meshOf(t, "a", "b")
	a, b := ns[0], ns[1]
	ctx := context.Background()
	apply(t, a.d, man(object.KindExternalProgram, "ghost", map[string]any{}), man(object.KindLink, "ghost", map[string]any{"program": "ghost"}))
	if err := a.d.Node().SeedLearnedForTest("ghost", "127.0.0.1:9", b.d.Node().Self(), "b"); err != nil {
		t.Fatal(err)
	}
	// The program goes: the Link object stays, and its role cannot be resolved.
	// The reconcile may report that; the learned route must stay either way.
	_, _ = a.d.Delete(ctx, "", []ObjectRef{{Kind: object.KindExternalProgram, Name: "ghost"}})
	if objs, _ := a.d.Objects(object.KindLink, "ghost", ""); len(objs) == 0 {
		t.Fatal("the Link object went with its program")
	}
	_, _ = a.d.Apply(ctx, "", []Manifest{prog("noise", "/bin/true")}) // another reconcile
	if !slices.Contains(a.d.Node().LearnedLinksForTest(), "ghost") {
		t.Fatal("a Link whose program is gone lost its learned routes")
	}
	if _, err := a.d.Delete(ctx, "", []ObjectRef{{Kind: object.KindLink, Name: "ghost"}}); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(a.d.Node().LearnedLinksForTest(), "ghost") {
		t.Fatal("the Link was deleted and its learned routes stayed")
	}
}
