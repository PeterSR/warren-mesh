//go:build unix

package daemon

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// `local` marks only this node's own objects as its operator applied them:
// the requests this node signed for another member, listed with --node
// "*", are not local, and neither is the other member's committed object.
func TestObjectsLocalIsOwnObjectsOnly(t *testing.T) {
	ns := meshOf(t, "laptop", "server")
	a, b := ns[0], ns[1]
	b.grant(t, true, adminRule(a.key()))
	apply(t, a.d, man(object.KindExternalProgram, "mine", map[string]any{}))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if _, err := a.d.Apply(ctx, "server", []Manifest{man(object.KindExternalProgram, "theirs", map[string]any{})}); err != nil {
		t.Fatal(err)
	}
	views, err := a.d.Objects(object.KindExternalProgram, "", "*")
	if err != nil {
		t.Fatal(err)
	}
	sawOwn, sawRequest := false, false
	for _, v := range views {
		switch {
		case v.Object.Metadata.Name == "mine" && v.Signer == a.key():
			sawOwn = true
			if !v.Local {
				t.Errorf("this node's own ExternalProgram is not local")
			}
			// The committed version carries the generation it was committed at.
			if gen, _ := a.d.node.Store().LastGen(); v.Generation == 0 || v.Generation > gen {
				t.Errorf("own object has generation %d, last is %d", v.Generation, gen)
			}
		case v.Request:
			sawRequest = true
			if v.Local {
				t.Errorf("this node's request to server is local: %+v", v)
			}
			if v.Generation != 0 {
				t.Errorf("a request has generation %d", v.Generation)
			}
		case v.Signer != a.key() && v.Local:
			t.Errorf("server's object is local here: %+v", v)
		}
	}
	if !sawOwn || !sawRequest {
		t.Fatalf("listing lacks this node's object (%v) or its request (%v): %+v", sawOwn, sawRequest, views)
	}
}

func TestLocallyApplied(t *testing.T) {
	self, other := strings.Repeat("a", 43), strings.Repeat("b", 43)
	ver := func(signer string, ann map[string]string) *object.Version {
		return &object.Version{Payload: object.Payload{Signer: signer, Object: object.Object{Metadata: object.Metadata{Annotations: ann}}}}
	}
	for name, tc := range map[string]struct {
		v    *object.Version
		want bool
	}{
		"plain":           {ver(self, nil), true},
		"by self":         {ver(self, map[string]string{object.AnnBy: self}), true},
		"by another":      {ver(self, map[string]string{object.AnnBy: other}), false},
		"a request":       {ver(self, map[string]string{object.AnnRequest: "sha256:x"}), false},
		"a bundle":        {ver(self, map[string]string{object.AnnBundle: "x"}), false},
		"signed by other": {ver(other, nil), false},
	} {
		if got := locallyApplied(tc.v, self); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
	// current() says which objects are local: staged ones are, a committed
	// one signed by this node without a request is.
	d := start(t, tmp(t))
	apply(t, d, man(object.KindExternalProgram, "p", map[string]any{}))
	_, local, _, err := d.current()
	if err != nil || !local[object.Identity{Kind: object.KindExternalProgram, Scope: d.node.Self(), Name: "p"}.Key()] {
		t.Errorf("a staged object is local: %v %v", local, err)
	}
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	_, local, _, err = d.current()
	if err != nil || !local[object.Identity{Kind: object.KindExternalProgram, Scope: d.node.Self(), Name: "p"}.Key()] {
		t.Errorf("a committed object signed by this node is local: %v %v", local, err)
	}
}
