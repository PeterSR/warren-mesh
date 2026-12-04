package mesh

import (
	"context"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/internal/testwait"
)

// squatFixture is a trio a (admitted b, c and e), b (admitted d), and c, with
// d and e joined and known to every node.
func squatFixture(t *testing.T, ctx context.Context) (a, b, c, d, e *tnode) {
	t.Helper()
	a, b, c = joinedTrio(t, ctx)
	d, e = startNode(t, ctx, "dee"), startNode(t, ctx, "eee")
	waitLink(t, d)
	waitLink(t, e)
	join := func(sponsor, j *tnode) {
		code, err := sponsor.Invite("", "tcp", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Join(ctx, JoinOptions{Code: &code}); err != nil {
			t.Fatal(err)
		}
	}
	join(b, d)
	join(a, e)
	testwait.For(t, "every node sees d and e", func() bool {
		return a.knows(d) && b.knows(e) && c.knows(d) && c.knows(e)
	})
	return a, b, c, d, e
}

// forget drops what n learned about key, to model the window before a
// route reaches it.
func (n *Node) forgetLearned(key string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var kept []learnedRoute
	for _, r := range n.learned {
		if r.Key == key {
			delete(n.routes, routeKey{r.Link, r.Address})
		} else {
			kept = append(kept, r)
		}
	}
	n.learned = kept
}

// A member that shares a false route to an address first does not keep the
// true route out: both are candidates, and the dial's proof heals the table.
func TestSharedRouteSquatBlocksNoOne(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c, d, e := squatFixture(t, ctx)
	eAddr := e.link.Address()
	c.forgetLearned(e.Self())

	c.learnShared(b.Self(), []peer.SharedRoute{{Link: "tcp", Address: eAddr, Key: d.Self(), Name: "dee"}})
	c.learnShared(a.Self(), []peer.SharedRoute{{Link: "tcp", Address: eAddr, Key: e.Self(), Name: "eee"}})
	if got := c.learnedAddresses()["eee"]; got != eAddr {
		t.Fatalf("the true route to e was refused: learned %v", c.learnedAddresses())
	}
}

// The squatted claim is only a candidate: once the address proves e's key
// the claim for d is dropped and the true route stays.
func TestSquattedRouteHealsWhenTheAddressProvesItsKey(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c, d, e := squatFixture(t, ctx)
	eAddr := e.link.Address()
	c.forgetLearned(e.Self())

	c.learnShared(b.Self(), []peer.SharedRoute{{Link: "tcp", Address: eAddr, Key: d.Self(), Name: "dee"}})
	c.learnShared(a.Self(), []peer.SharedRoute{{Link: "tcp", Address: eAddr, Key: e.Self(), Name: "eee"}})
	testwait.For(t, "the claim for d dropped", func() bool {
		_, ok := c.learnedAddresses()["dee"]
		return !ok
	})
	if got := c.learnedAddresses()["eee"]; got != eAddr {
		t.Fatalf("the true route to e is gone: learned %v", c.learnedAddresses())
	}
}

// A node's own route, from admitting a node, beats a shared claim that
// squatted the address earlier.
func TestAdmittingANodeBeatsAnEarlierSquat(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b, c := joinedTrio(t, ctx)
	_ = c
	d, e := startNode(t, ctx, "dee"), startNode(t, ctx, "eee")
	waitLink(t, d)
	waitLink(t, e)
	join := func(sponsor, j *tnode) {
		code, err := sponsor.Invite("", "tcp", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Join(ctx, JoinOptions{Code: &code}); err != nil {
			t.Fatal(err)
		}
	}
	join(b, d)
	testwait.For(t, "a sees d", func() bool { return a.knows(d) })
	eAddr := e.link.Address()
	a.learnShared(b.Self(), []peer.SharedRoute{{Link: "tcp", Address: eAddr, Key: d.Self(), Name: "dee"}})
	if got := a.learnedAddresses()["dee"]; got != eAddr {
		t.Fatalf("the squat was not set up: learned %v", a.learnedAddresses())
	}
	join(a, e)
	testwait.For(t, "a keeps its own route to e", func() bool { return a.learnedAddresses()["eee"] == eAddr })
	if got, ok := a.learnedAddresses()["dee"]; ok && got == eAddr {
		t.Fatalf("the squatted claim for d stayed at %s", got)
	}
}

// Two shared claims for different keys at one address are both kept; an own
// route refuses a later shared claim; a dead member's entry blocks no one.
func TestPlaceRoute(t *testing.T) {
	active := func(string) bool { return true }
	own := learnedRoute{Link: "tcp", Address: "x:1", Key: "k1", Name: "one"}
	sh2 := learnedRoute{Link: "tcp", Address: "x:1", Key: "k2", Name: "two", Via: "v"}
	sh3 := learnedRoute{Link: "tcp", Address: "x:1", Key: "k3", Name: "three", Via: "v"}

	keep, gone, refused, _ := placeRoute([]learnedRoute{sh2}, sh3, active)
	if refused || len(keep) != 1 || len(gone) != 0 {
		t.Errorf("two shared claims: keep %v gone %v refused %v", keep, gone, refused)
	}
	keep, gone, refused, _ = placeRoute([]learnedRoute{sh2}, own, active)
	if refused || len(keep) != 0 || len(gone) != 1 {
		t.Errorf("own over shared: keep %v gone %v refused %v", keep, gone, refused)
	}
	if _, _, refused, _ = placeRoute([]learnedRoute{own}, sh2, active); !refused {
		t.Error("a shared claim took an own route's address")
	}
	own2 := learnedRoute{Link: "tcp", Address: "x:1", Key: "k4", Name: "four"}
	if _, _, refused, _ = placeRoute([]learnedRoute{own}, own2, active); !refused {
		t.Error("a second own route took an own route's address")
	}
	dead := func(k string) bool { return k != "k1" }
	if _, gone, refused, _ = placeRoute([]learnedRoute{own}, sh2, dead); refused || len(gone) != 1 {
		t.Errorf("a dead member's entry blocked: gone %v refused %v", gone, refused)
	}
}
