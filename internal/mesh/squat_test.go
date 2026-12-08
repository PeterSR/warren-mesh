package mesh

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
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
	n.learnMu.Lock()
	defer n.learnMu.Unlock()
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

// claimsAt is the keys n holds learned routes for at address. Names are no
// good for this: a squatter's claim carries the name of the node it claims,
// which may also have a real route of its own.
func (n *Node) claimsAt(address string) map[string]bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := map[string]bool{}
	for _, r := range n.learned {
		if r.Address == address {
			out[r.Key] = true
		}
	}
	return out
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
	testwait.For(t, "the claim for d dropped", func() bool { return !c.claimsAt(eAddr)[d.Self()] })
	if got := c.learnedAddresses()["eee"]; got != eAddr {
		t.Fatalf("the true route to e is gone: learned %v", c.learnedAddresses())
	}
	// The route carries the surviving entry's name, not the dropped claim's,
	// and the survivor is recorded as proven.
	testwait.For(t, "the route named for e and its entry proven", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		st := c.routes[routeKey{"tcp", eAddr}]
		proven := false
		for _, r := range c.learned {
			proven = proven || (r.Key == e.Self() && r.Proven)
		}
		return st != nil && st.name == "eee" && proven
	})
}

// A node's own route, from admitting a node, sits beside a shared claim that
// squatted the address earlier, and the dial's proof drops the claim.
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
	if !a.claimsAt(eAddr)[d.Self()] {
		t.Fatalf("the squat was not set up: learned %v", a.learnedAddresses())
	}
	join(a, e)
	testwait.For(t, "a keeps its own route to e", func() bool { return a.learnedAddresses()["eee"] == eAddr })
	// Both are candidates until the address proves a key; then the claim
	// for d goes.
	testwait.For(t, "the squatted claim for d dropped", func() bool { return !a.claimsAt(eAddr)[d.Self()] })
}

// Candidates for different keys at one address sit side by side, this node's
// own and shared ones alike; only two of this node's own refuse each other;
// a dead member's entry blocks no one.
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
	if refused || len(keep) != 1 || len(gone) != 0 {
		t.Errorf("own beside shared: keep %v gone %v refused %v", keep, gone, refused)
	}
	keep, gone, refused, _ = placeRoute([]learnedRoute{own}, sh2, active)
	if refused || len(keep) != 1 || len(gone) != 0 {
		t.Errorf("shared beside own: keep %v gone %v refused %v", keep, gone, refused)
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

func givenRoutes(giver string, n int, proven int) []learnedRoute {
	var out []learnedRoute
	for i := 0; i < n; i++ {
		out = append(out, learnedRoute{Link: "tcp", Address: fmt.Sprintf("%s-%d:1", giver, i), Key: fmt.Sprintf("%s-key-%d", giver, i),
			Name: fmt.Sprintf("%s%d", giver, i), Via: giver, Proven: i < proven})
	}
	return out
}

// One giver that floods the shared routes loses its own oldest unproven
// ones: another giver's routes and every proven route stay.
func TestTrimLearnedQuotaPerGiver(t *testing.T) {
	list := givenRoutes("honest", 5, 0)
	list = append(list, givenRoutes("flood", maxLearnedRoutes, 3)...) // 3 proven, the oldest of its own
	list = append(list, givenRoutes("flood2", 40, 0)...)
	keep, gone := trimLearned(list)
	shared := 0
	for _, r := range keep {
		shared++
		_ = r
	}
	if shared != maxLearnedRoutes || len(gone) != 5+maxLearnedRoutes+40-maxLearnedRoutes {
		t.Fatalf("kept %d, dropped %d", shared, len(gone))
	}
	by := map[string]int{}
	for _, r := range keep {
		by[r.Via]++
		if r.Proven {
			by["proven"]++
		}
	}
	if by["honest"] != 5 || by["proven"] != 3 {
		t.Errorf("an honest giver's or a proven route was evicted: %v", by)
	}
	for _, r := range gone {
		if r.Via == "honest" || r.Proven {
			t.Errorf("evicted %+v", r)
		}
	}
	if by["flood"]+by["flood2"] != maxLearnedRoutes-5-0 {
		t.Errorf("the flood kept %v", by)
	}
}

// A giver at the cap that is all proven evicts its own oldest proven route
// for a newcomer's candidate, never the other giver's, and the own routes
// are counted apart from the shared ones.
func TestTrimLearnedProvenSurvivesACandidate(t *testing.T) {
	list := givenRoutes("big", maxLearnedRoutes, maxLearnedRoutes)
	list = append(list, givenRoutes("small", 1, 0)...)
	keep, gone := trimLearned(list)
	if len(gone) != 1 || gone[0].Via != "big" || gone[0].Name != "big0" || len(keep) != maxLearnedRoutes {
		t.Fatalf("gone %v", gone)
	}
	own := givenRoutes("", maxLearnedRoutes+1, 0)
	keep, gone = trimLearned(append(own, givenRoutes("g", 3, 0)...))
	if len(gone) != 1 || gone[0].Name != "0" || len(keep) != maxLearnedRoutes+3 {
		t.Fatalf("own: gone %v", gone)
	}
}

func countByGiver(list []learnedRoute) map[string]int {
	by := map[string]int{}
	for _, r := range list {
		by[r.Via]++
	}
	return by
}

// The probe's scenario: one giver holds 256 proven routes, another shares
// unproven ones one at a time, and this node has routes of its own. Nothing
// of the other giver or of this node goes.
func TestTrimLearnedProvenFlooderKeepsOthers(t *testing.T) {
	list := givenRoutes("own", 10, 0)
	for i := range list {
		list[i].Via = ""
	}
	list = append(list, givenRoutes("honest", 4, 2)...)
	list = append(list, givenRoutes("flood", maxLearnedRoutes, maxLearnedRoutes)...)
	for _, r := range givenRoutes("late", 3, 0) {
		list = append(list, r)
		var gone []learnedRoute
		list, gone = trimLearned(list)
		for _, g := range gone {
			if g.Via != "flood" {
				t.Fatalf("evicted %+v of another giver", g)
			}
		}
	}
	by := countByGiver(list)
	if by[""] != 10 || by["honest"] != 4 || by["late"] != 3 {
		t.Errorf("kept per giver: %v", by)
	}
	if by["flood"] != maxLearnedRoutes-7 {
		t.Errorf("the flood kept %d", by["flood"])
	}
	for _, r := range list {
		if r.Via == "honest" && r.Name == "honest0" && !r.Proven {
			t.Errorf("a proven route changed: %+v", r)
		}
	}
}

// Past the cap, a giver under its share loses nothing: the cut is the
// bigger giver's alone.
func TestTrimLearnedUnderShareEvictsNothing(t *testing.T) {
	small := maxLearnedRoutes/2 - 10
	list := append(givenRoutes("a", maxLearnedRoutes-small+1, 5), givenRoutes("b", small, 0)...)
	keep, gone := trimLearned(list)
	if len(gone) != 1 || len(keep) != maxLearnedRoutes {
		t.Fatalf("kept %d, gone %d, want %d and 1", len(keep), len(gone), maxLearnedRoutes)
	}
	if gone[0].Via != "a" {
		t.Fatalf("evicted %+v, want one of a's", gone[0])
	}
	b := 0
	for _, r := range keep {
		if r.Via == "b" {
			b++
		}
	}
	if b != small {
		t.Fatalf("b kept %d of %d", b, small)
	}
}

// A giver that leaves loses its entries (pruneLearned) and the others get
// the room: the survivor can then fill the whole group without a cut.
func TestPruneLearnedGiverLeavesOthersRegainRoom(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	a, _, _ := joinedTrio(t, ctx)
	var member string
	testwait.For(t, "server is a member", func() bool { member = a.KeyOf("server"); return member != "" })
	stay := givenRoutes("stay", 1, 0)
	stay[0].Key = member
	list := append(stay, givenRoutes("left", maxLearnedRoutes-1, 0)...) // keys that are not members
	a.learnMu.Lock()
	a.mu.Lock()
	a.learned = list
	a.mu.Unlock()
	a.learnMu.Unlock()
	a.pruneLearned()
	a.mu.Lock()
	kept := slices.Clone(a.learned)
	a.mu.Unlock()
	if len(kept) != 1 || kept[0].Key != member {
		t.Fatalf("kept %v", kept)
	}
	more := append(kept, givenRoutes("stay", maxLearnedRoutes-1, 0)...)
	if keep, gone := trimLearned(more); len(gone) != 0 || len(keep) != maxLearnedRoutes {
		t.Errorf("no room regained: gone %d", len(gone))
	}
}
