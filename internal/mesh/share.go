package mesh

import (
	"context"
	"errors"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/peer"
)

// Route sharing. A node keeps a route to its sponsor (from the install) and
// routes back to the nodes it admitted (from their joins), and nothing to
// the other members: two nodes burrowed from one laptop had no way to reach
// each other. Members therefore ask each other for the routes they learned
// first hand, and a receiver keeps a route to node K only when it comes
// from the member that admitted K, the one node whose word on K's address
// the mesh already takes. Like every route, it is used only once the node
// at the address proves K's key (checkLearned).

// shareEvery is how often a member is asked again while its session lasts.
// A change of the member view (a node joined, say) asks every member
// again, at most once every shareAgain: the node that admitted a new member
// has its route from the join already.
const (
	shareEvery = 5 * time.Minute
	shareAgain = 10 * time.Second
)

// sharedRoutes answers asker with the routes this node learned from the
// joins it admitted, of members that are still active, except asker's own.
func (n *Node) sharedRoutes(asker string) []peer.SharedRoute {
	view := n.engine.State().Members
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []peer.SharedRoute
	for _, r := range n.learned {
		if r.Via != "" || r.Key == asker || !view.Active(r.Key) {
			continue
		}
		out = append(out, peer.SharedRoute{Link: r.Link, Address: r.Address, Key: r.Key, Name: r.Name})
	}
	return out
}

// askRoutes asks the members with a session up for their routes, each at
// most once every shareEvery, again when its session comes back, and again
// (at most once every shareAgain) when the member view has changed.
func (n *Node) askRoutes(ctx context.Context) {
	up := n.peer.PeersUp()
	view := n.engine.State().Members
	now := n.cfg.Now()
	var todo []string
	n.mu.Lock()
	every := shareEvery
	if view != n.askedView {
		every = shareAgain
	}
	stale := false
	seen := make(map[string]bool, len(up))
	for _, key := range up {
		seen[key] = true
		if at, ok := n.asked[key]; ok && now.Sub(at) < every && !now.Before(at) {
			stale = stale || view != n.askedView
			continue
		}
		n.asked[key] = now
		todo = append(todo, key)
	}
	for key := range n.asked {
		if !seen[key] {
			delete(n.asked, key)
		}
	}
	if !stale {
		// Every member up has been asked since the view changed.
		n.askedView = view
	}
	n.mu.Unlock()
	for _, key := range todo {
		if !n.spawn(func() { n.askRoutesOf(ctx, key) }) {
			return
		}
	}
}

func (n *Node) askRoutesOf(ctx context.Context, key string) {
	routes, err := n.peer.SharedRoutes(ctx, key)
	if errors.Is(err, peer.ErrNoRoutes) {
		return
	}
	if err != nil {
		n.log.Debug("asking a member for its routes", "node", n.NameOf(key), "err", err)
		return
	}
	n.learnShared(key, routes)
}

// learnShared keeps the routes member via shared, each only if via admitted
// its key (learn checks), it is another node's, the address can be dialled
// and this node has the link.
func (n *Node) learnShared(via string, routes []peer.SharedRoute) {
	for _, r := range routes {
		if r.Key == n.Self() || r.Key == via || r.Link == "" || linkapi.CheckAddress(r.Address) != nil {
			continue
		}
		n.mu.Lock()
		have := n.links[r.Link] != nil
		n.mu.Unlock()
		if !have {
			continue
		}
		n.learn(learnedRoute{Link: r.Link, Address: r.Address, Key: r.Key, Name: r.Name, Via: via})
	}
}
