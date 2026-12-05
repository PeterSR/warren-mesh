package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/admission"
	"github.com/warren-mesh/warren-mesh/internal/invite"
	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

// ErrRefused is a join that was refused.
var ErrRefused = errors.New("join refused")

// decide combines the verdicts about a joining key: a reject wins, an accept
// (a valid invite counts as one) is needed, and every accept that names the
// node must name it the same.
func decide(vs []admission.Verdict) (string, error) {
	name, ok := "", false
	for _, v := range vs {
		switch v.Verdict {
		case "reject":
			return "", fmt.Errorf("%w: %s %s", ErrRefused, v.Error, v.Detail)
		case "accept":
			if name != "" && v.Node != "" && v.Node != name {
				return "", fmt.Errorf("%w: admission named both %q and %q", ErrRefused, name, v.Node)
			}
			ok = true
			if v.Node != "" {
				name = v.Node
			}
		}
	}
	if !ok {
		return "", fmt.Errorf("%w: nothing vouched for this node", ErrRefused)
	}
	return name, nil
}

func (n *Node) ask(ctx context.Context, c admission.Check) []admission.Verdict {
	if n.cfg.Admit == nil {
		return nil
	}
	return n.cfg.Admit(ctx, c)
}

// admit is the sponsoring side of a join, behind the peer engine: the invite
// book and the admission plugins decide, the engine then signs the member
// endorsement. It returns how the key was admitted.
func (n *Node) admit(ctx context.Context, req peer.JoinRequest) (string, error) {
	from, _ := ctx.Value(linkCtx{}).([2]string)
	if _, ok := n.engine.State().Members.AdmissionPath(req.Key, req.Name); ok {
		return "member", nil // a lost answer is retried: the same proof again
	}
	select {
	case n.joins <- struct{}{}:
		defer func() { <-n.joins }()
	default:
		return "", errors.New("too many joins at once")
	}
	var vs []admission.Verdict
	code, via := "none", from[0]
	if req.Secret != "" {
		name, err := n.invites.Check(req.Secret, req.Key)
		if err != nil {
			return "", err
		}
		if name != "" && name != req.Name {
			return "", fmt.Errorf("%w: the invite is for a node called %q", ErrRefused, name)
		}
		code, via = "valid", "invite"
		vs = append(vs, admission.Verdict{Verdict: "accept", Node: req.Name})
	}
	vs = append(vs, n.ask(ctx, admission.Check{Direction: "in", Claim: req.Name, Key: req.Key, Component: from[1], Address: req.Address, Code: code})...)
	name, err := decide(vs)
	if err != nil {
		return "", err
	}
	if name != "" && name != req.Name {
		return "", fmt.Errorf("%w: admission names this node %q, it asked for %q", ErrRefused, name, req.Name)
	}
	if req.Secret != "" {
		// Bind the invite only now that nothing refused the node, so a join
		// that fails leaves it usable. The same key redeems again after a
		// lost reply.
		if _, err := n.invites.Redeem(req.Secret, req.Key); err != nil {
			return "", err
		}
	}
	n.log.Info("admitting a new member", "node", req.Name, "via", via)
	return via, nil
}

// sponsoring spends the invite of an admitted join right before the
// endorsement is signed (peer.Options.Sponsoring). The mark is durable
// first, so a crash or a failed save after the signing can never leave the
// invite usable by a key that was admitted and later revoked. If the
// signing fails, the mark is cleared only when the key did not become a
// member after all; a failed clear leaves the invite spent.
func (n *Node) sponsoring(req peer.JoinRequest) (func(error), error) {
	if req.Secret == "" {
		return nil, nil
	}
	if err := n.invites.Spend(req.Secret, req.Key); err != nil {
		if !errors.Is(err, invite.ErrInvalid) && !errors.Is(err, invite.ErrInUse) {
			n.log.Error("saving a spent invite", "err", err)
		}
		return nil, err
	}
	return func(err error) {
		if n.afterSponsor != nil {
			n.afterSponsor(req, err)
		}
		if err == nil {
			return
		}
		if _, ok := n.engine.State().Members.AdmissionPath(req.Key, req.Name); ok {
			return
		}
		if err := n.invites.Unspend(req.Secret, req.Key); err != nil {
			n.log.Error("an invite stays spent after a failed admission", "err", err)
		}
	}, nil
}

// JoinOptions says how to join.
type JoinOptions struct {
	Code          *invite.Code // nil: join through admission plugins only
	Name          string       // this node's name (default: the invite's, then its link's self name)
	Wait          time.Duration
	Link, Address string
	KeepRoute     bool
}

// Join makes this node a member of an existing mesh.
func (n *Node) Join(ctx context.Context, opt JoinOptions) error {
	if mesh := n.Mesh(); mesh != "" {
		return errors.New("this node is already in mesh " + mesh)
	}
	if opt.Wait == 0 {
		opt.Wait = 60 * time.Second
	}
	wctx, cancel := context.WithTimeout(ctx, opt.Wait)
	defer cancel()
	tried := errors.New("no link came up")
	for wctx.Err() == nil {
		for id, l := range n.Links() {
			if opt.Link != "" && opt.Link != id {
				continue
			}
			self, up := l.Up()
			if !up || (opt.Code != nil && opt.Code.Component != id) {
				continue
			}
			name := opt.Name
			if name == "" && opt.Code != nil {
				name = opt.Code.Node
			}
			if name == "" {
				name = self.Name
			}
			var targets []linkapi.Route
			if opt.Code != nil {
				targets = []linkapi.Route{{Address: opt.Code.Address}}
			} else if opt.Address != "" {
				targets = []linkapi.Route{{Address: opt.Address}}
			} else {
				targets = l.Routes()
			}
			for _, t := range targets {
				err := n.joinVia(wctx, id, t, name, opt.Code, opt.KeepRoute)
				if err == nil {
					return nil
				}
				tried = err
				if errors.Is(err, ErrRefused) && opt.Code != nil {
					return err
				}
			}
		}
		select {
		case <-time.After(time.Second):
		case <-wctx.Done():
		}
	}
	return fmt.Errorf("join: %w", tried)
}

func (n *Node) joinVia(ctx context.Context, id string, t linkapi.Route, name string, code *invite.Code, keepRoute bool) error {
	l := n.link(id)
	if l == nil {
		return linkapi.ErrNoLink
	}
	// This node judges the node it reached, too.
	var vs []admission.Verdict
	sponsor, mesh, secret, state := "", "", "", "none"
	if code != nil {
		sponsor, mesh, secret, state = code.Inviter, code.Mesh, code.Secret, "valid"
		vs = append(vs, admission.Verdict{Verdict: "accept"})
	} else {
		var err error
		if sponsor, err = n.peer.Identify(ctx, l.srv, t.Address); err != nil {
			return err
		}
	}
	vs = append(vs, n.ask(ctx, admission.Check{Direction: "out", Claim: t.Name, Key: sponsor, Component: l.program, RouteName: t.Name, Address: t.Address, Code: state})...)
	if _, err := decide(vs); err != nil {
		return err
	}
	if keepRoute {
		// Save before joining: a crash after the mesh commit must leave the
		// installed node able to reconnect through the same sponsor.
		if err := n.keepJoinRoute(id, t.Address, sponsor); err != nil {
			return err
		}
	}

	// The sponsor keeps this node's own address on the link as a route back.
	self, _ := l.srv.Up()
	if err := n.peer.Join(ctx, l.srv, t.Address, sponsor, mesh, name, secret, self.Address); err != nil {
		for _, c := range []string{"untrusted", "join-refused", "bad-request"} {
			if upgrade.IsCode(err, c) {
				return fmt.Errorf("%w: %v", ErrRefused, err)
			}
		}
		if errors.Is(err, receive.ErrProof) {
			return fmt.Errorf("%w: the node at %s did not prove the expected key and mesh", ErrRefused, t.Address)
		}
		return err
	}
	n.mu.Lock()
	if st := n.routes[routeKey{id, t.Address}]; st != nil {
		st.key, st.next, st.back = sponsor, time.Time{}, 0
	}
	n.mu.Unlock()
	n.log.Info("joined", "mesh", n.Mesh(), "as", n.Name(), "via", id)
	return nil
}

const joinRouteMeta = "installed-join-route"

type pinnedRoute struct{ Link, Address, Sponsor string }

func (n *Node) keepJoinRoute(link, address, key string) error {
	raw, err := json.Marshal([]pinnedRoute{{link, address, key}})
	if err != nil {
		return err
	}
	if _, err := n.db.Commit(&store.Mutation{Meta: map[string]string{joinRouteMeta: string(raw)}}); err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pinned = map[routeKey]string{{link, address}: key}
	n.routes[routeKey{link, address}] = &routeState{key: key}
	return nil
}

// ErrNotConfirmed is a leave no peer acknowledged; the node keeps its state.
var ErrNotConfirmed = errors.New("no peer acknowledged the departure; state kept, run leave again when a peer is reachable")

// Leave makes this node leave its mesh: it freezes publishing, signs its
// Leave and sends it, with the versions it lists, to peers until one answers
// that it stored them durably. Only then may the caller wipe the state
// (Wipe). Without an acknowledgement it returns ErrNotConfirmed; a later
// call, or a restart, sends the same signed bytes again. A node that learns
// from a peer that its own key already left has nothing more to send.
func (n *Node) Leave(ctx context.Context) error {
	st := n.engine.State()
	if st.Mesh == "" {
		return errors.New("not in a mesh")
	}
	if ok, err := n.engine.LeaveAcknowledged(); err != nil || ok {
		return err
	}
	if st.Members.Left(n.Self()) && !n.Departing() {
		return nil
	}
	if !n.Departing() {
		others := false
		for _, key := range st.Members.Keys() {
			others = others || (key != n.Self() && st.Members.Active(key))
		}
		if !others {
			return fmt.Errorf("%w (this node is the only active member)", ErrNotConfirmed)
		}
	}
	if _, err := n.engine.PrepareLeave(); err != nil {
		if errors.Is(err, receive.ErrLeft) {
			return nil
		}
		return err
	}
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for {
		n.mu.Lock()
		type target struct {
			routeKey
			key string
		}
		var targets []target
		for k, rs := range n.routes {
			targets = append(targets, target{k, rs.key})
		}
		n.mu.Unlock()
		for _, t := range targets {
			l := n.link(t.link)
			if l == nil {
				continue
			}
			if t.key == "" {
				var err error
				if t.key, err = n.peer.Identify(ctx, l.srv, t.address); err != nil || t.key == n.Self() {
					continue
				}
			}
			err := n.peer.SendLeave(ctx, l.srv, t.address, t.key)
			if err == nil {
				return nil
			}
			n.log.Debug("leave not acknowledged", "route", t.link+":"+t.address, "err", err)
		}
		select {
		case <-time.After(500 * time.Millisecond):
		case <-deadline.C:
			return ErrNotConfirmed
		case <-ctx.Done():
			return ErrNotConfirmed
		}
	}
}

// Departing reports whether this node has frozen publishing to leave, or
// learned that its key left.
func (n *Node) Departing() bool { return n.engine.State().Departing }

// JoinSponsors are the keys of the nodes this node was installed to join
// through, from the join route kept at install. A node that was not joined by
// install has none.
func (n *Node) JoinSponsors() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var keys []string
	for _, key := range n.pinned {
		if key != "" && !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

// learnedRouteMeta holds the routes back to the nodes this one sponsored.
const learnedRouteMeta = "sponsored-routes"

// maxLearnedRoutes bounds the learned routes: a sponsor counts at most 256
// live member Endorsements of its own.
const maxLearnedRoutes = 256

// learnedRoute is the address a node gave for itself on the link its join
// arrived on. Via is "" when this node admitted it, else the key of the
// member that admitted it and shared the route (see learnShared).
type learnedRoute struct {
	Link, Address, Key, Name string
	Via                      string `json:",omitempty"`
	// Proven is set once a dial of the address answered with Key: nothing
	// that is only a candidate may push this entry out (trimLearned).
	Proven bool `json:",omitempty"`
}

// trimLearned keeps at most maxLearnedRoutes of the routes this node
// learned itself and as many shared ones, and returns what it dropped. Past
// the cap it evicts from the giver holding the most entries (this node for
// its own routes, the sharing member for the others), the oldest entry that
// no dial has proven first, so one giver that floods cannot push out
// another's routes. An entry whose key a dial proved goes only when every
// entry of the group is proven.
func trimLearned(list []learnedRoute) (keep, gone []learnedRoute) {
	evicted := make([]bool, len(list))
	for _, own := range []bool{true, false} {
		var idx []int
		for i, r := range list {
			if (r.Via == "") == own {
				idx = append(idx, i)
			}
		}
		for len(idx) > maxLearnedRoutes {
			count := map[string]int{}
			for _, i := range idx {
				count[list[i].Via]++
			}
			victim := -1 // position in idx
			for _, onlyUnproven := range []bool{true, false} {
				best := 0
				for _, i := range idx {
					// The biggest giver; of equal ones, the one that gave
					// the newest entry. Its oldest entry goes.
					if n := count[list[i].Via]; (!onlyUnproven || !list[i].Proven) && n >= best {
						best = n
					}
				}
				if best == 0 {
					continue
				}
				giver := ""
				for _, i := range idx {
					if (!onlyUnproven || !list[i].Proven) && count[list[i].Via] == best {
						giver = list[i].Via // the last such entry wins: the newest
					}
				}
				for pos, i := range idx {
					if list[i].Via == giver && (!onlyUnproven || !list[i].Proven) {
						victim = pos
						break
					}
				}
				break
			}
			evicted[idx[victim]] = true
			idx = slices.Delete(idx, victim, victim+1)
		}
	}
	for i, r := range list {
		if evicted[i] {
			gone = append(gone, r)
		} else {
			keep = append(keep, r)
		}
	}
	return keep, gone
}

// loadLearned reads the saved routes. A value that does not parse, and
// entries that could not have been saved, are dropped with a log line: the
// routes are a convenience and must not keep the node from starting.
func (n *Node) loadLearned(raw string) []learnedRoute {
	var saved []learnedRoute
	if err := json.Unmarshal([]byte(raw), &saved); err != nil {
		n.log.Warn("dropping the saved routes back to joined nodes: they do not parse", "err", err)
		return nil
	}
	var list []learnedRoute
	for _, r := range saved {
		if r.Link == "" || r.Key == "" || linkapi.CheckAddress(r.Address) != nil {
			n.log.Warn("dropping a saved route back to a joined node", "node", r.Name, "link", r.Link, "address", r.Address)
			continue
		}
		list = slices.DeleteFunc(list, func(old learnedRoute) bool { return old.Link == r.Link && old.Key == r.Key })
		list = append(list, r)
	}
	list, gone := trimLearned(list)
	if len(gone) > 0 {
		n.log.Warn("dropping the oldest saved routes to joined nodes", "dropped", len(gone))
	}
	return list
}

// saveLearned writes the routes to the store. The caller holds learnMu.
func (n *Node) saveLearned(list []learnedRoute) error {
	raw, err := json.Marshal(list)
	if err != nil {
		return err
	}
	_, err = n.db.Commit(&store.Mutation{Meta: map[string]string{learnedRouteMeta: string(raw)}})
	return err
}

// dropRouteLocked takes the route of a learned entry out of the table unless
// something else still names it: the link's own report, the install's join
// route or another learned entry. The caller holds mu.
func (n *Node) dropRouteLocked(r learnedRoute) {
	k := routeKey{r.Link, r.Address}
	if _, pinned := n.pinned[k]; pinned || n.reported[k] {
		return
	}
	for _, o := range n.learned {
		if o.Link == r.Link && o.Address == r.Address {
			return
		}
	}
	delete(n.routes, k)
}

// pruneLearned drops the learned routes of keys that are not active members
// (left, revoked or never admitted), from the store and the table. It runs at
// start, with every routes report and on each dial round, which is how a
// change of the member view reaches it.
func (n *Node) pruneLearned() {
	st := n.engine.State()
	if st.Mesh == "" {
		return
	}
	stale := func(r learnedRoute) bool { return !st.Members.Active(r.Key) }
	n.mu.Lock()
	found := slices.ContainsFunc(n.learned, stale)
	n.mu.Unlock()
	if !found {
		return
	}
	n.learnMu.Lock()
	defer n.learnMu.Unlock()
	// The view read before the lock may predate a join that has just saved
	// its route: judge by the view as it is now.
	st = n.engine.State()
	n.mu.Lock()
	var keep, gone []learnedRoute
	for _, r := range n.learned {
		if stale(r) {
			gone = append(gone, r)
		} else {
			keep = append(keep, r)
		}
	}
	n.mu.Unlock()
	if len(gone) == 0 {
		return
	}
	if err := n.saveLearned(keep); err != nil {
		n.log.Error("saving the routes back to joined nodes", "err", err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.learned = keep
	for _, r := range gone {
		n.dropRouteLocked(r)
		n.log.Info("dropping the route back to a node that is no longer a member", "node", r.Name, "link", r.Link, "address", r.Address)
	}
}

// checkLearned is called when a route answered with key. A learned route
// that leads to another key than the one it was learned for is wrong (the
// address changed hands): it is dropped. It reports whether the route is
// gone from the table.
func (n *Node) checkLearned(k routeKey, key string) bool {
	gone, _ := n.dropLearnedN(k, func(r learnedRoute) bool { return r.Key != key }, "leads to another node")
	if gone {
		return true
	}
	n.learnMu.Lock()
	defer n.learnMu.Unlock()
	n.mu.Lock()
	var list []learnedRoute
	changed := false
	for _, r := range n.learned {
		if r.Link == k.link && r.Address == k.address && r.Key == key && !r.Proven {
			r.Proven, changed = true, true
		}
		list = append(list, r)
	}
	n.mu.Unlock()
	if changed {
		if err := n.saveLearned(list); err != nil {
			n.log.Error("saving the routes back to joined nodes", "err", err)
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if changed {
		n.learned = list
	}
	if st := n.routes[k]; st != nil {
		// The route is named for the key the address proved: the name it
		// carried may have been a dropped claim's, dropped now or before
		// this entry arrived.
		for _, r := range n.learned {
			if r.Link == k.link && r.Address == k.address && r.Key == key {
				st.name = r.Name
				break
			}
		}
	}
	return false
}

// dropLearned removes the learned entries at k that match, from the store and
// the table, and reports whether the route is gone from the table.
func (n *Node) dropLearned(k routeKey, match func(learnedRoute) bool, why string) bool {
	gone, _ := n.dropLearnedN(k, match, why)
	return gone
}

// dropLearnedN is dropLearned that also reports whether it dropped any entry.
func (n *Node) dropLearnedN(k routeKey, match func(learnedRoute) bool, why string) (routeGone, dropped bool) {
	n.mu.Lock()
	wrong := slices.ContainsFunc(n.learned, func(r learnedRoute) bool { return r.Link == k.link && r.Address == k.address && match(r) })
	n.mu.Unlock()
	if !wrong {
		return false, false
	}
	n.learnMu.Lock()
	defer n.learnMu.Unlock()
	n.mu.Lock()
	var keep, gone []learnedRoute
	for _, r := range n.learned {
		if r.Link == k.link && r.Address == k.address && match(r) {
			gone = append(gone, r)
		} else {
			keep = append(keep, r)
		}
	}
	n.mu.Unlock()
	if len(gone) == 0 {
		return false, false
	}
	if err := n.saveLearned(keep); err != nil {
		n.log.Error("saving the routes back to joined nodes", "err", err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.learned = keep
	for _, r := range gone {
		n.log.Warn("dropping a learned route: "+why, "node", r.Name, "link", r.Link, "address", r.Address)
		n.dropRouteLocked(r)
	}
	return n.routes[k] == nil, true
}

// KeepLinks forgets the learned routes of every link that has no Link object:
// names is the set of Link objects there are, whether or not their program
// runs right now. It is called on every reconcile, so a Link deleted while the
// node was stopped is forgotten at the first one, and a Link that is only
// broken for a while keeps its routes.
func (n *Node) KeepLinks(names map[string]bool) {
	n.mu.Lock()
	found := slices.ContainsFunc(n.learned, func(r learnedRoute) bool { return !names[r.Link] })
	n.mu.Unlock()
	if !found {
		return
	}
	n.learnMu.Lock()
	defer n.learnMu.Unlock()
	n.mu.Lock()
	var keep, gone []learnedRoute
	for _, r := range n.learned {
		if names[r.Link] {
			keep = append(keep, r)
		} else {
			gone = append(gone, r)
		}
	}
	n.mu.Unlock()
	if len(gone) == 0 {
		return
	}
	if err := n.saveLearned(keep); err != nil {
		n.log.Error("saving the routes back to joined nodes", "err", err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.learned = keep
	for _, r := range gone {
		n.log.Info("dropping the route back to a node on a Link that is gone", "node", r.Name, "link", r.Link)
		n.dropRouteLocked(r)
	}
}

// learnRoute keeps the address a joiner gave for itself as a route back to
// it, on the link its join arrived on (peer.Options.Joined). Links such as
// TCP with fixed peers have no route to a new node otherwise: only the
// joiner has one, to its sponsor, from the invite. The route is durable and
// replaces an earlier one of the same key on that link.
//
// Only the node that admitted the key keeps a route: any member can open a
// join, and an address it names must not become a route of another node. An
// address that is already a route of something else (the link's own report,
// the join route, another joiner) is not taken either.
func (n *Node) learnRoute(ctx context.Context, req peer.JoinRequest) {
	from, _ := ctx.Value(linkCtx{}).([2]string)
	if from[0] == "" || req.Advertised == "" || req.Key == n.Self() {
		return
	}
	if err := linkapi.CheckAddress(req.Advertised); err != nil {
		n.log.Warn("a joined node gave an address that cannot be dialled", "node", req.Name, "err", err)
		return
	}
	if hook := n.beforeLearnLock.Load(); hook != nil {
		(*hook)()
	}
	n.learn(learnedRoute{Link: from[0], Address: req.Advertised, Key: req.Key, Name: req.Name})
}

// learn keeps r. A route this node learned itself (r.Via "") is kept only
// for a key this node admitted; a shared one only for a key r.Via admitted,
// and never in place of one this node learned itself.
func (n *Node) learn(r learnedRoute) {
	k := routeKey{r.Link, r.Address}
	admitter := r.Via
	if admitter == "" {
		admitter = n.Self()
	}
	shared := r.Via != ""
	n.learnMu.Lock()
	defer n.learnMu.Unlock()
	// The member view is read under the lock: one read before it may predate
	// a join that has saved its route since, and judge that node a stranger.
	view := n.engine.State().Members
	if by, ok := view.AdmittedBy(r.Key, r.Name); !ok || by != admitter {
		n.log.Debug("not keeping a route to a node its giver did not admit", "node", r.Name)
		return
	}
	n.mu.Lock()
	if slices.ContainsFunc(n.learned, func(o learnedRoute) bool { o.Proven = false; return o == r }) {
		n.mu.Unlock()
		return // the same join again: nothing to save
	}
	taken, quiet := n.reported[k], false
	if taken {
		// The link reports the address itself (a link that finds its peers
		// does for every join): ordinary unless it is known to be another's.
		st := n.routes[k]
		quiet = st == nil || st.key == "" || st.key == r.Key
	}
	if _, pinned := n.pinned[k]; pinned {
		taken = true
	}
	if st := n.routes[k]; st != nil && st.key != "" && st.key != r.Key {
		taken, quiet = true, false
	}
	list, gone, blocked, sameKey := placeRoute(n.learned, r, view.Active)
	if blocked {
		taken, quiet = true, quiet || sameKey
	}
	n.mu.Unlock()
	if taken {
		if quiet || shared {
			n.log.Debug("not keeping a route at an address that is already a route", "node", r.Name, "link", r.Link, "address", r.Address)
		} else {
			n.log.Warn("a joined node gave an address that is already a route", "node", r.Name, "link", r.Link, "address", r.Address)
		}
		return
	}
	for _, o := range gone {
		// A route that was proven stays proven when the same join or share
		// arrives again for the same key and address.
		if o.Proven && o.Link == r.Link && o.Address == r.Address && o.Key == r.Key {
			r.Proven = true
		}
	}
	list = append(list, r)
	list, evicted := trimLearned(list)
	if len(evicted) > 0 {
		n.log.Warn("too many learned routes; dropping the oldest", "max", maxLearnedRoutes, "dropped", len(evicted))
		gone = append(gone, evicted...)
	}
	if err := n.saveLearned(list); err != nil {
		n.log.Error("saving a learned route", "node", r.Name, "err", err)
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.learned = list
	for _, o := range gone {
		n.dropRouteLocked(o)
	}
	if n.links[r.Link] == nil {
		return
	}
	if st := n.routes[k]; st == nil {
		n.routes[k] = &routeState{name: r.Name}
	} else if !shared && st.key == "" {
		st.name = r.Name // this node's own word for the address, not a claim's
	}
	if shared {
		n.log.Info("keeping a route a member shared", "node", r.Name, "by", n.NameOf(r.Via), "link", r.Link, "address", r.Address)
	} else {
		n.log.Info("keeping a route back to a joined node", "node", r.Name, "link", r.Link, "address", r.Address)
	}
}

// placeRoute is the one rule for who holds an address. It places r among the
// learned routes (list is not changed) and returns what is kept, what is
// dropped, and whether r itself is refused. The refusal is quiet when it is
// only this node's own route to the same key standing.
//
// Candidates are kept per (link, address, key): an address holds several
// routes for different keys, this node's own and shared ones alike, until a
// dial proves which key is there (checkLearned then drops the rest), so a
// member that shares a false route first blocks no one and cannot displace
// a true one. Two of this node's own routes at one address refuse the later.
func placeRoute(list []learnedRoute, r learnedRoute, active func(key string) bool) (keep, gone []learnedRoute, refused, quiet bool) {
	shared := r.Via != ""
	for _, old := range list {
		sameAddr := old.Link == r.Link && old.Address == r.Address
		switch {
		case !active(old.Key):
			gone = append(gone, old) // first: a dead member's entry blocks no one
		case sameAddr && old.Key != r.Key && old.Via == "" && !shared:
			refused = true // a second own route to the address: the first holds it
			keep = append(keep, old)
		case old.Link == r.Link && old.Key == r.Key && shared && old.Via == "":
			refused, quiet = true, true // this node's own route to the key stays
			keep = append(keep, old)
		case old.Link == r.Link && old.Key == r.Key:
			gone = append(gone, old)
		default:
			keep = append(keep, old)
		}
	}
	return keep, gone, refused, quiet
}

// SeedLearnedForTest (production code must not call it) saves a learned route as if the node had admitted key
// and it had given address on link, for tests of the code that decides which
// links keep their routes.
func (n *Node) SeedLearnedForTest(link, address, key, name string) error {
	n.learnMu.Lock()
	defer n.learnMu.Unlock()
	n.mu.Lock()
	list := append(slices.Clone(n.learned), learnedRoute{Link: link, Address: address, Key: key, Name: name})
	n.mu.Unlock()
	if err := n.saveLearned(list); err != nil {
		return err
	}
	n.mu.Lock()
	n.learned = list
	n.mu.Unlock()
	return nil
}

// LearnedLinksForTest (production code must not call it) is the link of every
// learned route, for tests.
func (n *Node) LearnedLinksForTest() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var links []string
	for _, r := range n.learned {
		links = append(links, r.Link)
	}
	return links
}
