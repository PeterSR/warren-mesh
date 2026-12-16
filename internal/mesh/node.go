// Package mesh is one Warren node in the mesh: its key, its store of signed
// objects with the receive and peer engines on top, its links, the dialling
// of routes, invites, joining and leaving. Links stay plugins: a link program
// delivers connections on its link.sock and this package hands them to the
// peer engine.
package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/admission"
	"github.com/warren-mesh/warren-mesh/internal/invite"
	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// Config is where a node keeps things. Both directories belong to one mesh
// (`<state>/<mesh>` and `<runtime>/<mesh>`).
type Config struct {
	StateDir     string // node.key, warren.db, journal.log
	RuntimeDir   string // sockets
	Log          *slog.Logger
	Now          func() time.Time
	StoreOptions store.Options
	RequestHold  string
	// Admit, if set, is asked about a key that wants to join (direction
	// "in") or a node this one is joining (direction "out"); see
	// docs/admission-api.md. It returns the verdicts of the plugins.
	Admit func(ctx context.Context, c admission.Check) []admission.Verdict
	// RefuseRequest, if set, is asked about every request from another member
	// before it is committed; a non-empty answer refuses it (`not-accepted`)
	// with that reason.
	RefuseRequest func(object.Object) string
	// Guard sets the lockout guard windows.
	Guard receive.GuardOptions
}

// Node is a running Warren node.
type Node struct {
	cfg      Config
	log      *slog.Logger
	key      *nodekey.Key
	db       *store.Store
	engine   *receive.Engine
	peer     *peer.Node
	invites  *invite.Book
	pinned   map[routeKey]string
	kick     chan struct{}        // a link reported routes (every non-nil report while it is up): look at the routes now, not at the next tick
	reported map[routeKey]bool    // routes the links reported, under mu
	learnMu  sync.Mutex           // one learnRoute at a time
	learned  []learnedRoute       // routes back to the nodes this one sponsored, under mu
	asked    map[string]time.Time // when each member was last asked for its routes, under mu
	// askedView is the member view every member up was last asked under, under mu.
	askedView *member.View
	// beforeLearnLock, for tests, runs in learnRoute before the learn lock.
	beforeLearnLock atomic.Pointer[func()]
	// inSetRoutes, for tests, runs at the top of setRoutes, which a link's
	// request goroutine calls (also, as the link closes, with nil routes).
	inSetRoutes atomic.Pointer[func(rs []linkapi.Route)]
	joins       chan struct{} // admission checks running at once
	// afterSponsor, for tests, runs once the endorsement for a join that
	// spent an invite was signed (or failed to be), before the answer.
	afterSponsor func(peer.JoinRequest, error)

	mu     sync.Mutex
	links  map[string]*link
	routes map[routeKey]*routeState
	closed bool

	// ctx ends with Close; every goroutine the node starts runs under it
	// (joined with the caller's context) and is counted in wg, which Close
	// waits on before it closes the store. Add is made under mu, and only
	// while closed is false.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// spawn runs f in a goroutine Close waits for. It reports false, without
// running f, once Close has begun.
func (n *Node) spawn(f func()) bool {
	if !n.enter() {
		return false
	}
	joined.Go(&n.wg, f)
	return true
}

// enter counts one more piece of work Close waits for; the caller calls
// n.wg.Done when it ends. False once Close has begun.
func (n *Node) enter() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return false
	}
	n.wg.Add(1)
	return true
}

// under returns ctx ended also when the node closes.
func (n *Node) under(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(n.ctx, cancel) // own:ok cancels a context, no connection is involved
	return ctx, func() { stop(); cancel() }
}

type link struct {
	id, program string
	srv         *linkapi.Server
	ln          net.Listener
	stop        context.CancelFunc
}

type routeKey struct{ link, address string }

type routeState struct {
	name     string
	key      string // the key that answered on this route, "" if unknown
	next     time.Time
	failedAt time.Time // last failed stream dial, cleared by a successful dial or stream
	back     time.Duration
	status   string // "", "no warren", "not member", "up", "lost", "self", "link down"
	inflight bool
}

type linkCtx struct{}

// Open loads (or makes) the node's key and opens its store.
func Open(cfg Config) (*Node, error) {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.RuntimeDir, 0o700); err != nil {
		return nil, err
	}
	k, err := nodekey.Load(filepath.Join(cfg.StateDir, "node.key"))
	if err != nil {
		return nil, err
	}
	opts := cfg.StoreOptions
	opts.Self, opts.Now = k.Fingerprint(), cfg.Now
	db, err := store.Open(cfg.StateDir, opts)
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, log: cfg.Log, key: k, db: db, links: map[string]*link{}, routes: map[routeKey]*routeState{}, pinned: map[routeKey]string{}, reported: map[routeKey]bool{}, asked: map[string]time.Time{}, joins: make(chan struct{}, 4), kick: make(chan struct{}, 1)}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	fail := func(err error) (*Node, error) {
		_ = db.Close()
		return nil, err
	}
	if n.engine, err = receive.Open(db, k, receive.Options{Now: cfg.Now, RefuseRequest: cfg.RefuseRequest, RequestHold: cfg.RequestHold, Guard: cfg.Guard}); err != nil {
		return fail(err)
	}
	if n.peer, err = peer.New(n.engine, k, peer.Options{Admit: n.admit, Sponsoring: n.sponsoring, Joined: n.learnRoute, Routes: n.sharedRoutes}); err != nil {
		return fail(err)
	}
	rows, err := db.Invites()
	if err != nil {
		return fail(err)
	}
	var pending []invite.Pending
	for _, data := range rows {
		var p invite.Pending
		if json.Unmarshal([]byte(data), &p) == nil {
			pending = append(pending, p)
		}
	}
	var routes []pinnedRoute
	if raw, _, err := db.Meta(joinRouteMeta); err != nil {
		return fail(err)
	} else if raw != "" {
		if err := json.Unmarshal([]byte(raw), &routes); err != nil {
			return fail(err)
		}
		for _, r := range routes {
			n.pinned[routeKey{r.Link, r.Address}] = r.Sponsor
		}
	}
	if raw, _, err := db.Meta(learnedRouteMeta); err != nil {
		return fail(err)
	} else if raw != "" {
		n.learned = n.loadLearned(raw)
	}
	n.pruneLearned()

	n.invites = invite.NewDurableBook(pending, cfg.Now, func(list []invite.Pending) error {
		rows := make(map[string]string, len(list))
		for _, p := range list {
			b, _ := json.Marshal(p)
			rows[p.Hash] = string(b)
		}
		return db.SaveInvites(rows)
	})
	return n, nil
}

// Close closes the links and the store. The node must not be used after.
// It is safe to call more than once and concurrently: every call returns
// after the first has finished. It must not be called from a goroutine the
// node started.
func (n *Node) Close() error {
	n.closeOnce.Do(func() { n.closeErr = n.close() })
	return n.closeErr
}

func (n *Node) close() error {
	n.mu.Lock()
	n.closed = true
	links := n.links
	n.links = map[string]*link{}
	n.mu.Unlock()
	// End everything the node started and wait for it before the store
	// goes: a pass still running would use a closed store.
	n.cancel()
	for _, l := range links {
		l.close()
	}
	n.wg.Wait()
	n.peer.Wait()
	return n.db.Close()
}

// Key is the node's key.
func (n *Node) Key() *nodekey.Key { return n.key }

// Self is the node key's fingerprint.
func (n *Node) Self() string { return n.key.Fingerprint() }

// Store is the node's object store.
func (n *Node) Store() *store.Store { return n.db }

// Engine is the receive engine: membership, requests, local publishing.
func (n *Node) Engine() *receive.Engine { return n.engine }

// Peer is the peer engine: sessions, sync, remote operator paths.
func (n *Node) Peer() *peer.Node { return n.peer }

// Mesh is the mesh id, or "" before init or join.
func (n *Node) Mesh() string { return n.engine.State().Mesh }

// SetPeerHandler adds endpoints to every peer session (the directory).
func (n *Node) SetPeerHandler(f func(key string) http.Handler) { n.peer.SetHandler(f) }

// SetStreamHandler sets who takes stream channels.
func (n *Node) SetStreamHandler(h peer.StreamHandler) { n.peer.SetStreamHandler(h) }

// MatchServicePeer evaluates the service selectors in this node's view.
func (n *Node) MatchServicePeer(key string, p selector.Peer, pin string, rules selector.PeerRules, inbound bool) (bool, string) {
	return n.engine.MatchServicePeer(key, p, pin, rules, inbound)
}

// CheckServicePeer is MatchServicePeer that also says whether a refusal waits
// only on claims or endorsements that may still arrive.
func (n *Node) CheckServicePeer(key string, p selector.Peer, pin string, rules selector.PeerRules, inbound bool) (bool, string, bool) {
	return n.engine.CheckServicePeer(key, p, pin, rules, inbound)
}

// ServiceFactsChanged signals a possible change in membership or selector facts.
func (n *Node) ServiceFactsChanged() <-chan struct{} { return n.engine.State().Changed }

// Name is this node's name in the mesh, or "".
func (n *Node) Name() string { return n.NameOf(n.Self()) }

// NameOf is the name of an active member, or "" (also for a name that more
// than one active member holds).
func (n *Node) NameOf(key string) string {
	view := n.engine.State().Members
	if !view.Active(key) {
		return ""
	}
	return view.Name(key)
}

// KeyOf is the key of the active member called name, or "".
func (n *Node) KeyOf(name string) string {
	view := n.engine.State().Members
	if holders := view.NameHolders(name); len(holders) == 1 && view.Active(holders[0]) {
		return holders[0]
	}
	return ""
}

// Member is one key of the mesh as this node sees it.
type Member struct {
	Key    string `json:"key"`
	Name   string `json:"name"`
	Active bool   `json:"active"`
	Left   bool   `json:"left"`
}

// Members lists the reachable keys.
func (n *Node) Members() []Member {
	view := n.engine.State().Members
	out := []Member{}
	for _, key := range view.Keys() {
		out = append(out, Member{Key: key, Name: view.Name(key), Active: view.Active(key), Left: view.Left(key)})
	}
	return out
}

// Init makes a new mesh with this node, called name, as its first member.
func (n *Node) Init(name string) error {
	if mesh := n.Mesh(); mesh != "" {
		return errors.New("this node is already in mesh " + mesh)
	}
	return n.engine.Genesis(name)
}

// Invite issues an invite for a new node (name may be empty: the joiner's
// own name) reachable back through the link called id.
func (n *Node) Invite(name, id string, ttl time.Duration) (invite.Code, error) {
	code, err := n.inviteRoute(name, id)
	if err != nil {
		return invite.Code{}, err
	}
	return n.invites.Issue(code, ttl)
}

func (n *Node) inviteRoute(name, id string) (invite.Code, error) {
	st := n.engine.State()
	if st.Mesh == "" || !st.Members.Active(n.Self()) || st.Departing {
		return invite.Code{}, errors.New("not an active member of a mesh")
	}
	n.mu.Lock()
	l := n.links[id]
	n.mu.Unlock()
	if l == nil {
		return invite.Code{}, fmt.Errorf("no link %q", id)
	}
	self, up := l.srv.Up()
	if !up || self.Address == "" {
		return invite.Code{}, fmt.Errorf("link %q has no advertised address", id)
	}
	return invite.Code{Mesh: st.Mesh, Node: name, Component: id, Address: self.Address, Inviter: n.Self()}, nil
}

// BurrowInvite returns the same invitation and authenticated redemption for
// repeated calls with the same operator-held secret.
func (n *Node) BurrowInvite(name, id, secret string) (invite.Code, invite.Pending, error) {
	c, err := n.inviteRoute(name, id)
	if err != nil {
		return invite.Code{}, invite.Pending{}, err
	}
	c.Secret = secret
	p, err := n.invites.Ensure(c)
	return c, p, err
}

func (n *Node) BurrowRedemption(secret string) (invite.Pending, bool) { return n.invites.Find(secret) }

func (n *Node) FinishBurrow(secret string) error { return n.invites.Finish(secret) }

// AddLink serves the link API of the Link called id on link.sock in dir, the
// directory of the program that fills the role. The plugin's dial.sock is
// expected beside it. An existing link of that id is replaced. The optional
// sections are the Link's config, then its shared section.
func (n *Node) AddLink(ctx context.Context, id, program, dir string, sections ...json.RawMessage) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	sock := filepath.Join(dir, "link.sock")
	n.RemoveLink(id)
	ln, err := fsutil.ListenUnix(sock)
	if err != nil {
		return "", err
	}
	// The sessions answered on the link run over it (peer.SessionLinks).
	ctx, stop := n.under(peer.WithVia(context.WithValue(ctx, linkCtx{}, [2]string{id, program}), id))
	srv := linkapi.New(id, filepath.Join(dir, "dial.sock"), linkapi.Handlers{
		Routes: func(rs []linkapi.Route) { n.setRoutes(id, rs) },
		// The requests that call Routes and Incoming are counted: Close
		// closes the links first, which ends the held ones, then waits.
		Wrap: func(h http.Handler) http.Handler {
			return joined.Handler(&n.wg, n.enter, h, upgrade.ErrorHandler(http.StatusServiceUnavailable, "not-available", "shutting down"))
		},
		Incoming: func(c *own.Conn, addr string, done func()) {
			if !n.spawn(func() { n.peer.Incoming(ctx, c, addr, done) }) {
				done()
				_ = c.Close()
			}
		},
	}, sections...)
	l := &link{id: id, program: program, srv: srv, ln: ln, stop: stop}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		l.close()
		return "", errors.New("mesh: node closed")
	}
	n.links[id] = l
	n.mu.Unlock()
	if !n.spawn(func() { _ = srv.Serve(ctx, ln) }) {
		n.RemoveLink(id)
		return "", errors.New("mesh: node closed")
	}
	return sock, nil
}

func (l *link) close() {
	l.stop()
	_ = l.srv.Close()
	_ = l.ln.Close()
}

// RemoveLink stops serving a link and forgets its routes.
func (n *Node) RemoveLink(id string) {
	n.mu.Lock()
	l := n.links[id]
	delete(n.links, id)
	for k := range n.routes {
		if k.link == id {
			delete(n.routes, k)
		}
	}
	for k := range n.reported {
		if k.link == id {
			delete(n.reported, k)
		}
	}
	n.mu.Unlock()
	if l != nil {
		l.close()
	}
}

// Links is the link servers by Link name.
func (n *Node) Links() map[string]*linkapi.Server {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make(map[string]*linkapi.Server, len(n.links))
	for k, v := range n.links {
		out[k] = v.srv
	}
	return out
}

func (n *Node) link(id string) *link {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.links[id]
}

func (n *Node) setRoutes(id string, rs []linkapi.Route) {
	if hook := n.inSetRoutes.Load(); hook != nil {
		(*hook)(rs)
	}
	n.pruneLearned() // before mu: it takes the learn lock first
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.links[id] == nil {
		return
	}
	for k := range n.reported {
		if k.link == id {
			delete(n.reported, k)
		}
	}
	for _, r := range rs {
		n.reported[routeKey{id, r.Address}] = true
	}
	if rs != nil {
		select {
		case n.kick <- struct{}{}:
		default:
		}
		// The link is up (nil says it went down): its routes that were
		// found with it down are not known to be anything yet, until
		// their next look.
		for k, st := range n.routes {
			if k.link == id && st.status == "link down" {
				st.status = ""
			}
		}
	}
	keep := map[routeKey]bool{}
	for k, key := range n.pinned {
		if k.link != id {
			continue
		}
		keep[k] = true
		if n.routes[k] == nil {
			n.routes[k] = &routeState{key: key}
		}
	}
	for _, r := range n.learned {
		k := routeKey{r.Link, r.Address}
		if k.link != id {
			continue
		}
		keep[k] = true
		if n.routes[k] == nil {
			n.routes[k] = &routeState{name: r.Name} // the key is learned by asking
		}
	}
	for _, r := range rs {
		k := routeKey{id, r.Address}
		keep[k] = true
		if st := n.routes[k]; st != nil {
			st.name = r.Name
			continue
		}
		n.routes[k] = &routeState{name: r.Name}
	}
	for k := range n.routes {
		if k.link == id && !keep[k] {
			delete(n.routes, k)
		}
	}
}

// Run dials routes, keeps channels to members and runs the store's periodic
// maintenance until ctx ends.
func (n *Node) Run(ctx context.Context) {
	// The loop is a counted goroutine of the node (Close ends it and waits
	// for it); Run only blocks until it has ended. Run is not counted
	// itself: its caller's frames are the caller's own.
	done := make(chan struct{})
	if !n.spawn(func() {
		defer close(done)
		n.run(ctx)
	}) {
		return
	}
	<-done
}

func (n *Node) run(ctx context.Context) {
	ctx, cancel := n.under(ctx)
	defer cancel()
	n.spawn(func() {
		if err := n.peer.Run(ctx); err != nil && ctx.Err() == nil {
			n.log.Error("receive maintenance stopped", "err", err)
		}
	})
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		n.dialRound(ctx)
		select {
		case <-t.C:
		case <-n.kick:
		case <-ctx.Done():
			return
		}
	}
}

func (n *Node) dialRound(ctx context.Context) {
	n.pruneLearned()
	st := n.engine.State()
	if st.Mesh == "" || st.Departing || !st.Members.Active(n.Self()) {
		return
	}
	now := n.cfg.Now()
	n.mu.Lock()
	var todo []routeKey
	for k, rs := range n.routes {
		if rs.inflight || now.Before(rs.next) {
			continue
		}
		rs.inflight = true
		todo = append(todo, k)
	}
	n.mu.Unlock()
	for _, k := range todo {
		if !n.spawn(func() { n.dialPeer(ctx, k) }) {
			return
		}
	}
	n.askRoutes(ctx)
}

func (n *Node) backoff(k routeKey, status string, member bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	st := n.routes[k]
	if st == nil {
		return
	}
	st.inflight = false
	st.status = status
	lo, hi := 30*time.Second, 10*time.Minute
	if member {
		lo, hi = time.Second, 30*time.Second
	}
	if st.back < lo {
		st.back = lo
	} else {
		st.back = min(st.back*2, hi)
	}
	st.next = n.cfg.Now().Add(st.back)
}

// dialPeer learns which key a route leads to, and keeps a peer session to it
// unless another route (or the other side's dial) already carries one.
func (n *Node) dialPeer(ctx context.Context, k routeKey) {
	l := n.link(k.link)
	n.mu.Lock()
	st := n.routes[k]
	if st == nil || l == nil {
		if st != nil {
			st.inflight = false
		}
		n.mu.Unlock()
		return
	}
	key := st.key
	n.mu.Unlock()
	if !linkUp(l) {
		// The link's program is stopped or has not come up: the route
		// carries nothing and is not dialled. It stays (a pinned or learned
		// route outlives its link's program) and is looked at again at the
		// next round, or when its backoff ends if that is later, so a link
		// that goes down and up does not cut a long backoff short. A restart
		// brings the link back within a fraction of a second, and the first
		// dial after it should not wait a second more.
		n.mu.Lock()
		if st := n.routes[k]; st != nil {
			st.inflight, st.status = false, "link down"
			st.next = later(st.next, n.cfg.Now())
		}
		n.mu.Unlock()
		return
	}
	view := n.engine.State().Members
	if key == "" {
		var err error
		if key, err = n.peer.Identify(ctx, l.srv, k.address); err != nil {
			// Silence is no evidence: a node that is offline or asleep, or a
			// link of ours that is down, looks the same. The route stays and
			// backs off (at most one probe in 10 minutes).
			n.backoff(k, "no warren", false)
			return
		}
		if key == n.Self() {
			// An address that leads back here is no route to anyone.
			if n.dropLearned(k, func(learnedRoute) bool { return true }, "leads to this node") {
				return
			}
			n.backoff(k, "self", false)
			return
		}
		n.mu.Lock()
		if st := n.routes[k]; st != nil {
			st.key, st.failedAt = key, time.Time{}
		}
		n.mu.Unlock()
	}
	if n.checkLearned(k, key) {
		return
	}
	if n.peer.PeerClient(key) != nil {
		// Another route, or the other side's own dial, carries the session.
		n.wait(k, "up")
		return
	}
	s, err := n.peer.Connect(peer.WithVia(ctx, k.link), l.srv, k.address, key)
	if err != nil {
		n.mu.Lock()
		if st := n.routes[k]; st != nil && (!view.Active(key) || errors.Is(err, peer.ErrKeyMismatch)) {
			// The key is not an active member (any more), or the far side
			// authenticated as another key: the address changed hands. Ask
			// it again next time (and check what a learned route
			// was learned for). A dial that just failed says nothing of the
			// kind, and keeps the key and the member backoff.
			st.key = ""
		}
		n.mu.Unlock()
		n.log.Debug("peer open failed", "route", k.link+":"+k.address, "err", err)
		n.backoff(k, "not member", view.Active(key))
		return
	}
	n.mu.Lock()
	if current := n.routes[k]; current != nil {
		// Failed dials may have grown the delay far past what a redial
		// after this session may use.
		current.status, current.back = "up", min(current.back, 30*time.Second)
		if current == st && current.key == key {
			current.failedAt = time.Time{}
		}
	}
	n.mu.Unlock()
	upAt := time.Now() // monotonic: the lifetime is not a wall clock step
	n.log.Info("peer channel up", "peer", n.NameOf(key), "route", k.link+":"+k.address)
	select {
	case <-s.Done():
	case <-ctx.Done():
		s.Close()
	}
	n.log.Info("peer channel down", "peer", n.NameOf(key))
	n.mu.Lock()
	if st := n.routes[k]; st != nil {
		// The side that dialled redials at once after a session that
		// lasted (a lockout guard closes the principal's channels when it
		// becomes ready); a failing redial backs off from a
		// second. A session that dies young keeps the growing backoff, so
		// a peer that opens and drops sessions is not redialled in a loop.
		// Only the side that closed a session for a guard knows it was
		// one: when the principal dialled, it sees an ordinary close, may
		// back off up to 30 s and still reaches the target well inside the
		// 120 s confirm window (no wire change tells it).
		st.inflight, st.status = false, "lost"
		var immediate bool
		st.back, immediate = redialPlan(s.GuardClosed(), time.Since(upAt), st.back)
		st.next = n.cfg.Now()
		if !immediate {
			st.next = st.next.Add(st.back)
		}
	}
	n.mu.Unlock()
}

// redialPlan decides about the redial of a session that ended: at once after
// one that lasted or was closed for a guard, else after a delay that grows
// from the route's last one.
func redialPlan(guardClosed bool, lived, back time.Duration) (time.Duration, bool) {
	if guardClosed || lived > redialAfter {
		return time.Second, true
	}
	return min(max(back*2, time.Second), 30*time.Second), false
}

// redialAfter is how long a session must have lasted to be redialled at once.
const redialAfter = 5 * time.Second

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// wait leaves a route alone for a second without growing its backoff.
func (n *Node) wait(k routeKey, status string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if st := n.routes[k]; st != nil {
		st.inflight, st.status = false, status
		st.next = n.cfg.Now().Add(time.Second)
	}
}

// PeerClient returns an HTTP client over a peer session with key, in either
// dialling direction.
func (n *Node) PeerClient(key string) *http.Client { return n.peer.PeerClient(key) }

// PeersUp is the keys with a peer session up.
func (n *Node) PeersUp() []string { return n.peer.PeersUp() }

// RouteTo is the first route a new channel to key tries (routesTo), if any.
func (n *Node) RouteTo(key string) (id, address string, ok bool) {
	rs := n.routesTo(key)
	if len(rs) == 0 {
		return "", "", false
	}
	return rs[0].link, rs[0].address, true
}

const streamRouteRetryAfter = 30 * time.Second

// routesTo is the routes that led to key on a link that is up, in the order
// a new channel tries them: a route on a link that a session with key runs
// over first, then one that is up. Among otherwise equal routes, those with
// a recent failed stream dial come last. Link and address break ties.
func (n *Node) routesTo(key string) []routeKey {
	via := n.peer.SessionLinks(key)
	up := n.linksUp()
	type ranked struct {
		k    routeKey
		rank int
	}
	var rs []ranked
	n.mu.Lock()
	now := n.cfg.Now()
	for k, st := range n.routes {
		if st.key != key || !up[k.link] {
			continue
		}
		rank := 0
		if slices.Contains(via, k.link) {
			rank += 4
		}
		if st.status == "up" {
			rank += 2
		}
		if st.failedAt.IsZero() || !now.Before(st.failedAt.Add(streamRouteRetryAfter)) {
			rank++
		}
		rs = append(rs, ranked{k, rank})
	}
	n.mu.Unlock()
	slices.SortFunc(rs, func(a, b ranked) int {
		if c := b.rank - a.rank; c != 0 {
			return c
		}
		if c := strings.Compare(a.k.link, b.k.link); c != 0 {
			return c
		}
		return strings.Compare(a.k.address, b.k.address)
	})
	out := make([]routeKey, len(rs))
	for i, r := range rs {
		out[i] = r.k
	}
	return out
}

// linksUp is the links that are up, by id.
func (n *Node) linksUp() map[string]bool {
	n.mu.Lock()
	links := make([]*link, 0, len(n.links))
	for _, l := range n.links {
		links = append(links, l)
	}
	n.mu.Unlock()
	up := make(map[string]bool, len(links))
	for _, l := range links {
		up[l.id] = linkUp(l)
	}
	return up
}

func linkUp(l *link) bool {
	_, up := l.srv.Up()
	return up
}

// OpenStream opens a new channel to member key on a direct route and sends a
// stream open with hdr; on 101 it returns the stream connection. It tries the
// routes in the order of routesTo and goes on to the next on a peer.RouteError,
// which means the dial failed before the open was sent.
func (n *Node) OpenStream(ctx context.Context, key string, hdr http.Header) (*own.Conn, error) {
	rs := n.routesTo(key)
	if len(rs) == 0 {
		// The session may be the other side's dial: this node's own routes
		// are then not identified yet. Do it now.
		n.identifyRoutes(ctx)
		rs = n.routesTo(key)
	}
	if len(rs) == 0 {
		return nil, &upgrade.Error{Status: 502, Code: "offline", Detail: "no direct route to " + n.NameOf(key)}
	}
	var last error
	tried := 0
	for _, k := range rs {
		n.mu.Lock()
		l, st := n.links[k.link], n.routes[k]
		current := l != nil && st != nil && st.key == key
		n.mu.Unlock()
		if !current {
			continue
		}
		tried++
		c, err := n.peer.OpenStream(peer.WithVia(ctx, k.link), l.srv, k.address, key, hdr)
		var re *peer.RouteError
		dialFailed := errors.As(err, &re)
		if err == nil || dialFailed {
			n.mu.Lock()
			if n.routes[k] == st && st.key == key && n.links[k.link] == l {
				if err == nil {
					st.failedAt = time.Time{}
				} else if ctx.Err() == nil {
					st.failedAt = n.cfg.Now()
				}
			}
			n.mu.Unlock()
		}
		if err == nil {
			return c, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if dialFailed {
			last = fmt.Errorf("%s:%s: %w", k.link, k.address, err)
			continue
		}
		var ue *upgrade.Error
		if errors.As(err, &ue) {
			return nil, ue
		}
		return nil, &upgrade.Error{Status: 502, Code: "offline", Detail: err.Error()}
	}
	if last == nil {
		return nil, &upgrade.Error{Status: 502, Code: "offline", Detail: "no direct route to " + n.NameOf(key)}
	}
	return nil, &upgrade.Error{Status: 502, Code: "offline", Detail: fmt.Sprintf("%d routes tried, the last: %v", tried, last)}
}

// identifyRoutes learns the key behind every route that has none yet.
func (n *Node) identifyRoutes(ctx context.Context) {
	n.mu.Lock()
	var todo []routeKey
	for k, st := range n.routes {
		if st.key == "" {
			todo = append(todo, k)
		}
	}
	n.mu.Unlock()
	for _, k := range todo {
		l := n.link(k.link)
		if l == nil || !linkUp(l) {
			continue
		}
		key, err := n.peer.Identify(ctx, l.srv, k.address)
		if err != nil || key == n.Self() {
			continue
		}
		n.mu.Lock()
		if st := n.routes[k]; st != nil && st.key == "" {
			st.key, st.failedAt = key, time.Time{}
		}
		n.mu.Unlock()
	}
}

// Route describes a route for status.
type Route struct {
	Link    string `json:"link"`
	Name    string `json:"name"`
	Address string `json:"address"`
	Member  string `json:"member,omitempty"`
	Status  string `json:"status"`
}

// Routes is every known route.
func (n *Node) Routes() []Route {
	up := n.linksUp()
	n.mu.Lock()
	out := []Route{}
	for k, st := range n.routes {
		out = append(out, Route{Link: k.link, Name: st.name, Address: k.address, Member: st.key, Status: st.status})
	}
	n.mu.Unlock()
	for i := range out {
		// Link liveness comes from the snapshot. A probe that saw the link
		// down can race with a reconnect and store an outdated status.
		if !up[out[i].Link] {
			out[i].Status = "link down"
		} else if out[i].Status == "link down" {
			out[i].Status = ""
		}
		if out[i].Member != "" {
			out[i].Member = n.NameOf(out[i].Member)
		}
	}
	slices.SortFunc(out, func(a, b Route) int {
		if c := strings.Compare(a.Link, b.Link); c != 0 {
			return c
		}
		return strings.Compare(a.Address, b.Address)
	})
	return out
}
