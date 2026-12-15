// Package peer hosts the peer protocol over raw link pipes. It
// provides authenticated sessions independently of the daemon and control API.
package peer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/h2c"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Link is the dialing part of the link contract.
type Link interface {
	// Dial returns a channel that the caller owns.
	Dial(context.Context, string) (*own.Conn, error)
}

var _ Link = (*linkapi.Server)(nil)

// JoinRequest contains the authenticated facts passed to local admission.
// Address is where the channel came from on the link; Advertised is the
// address the joiner says it can be reached at on that link ("" if none).
type JoinRequest struct {
	Key, Mesh, Name, Secret, Address, Advertised string
}

// Options sets the initial link policy and the host's admission hook.
type Options struct {
	DialOnly bool
	NoRelay  bool
	Admit    func(context.Context, JoinRequest) (via string, err error)
	// Sponsoring, if set, is asked right before the sponsor signs the
	// endorsement for a key Admit let in by any way but "member" (a member
	// asking again). An error refuses the join as unavailable, so the key
	// may retry. Otherwise done is called with the signing's result before
	// the answer is sent.
	Sponsoring func(JoinRequest) (done func(error), err error)
	// Joined, if set, is told about every join this node answered with a
	// proof, after the endorsement was signed. ctx is the channel's.
	Joined func(ctx context.Context, req JoinRequest)
	// Routes, if set, is asked for the routes this node shares with the
	// member asker (GET /v1/peer/routes); see SharedRoute.
	Routes func(asker string) []SharedRoute
}

// Node pairs pipes, serves exports and pulls into one receiving engine.
type Node struct {
	engine     *receive.Engine
	key        *nodekey.Key
	admit      func(context.Context, JoinRequest) (string, error)
	sponsoring func(JoinRequest) (func(error), error)
	joined     func(context.Context, JoinRequest)
	routes     func(string) []SharedRoute
	storeEpoch string
	preauth    chan struct{}
	// openSpent is the bytes of large open bodies (above openFreeBytes)
	// being read or answered before the opener is proved: at most
	// openBudget.
	openSpent atomic.Int64
	// acceptTimeout is acceptHandshakeTimeout; tests shorten it.
	acceptTimeout time.Duration
	// pings is how a session's pipes probe a silent peer; tests shorten it.
	pings h2c.Pings

	mu                    sync.Mutex
	listen, relay         bool
	hostListen, hostRelay bool
	policy                uint64
	changed               chan struct{}
	sessions              map[sessionKey]*Session
	pulling               map[string]chan struct{}
	leaveUploads          map[string]leaveUpload
	streams               StreamHandler
	lost                  map[string]chan struct{}
	extra                 func(key string) http.Handler
	manage                ManageHandler

	// dmu guards direct, the count of sessions per key: the engine's
	// direct-channel check, which must not take mu.
	dmu    sync.Mutex
	direct map[string]int

	// lifeMu guards closing; wg counts the goroutines the node started
	// that use its engine (sessions, pulls, stream handlers). Wait
	// refuses new ones and joins them.
	lifeMu  sync.Mutex
	closing bool
	wg      sync.WaitGroup
	spawned atomic.Int64 // goroutines spawn started, for tests that show nothing was started
}

// spawn runs f in a goroutine the node waits for in Wait. It reports false,
// without running f, once Wait has begun.
func (n *Node) spawn(f func()) bool {
	if !n.enter() {
		return false
	}
	n.spawned.Add(1)
	joined.Go(&n.wg, f)
	return true
}

// enter counts one more piece of work Wait joins; the caller calls n.wg.Done
// when it ends. False once Wait has begun.
func (n *Node) enter() bool {
	n.lifeMu.Lock()
	defer n.lifeMu.Unlock()
	if n.closing {
		return false
	}
	n.wg.Add(1)
	return true
}

// counted makes each request of h count as work Wait joins.
func (n *Node) counted(h http.Handler) http.Handler {
	return joined.Handler(&n.wg, n.enter, h, upgrade.ErrorHandler(http.StatusServiceUnavailable, "not-available", "shutting down"))
}

// Wait refuses new session work and returns once every goroutine the node
// started has returned. The contexts it was given must be done first: a
// session ends with its context. Safe to call more than once.
func (n *Node) Wait() {
	n.lifeMu.Lock()
	n.closing = true
	n.lifeMu.Unlock()
	n.wg.Wait()
}

// run is spawn for a session's goroutine: when the node is waiting, the
// session closes instead.
func (s *Session) run(f func()) {
	if !s.node.spawn(f) {
		s.Close()
	}
}

type sessionKey struct {
	key     string
	inbound bool
}

// New attaches a transport to an engine with the same node key.
func New(engine *receive.Engine, key *nodekey.Key, opt Options) (*Node, error) {
	if key == nil || key.Fingerprint() != engine.Self() {
		return nil, errors.New("peer: key does not match the engine")
	}
	epoch, err := engine.Store().Epoch()
	if err != nil {
		return nil, err
	}
	n := &Node{
		engine: engine, key: key, admit: opt.Admit, sponsoring: opt.Sponsoring, joined: opt.Joined, routes: opt.Routes, preauth: make(chan struct{}, maxPreauth),
		acceptTimeout: acceptHandshakeTimeout, pings: sessionPings, lost: map[string]chan struct{}{},
		storeEpoch: epoch, hostListen: !opt.DialOnly, hostRelay: !opt.NoRelay,
		changed: make(chan struct{}), sessions: map[sessionKey]*Session{}, pulling: map[string]chan struct{}{},
		leaveUploads: map[string]leaveUpload{},
	}
	if value, ok, err := engine.Store().Meta(relayGenerationKey); err != nil {
		return nil, err
	} else if ok {
		if n.policy, err = strconv.ParseUint(value, 10, 64); err != nil {
			return nil, err
		}
	}
	if err := n.refreshPolicy(); err != nil {
		return nil, err
	}
	engine.SetDirectChannel(n.hasDirect)
	return n, nil
}

// sessionPings: a pipe silent for 2 s pings, and a ping unanswered for 4 s
// ends it, so a dead peer is declared in about 6 s. The timeout is generous
// because the answer can queue behind a sync page on a slow link.
var sessionPings = h2c.Pings{Send: 2 * time.Second, Timeout: 4 * time.Second}

// lostChan is closed when the last session with key ends from loss. A stream
// takes it before its channel exists, so a loss in between is not missed.
func (n *Node) lostChan(key string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	ch := n.lost[key]
	if ch == nil {
		ch = make(chan struct{})
		n.lost[key] = ch
	}
	return ch
}

const relayGenerationKey = "relay-generation"

// Even generations relay the mesh. Odd ones export only local and caller rows.
func (n *Node) setRelay(relay bool) error {
	if relay != (n.policy%2 == 0) {
		next := n.policy + 1
		_, err := n.engine.Store().Commit(&store.Mutation{Meta: map[string]string{
			relayGenerationKey: strconv.FormatUint(next, 10),
		}})
		if err != nil {
			return err
		}
		n.policy = next
	}
	n.relay = relay
	return nil
}

// SetPolicy sets the host's additional restrictions on listen and relay.
func (n *Node) SetPolicy(listen, relay bool) error {
	n.mu.Lock()
	n.hostListen, n.hostRelay = listen, relay
	n.mu.Unlock()
	return n.refreshPolicy()
}

func (n *Node) refreshPolicy() error {
	n.mu.Lock()
	policyListen, policyRelay, err := n.engine.PeerSettings()
	if err != nil {
		n.mu.Unlock()
		return err
	}
	listen, relay := n.hostListen && policyListen, n.hostRelay && policyRelay
	changed := n.listen != listen || n.relay != relay
	if err := n.setRelay(relay); err != nil {
		n.mu.Unlock()
		return err
	}
	n.listen = listen
	var retire []*Session
	if changed {
		if !listen {
			for key, s := range n.sessions {
				if key.inbound {
					retire = append(retire, s)
				}
			}
		}
		close(n.changed)
		n.changed = make(chan struct{})
	}
	n.mu.Unlock()
	for _, s := range retire {
		s.Close()
	}
	return nil
}

// Run performs periodic receive maintenance for the host.
func (n *Node) Run(ctx context.Context) error {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			if err := n.engine.Sweep(); err != nil {
				return err
			}
		}
	}
}

// Session owns one parent pipe and at most one paired reverse pipe.
type Session struct {
	node        *Node
	id          sessionKey
	ctx         context.Context
	cancel      context.CancelFunc
	incarnation uint64
	parent      *own.Conn
	nonce       string
	via         string // the link the session runs over (WithVia), "" if not named
	// opened is the engine's elapsed clock when the session was
	// authenticated: a guard confirm counts only over a session opened
	// after the guard became ready.
	opened time.Duration
	// guardClosed says the target closed it at a guard's ready.
	guardClosed atomic.Bool

	// node.mu protects the pairing and close state.
	reverse     *own.Conn
	client      *http.Client
	clientReady chan struct{}
	closed      bool
	// ended is set (under node.mu) once a pipe of the session ended on its
	// own, so a later check for another live session skips this one.
	ended bool
	// peerEnded: a pipe read EOF or a reset, so the far node ended it.
	peerEnded atomic.Bool
}

func (s *Session) Key() string           { return s.id.key }
func (s *Session) Done() <-chan struct{} { return s.ctx.Done() }

// GuardClosed reports whether the session was closed for a lockout guard.
func (s *Session) GuardClosed() bool { return s.guardClosed.Load() }

// Close retires both pipes and invalidates their clients.
func (s *Session) Close() {
	n := s.node
	n.mu.Lock()
	if s.closed {
		n.mu.Unlock()
		return
	}
	s.closed = true
	if n.sessions[s.id] == s {
		delete(n.sessions, s.id)
		n.noteSession(s.id.key, -1)
	}
	reverse := s.reverse
	n.mu.Unlock()
	s.cancel()
	_ = s.parent.Close()
	if reverse != nil {
		_ = reverse.Close()
	}
}

// Client returns the pipe on which this node is the HTTP client.
func (s *Session) Client() *http.Client {
	s.node.mu.Lock()
	defer s.node.mu.Unlock()
	if s.closed {
		return nil
	}
	return s.client
}

type viaKey struct{}

// WithVia names link as the one the sessions opened or answered under ctx run
// over, for SessionLinks.
func WithVia(ctx context.Context, link string) context.Context {
	return context.WithValue(ctx, viaKey{}, link)
}

// SessionLinks is the links that the sessions up with key (as PeersUp counts
// them) run over, in either dialing direction, sorted.
func (n *Node) SessionLinks(key string) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for _, inbound := range []bool{false, true} {
		if s := n.sessions[sessionKey{key, inbound}]; s != nil && s.client != nil && s.via != "" && !slices.Contains(out, s.via) {
			out = append(out, s.via)
		}
	}
	slices.Sort(out)
	return out
}

// PeerClient returns an available client in either dialing direction.
func (n *Node) PeerClient(key string) *http.Client {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, inbound := range []bool{false, true} {
		if s := n.sessions[sessionKey{key, inbound}]; s != nil && s.client != nil {
			return s.client
		}
	}
	return nil
}

// pairedClient also covers the interval between a reverse acknowledgement
// reaching the dialler and the answerer publishing its HTTP client.
func (n *Node) pairedClient(ctx context.Context, key string) (*http.Client, error) {
	n.mu.Lock()
	var pairing *Session
	for _, inbound := range []bool{false, true} {
		s := n.sessions[sessionKey{key, inbound}]
		if s == nil {
			continue
		}
		if s.client != nil {
			client := s.client
			n.mu.Unlock()
			return client, nil
		}
		if s.reverse != nil {
			pairing = s
		}
	}
	n.mu.Unlock()
	if pairing != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-pairing.Done():
		case <-pairing.clientReady:
			if client := pairing.Client(); client != nil {
				return client, nil
			}
		}
	}
	return nil, receive.ErrNotMember
}

// setClient publishes the HTTP client over pipe c; node.mu is held. A
// session whose client pipe is gone can carry no request again, so it
// closes then, even while its pull waits for another session's sync and its
// other pipe stays up: else PeerClient would keep handing out the dead
// client and the dialler would see no reason to dial again. The pipe closes
// when the transport found it broken, its ping went unanswered or the far end
// closed it, so a healthy session is never closed here; and when Session.Close
// itself closes the pipe, which only repeats a close that is under way
// (Close is idempotent). The redial of a session that died young keeps its
// route's backoff. c is not moved afterwards: the transport closes it through
// this handle.
func (s *Session) setClient(c *own.Conn) *http.Client {
	s.noteEnd(c)
	client, gone := h2c.ConnClientPings(c, s.node.pings)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	s.client = client
	// Wait joins the watcher. Once Wait has begun the watcher is skipped:
	// the session ends with its context then, and refusing here must not
	// call Close, which locks the node mutex this caller holds.
	if s.node.enter() {
		joined.Go(&s.node.wg, func() {
			select {
			case <-gone:
				s.lostUnlessClosed()
				s.Close()
			case <-s.ctx.Done():
			}
		})
	}
	return client
}

// session registers the session for key, which keeps c as its parent pipe
// once the checks pass. A refused session leaves c to its owner.
func (n *Node) session(ctx context.Context, key string, inbound bool, c *own.Conn, nonce string) (*Session, error) {
	inc, _, allowed, _ := n.engine.Channel(key)
	if !allowed {
		return nil, receive.ErrNotMember
	}
	id := sessionKey{key, inbound}
	n.mu.Lock()
	defer n.mu.Unlock()
	if (inbound && !n.listen) || n.sessions[id] != nil || ctx.Err() != nil {
		return nil, errors.New("peer: session refused or already up")
	}
	// Both goroutines below are counted before the session is registered, so
	// a refusal leaves nothing to undo and nothing here locks the node mutex
	// again while it is held.
	if !n.enter() {
		return nil, errors.New("peer: session refused or already up")
	}
	n.wg.Add(1) // the second goroutine; the first count keeps Wait from returning
	ctx, cancel := context.WithCancel(ctx)
	via, _ := ctx.Value(viaKey{}).(string)
	s := &Session{node: n, id: id, ctx: ctx, cancel: cancel, parent: c.Keep(), nonce: nonce, via: via, incarnation: inc, clientReady: make(chan struct{}),
		opened: n.engine.Elapsed()}
	n.sessions[id] = s
	n.noteSession(key, 1)
	joined.Go(&n.wg, func() {
		<-ctx.Done()
		s.Close()
	})
	joined.Go(&n.wg, s.watch)
	return s, nil
}

func (s *Session) watch() {
	defer s.Close()
	n := s.node
	for {
		inc, _, allowed, changed := n.engine.Channel(s.id.key)
		if n.refreshPolicy() != nil {
			return
		}
		n.mu.Lock()
		policy, listen := n.changed, n.listen
		n.mu.Unlock()
		if !allowed || inc != s.incarnation || (s.id.inbound && !listen) {
			return
		}
		select {
		case <-s.ctx.Done():
			return
		case <-changed:
		case <-policy:
		}
	}
}

// noteEnd makes c record whether the far node ended it, before h2 uses it.
func (s *Session) noteEnd(c *own.Conn) {
	_ = c.Layer(func(under net.Conn) net.Conn { return &endNote{Conn: under, ended: &s.peerEnded} })
}

// endNote sees an EOF or a reset: the far kernel is alive and closed the pipe
// on purpose, so it is not a lost peer. A lost ping closes the pipe with no
// failed read, and a transport error (timeout, unreachable) is neither.
type endNote struct {
	net.Conn // own:ok a read observer in the view own.Layer swaps in, as TLS is
	ended    *atomic.Bool
}

func (e *endNote) note(err error) {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.Is(err, io.ErrClosedPipe) {
		e.ended.Store(true)
	}
}

func (e *endNote) Read(b []byte) (int, error) {
	n, err := e.Conn.Read(b)
	e.note(err)
	return n, err
}

func (e *endNote) Write(b []byte) (int, error) {
	n, err := e.Conn.Write(b)
	e.note(err)
	return n, err
}

// lostUnlessClosed runs when a pipe of the session ended. Unless this node
// closed the session or the far node ended the pipe, the peer is lost: its
// streams are reset, once no other session with the key is left. Marking the
// session ended and firing are one step under node.mu.
func (s *Session) lostUnlessClosed() {
	n := s.node
	n.mu.Lock()
	defer n.mu.Unlock()
	if s.closed || s.ended {
		return
	}
	s.ended = true
	if s.peerEnded.Load() {
		return
	}
	for _, inbound := range []bool{false, true} {
		if o := n.sessions[sessionKey{s.id.key, inbound}]; o != nil && o != s && !o.closed && !o.ended {
			return
		}
	}
	if ch := n.lost[s.id.key]; ch != nil {
		delete(n.lost, s.id.key)
		close(ch)
	}
}

func (s *Session) serve(c *own.Conn) {
	defer s.Close()
	s.noteEnd(c)
	_ = h2c.ServeConnPings(s.ctx, c, s.node.counted(http.HandlerFunc(s.servePeer)), s.node.pings)
	s.lostUnlessClosed()
}

func (s *Session) pull(client *http.Client) {
	defer s.Close()
	n := s.node
	key := s.id.key
	var slot chan struct{}
	for slot == nil {
		n.mu.Lock()
		wait := n.pulling[key]
		if wait == nil {
			slot = make(chan struct{})
			n.pulling[key] = slot
		}
		n.mu.Unlock()
		if wait != nil {
			select {
			case <-wait:
			case <-s.ctx.Done():
				return
			}
		}
	}
	defer func() {
		n.mu.Lock()
		delete(n.pulling, key)
		close(slot)
		n.mu.Unlock()
	}()
	_ = s.sync(client)
}
