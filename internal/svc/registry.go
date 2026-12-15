// Package svc is Warren's service layer: the services running on this node
// (their sockets and presence), the directory of every service in the mesh,
// and streams between services, local or across nodes.
//
// The daemon makes one Registry with New, calls Run, and tells it about the
// committed Services with Add, Remove and SetRunning.
package svc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/platform"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// Limits.
const (
	MaxStreamsPerPeer  = 256
	MaxStreamsPerLocal = 64
	MaxToSockets       = 256
	maxWatch           = 60 * time.Second
	// A member's directory is polled at most once per dirPollMin: an honest
	// member holds the poll until its list changes, so this only delays the
	// second of two changes less than a second apart, while a member that
	// answers at once (up to 4 MiB, each answer rebuilding to/ sockets)
	// gets one answer a second instead of a tight loop. An early answer
	// that changes nothing doubles the wait, up to dirPollMax; a change or
	// a poll that was held (at least half of dirPollWait, which an idle
	// honest member holds it for) sets it back.
	dirPollMin  = time.Second
	dirPollMax  = 30 * time.Second
	dirPollWait = 25 * time.Second
)

// Mesh is what the service layer needs of the node it runs on: names, the
// peer sessions that carry the directory, and stream channels.
type Mesh interface {
	// Name is this node's name, or "" outside a mesh.
	Name() string
	Self() string
	MatchServicePeer(key string, p selector.Peer, pin string, rules selector.PeerRules, inbound bool) (bool, string)
	CheckServicePeer(key string, p selector.Peer, pin string, rules selector.PeerRules, inbound bool) (ok bool, verified string, pending bool)
	ServiceFactsChanged() <-chan struct{}
	// NameOf and KeyOf translate between active members' keys and names.
	NameOf(key string) string
	KeyOf(name string) string
	// PeersUp lists the keys with a peer session; PeerClient calls one.
	PeersUp() []string
	PeerClient(key string) *http.Client
	// OpenStream opens a stream channel to a member on a direct route.
	OpenStream(ctx context.Context, key string, hdr http.Header) (*own.Conn, error)
	SetStreamHandler(h peer.StreamHandler)
	SetPeerHandler(f func(key string) http.Handler)
}

// Instance is the directory, inside a program's directory, of the one
// instance a program has while supervisors speak contract v1. The service
// listens on in.sock there.
const Instance = "i1"

// Config is what a Registry needs.
type Config struct {
	Node Mesh
	// RuntimeDir is <runtime>/<mesh>: programs live in programs/<program>,
	// operators in admin.
	RuntimeDir string
	Log        *slog.Logger
	// ResolveListen, if set, is asked at every delivery to a raw service:
	// it checks the service's listen path again against the file system as
	// it is now and returns the fully resolved path to dial, or an error to
	// refuse the stream.
	ResolveListen func(service, listen string) (string, error)
	ChildCurrent  func(name, uid, spec string) bool
	// Secrets, if set, serves the secrets endpoints of service.sock.
	Secrets SecretSource
}

// Entry is one service in the directory.
type Entry struct {
	key, child  string
	Address     string            `json:"address"`
	Name        string            `json:"name"`
	Node        string            `json:"node"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	Protocols   []string          `json:"protocols"`
	Up          bool              `json:"up"`
}

func (e Entry) facts() selector.Peer {
	return selector.Peer{Service: e.Name, Child: e.child, Labels: e.Labels, Protocols: e.Protocols}
}

// peerEntry is what a node publishes about one of its services.
type peerEntry struct {
	Child       string            `json:"child,omitempty"`
	Name        string            `json:"name"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	Protocols   []string          `json:"protocols"`
	Up          bool              `json:"up"`
}

type presence struct {
	protocols []string
	ended     chan struct{}
	reason    string
}

type local struct {
	childSpec       string // exact committed Child spec used to authorize delivery
	id              string
	child           *child
	spec            Spec
	dir             string
	in              *slots // streams opened to this service
	out             *slots // streams this service opened
	ln              net.Listener
	srv             *http.Server
	pres            *presence // unmanaged presence
	requirePresence bool
	instances       map[string]*presence
	current         string
	managed         bool
	run             bool // raw services: the supervisor says it runs
	noIn            bool // the last dial of in.sock failed; cleared by a presence or a dial that works
}

type remoteDir struct {
	services []peerEntry
}

// Registry is the service layer of one node.
type Registry struct {
	cfg  Config
	node Mesh
	log  *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc

	mu              sync.Mutex
	locals          map[string]*local
	children        map[string]*child
	childMu         sync.Mutex
	nextProbe       time.Time
	remote          map[string]*remoteDir // by member fingerprint
	pulling         map[string]bool
	peerIn          map[string]int // streams opened to us by a member
	peerOut         map[string]int // streams we opened to a member
	epoch           string         // this boot, so versions never repeat across restarts
	ver             uint64         // the directory as a whole
	localVer        uint64         // this node's own services, as peers see them
	changed         chan struct{}
	localChanged    chan struct{}
	adminSlots      *slots
	toMu            sync.Mutex
	tos             map[string]*toSock // guarded by toMu
	warned          map[string]bool
	closed          bool
	lastSelf        string
	pollMin         time.Duration // dirPollMin; tests shorten it
	pollMax         time.Duration
	pollWait        time.Duration // dirPollWait: how long a poll asks to be held
	retireMu        sync.Mutex
	retireQ         []*retireItem // retired directories waiting for removal
	retireBusy      string        // the tree being worked on
	retirePassNanos atomic.Int64  // time spent in passes, for tests
	retireFull      bool          // the full queue was reported
	retirePasses    atomic.Int64  // removal passes made, for tests
	retireWake      chan struct{} // signals retireQ
	authChecks      atomic.Int64  // authorizations run, for tests
}

// New makes the service layer and hooks it into the node (stream channels
// opened to this node, and the peer directory endpoint). Call Run to start
// it.
func New(cfg Config) *Registry {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &Registry{
		cfg: cfg, node: cfg.Node, log: cfg.Log, ctx: ctx, cancel: cancel,
		locals: map[string]*local{}, children: map[string]*child{}, remote: map[string]*remoteDir{}, pulling: map[string]bool{},
		peerIn: map[string]int{}, peerOut: map[string]int{}, epoch: strconv.FormatInt(time.Now().UnixNano(), 36), ver: 1, localVer: 1,
		changed: make(chan struct{}), localChanged: make(chan struct{}),
		tos: map[string]*toSock{}, adminSlots: newSlots(MaxStreamsPerLocal), warned: map[string]bool{},
		pollMin: dirPollMin, pollMax: dirPollMax, pollWait: dirPollWait,
	}
	r.retireWake = make(chan struct{}, 1)
	go r.retireLoop()
	cfg.Node.SetStreamHandler(r.handleStream)
	cfg.Node.SetPeerHandler(func(key string) http.Handler { return r.peerHandler(key) })
	return r
}

// Run keeps the directory and the to/ sockets up to date until ctx ends,
// then closes everything.
func (r *Registry) Run(ctx context.Context) {
	if err := os.MkdirAll(filepath.Join(r.cfg.RuntimeDir, "admin", "to"), 0o700); err != nil {
		r.log.Error("admin to/", "err", err)
	}
	go r.toLoop()
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	facts := r.node.ServiceFactsChanged()
	for {
		r.scanPeers()
		r.probeChildren()
		select {
		case <-t.C:
		case <-facts:
			facts = r.node.ServiceFactsChanged()
			r.mu.Lock()
			r.bump(false)
			r.mu.Unlock()
		case <-ctx.Done():
			r.Close()
			return
		case <-r.ctx.Done():
			return
		}
	}
}

// Close stops serving and removes the sockets Warren made.
func (r *Registry) Close() {
	r.childMu.Lock()
	defer r.childMu.Unlock()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	ls := make([]*local, 0, len(r.locals))
	for _, l := range r.locals {
		ls = append(ls, l)
	}
	r.locals = map[string]*local{}
	children := r.children
	r.children = nil
	r.mu.Unlock()
	r.cancel()
	for _, l := range ls {
		r.stopLocal(l)
	}
	r.syncTo()
	for _, child := range children {
		child.close()
	}
}

// bump records a change; own says it is in this node's own services.
// Callers hold r.mu.
func (r *Registry) bump(own bool) {
	r.ver++
	close(r.changed)
	r.changed = make(chan struct{})
	if own {
		r.localVer++
		close(r.localChanged)
		r.localChanged = make(chan struct{})
	}
}

func (r *Registry) selfName() string { return r.node.Name() }

// ProgramDir is where the sockets of a program are.
func ProgramDir(runtimeDir, program string) string {
	return filepath.Join(runtimeDir, "programs", program)
}

// Add registers a service, or updates its spec if it is known. It makes
// service.sock, the to/ directory and the instance directory in the
// directory of the service's program.
func (r *Registry) Add(s Spec) error {
	if err := s.Validate(); err != nil {
		return err
	}
	if s.Inbound == "" {
		s.Inbound = InboundSocket
	}
	dir := ProgramDir(r.cfg.RuntimeDir, s.program())
	for _, f := range []string{"service.sock", filepath.Join(Instance, "in.sock")} {
		if n := len(filepath.Join(dir, f)); n > platform.MaxSunPath {
			return fmt.Errorf("socket path %s is %d bytes, over the %d byte limit", filepath.Join(dir, f), n, platform.MaxSunPath)
		}
	}
	if s.raw() && len(s.Listen) > platform.MaxSunPath {
		return errors.New("listen path is too long for a unix socket")
	}
	if s.ToSockets {
		if err := os.MkdirAll(filepath.Join(dir, "to"), 0o700); err != nil {
			return err
		}
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errors.New("closed")
	}
	for id, l := range r.locals {
		if l.child == nil && id != s.ID && l.spec.program() == s.program() {
			r.mu.Unlock()
			return fmt.Errorf("program %s already has the service %s", s.program(), id)
		}
	}
	if l := r.locals[s.ID]; l != nil {
		if l.spec.program() != s.program() {
			r.mu.Unlock()
			return errors.New("moving a service to another program needs delete and apply")
		}
		if l.spec.Managed && !s.Managed {
			for _, presence := range l.instances {
				endPresence(presence, "replaced")
			}
			l.managed, l.instances, l.current = false, nil, ""
		}
		l.spec = s
		r.bump(true)
		r.mu.Unlock()
		return nil
	}
	r.mu.Unlock()
	if err := os.MkdirAll(filepath.Join(dir, Instance), 0o700); err != nil {
		return err
	}
	sock := filepath.Join(dir, "service.sock")
	// DECIDE: plain unix listener; hardening once components have their own users
	ln, err := fsutil.ListenUnix(sock)
	if err != nil {
		return err
	}
	l := &local{id: s.ID, spec: s, dir: dir, in: newSlots(MaxStreamsPerLocal), out: newSlots(MaxStreamsPerLocal), ln: ln}
	l.srv = &http.Server{Handler: r.serviceMux(l), ReadHeaderTimeout: 10 * time.Second, MaxHeaderBytes: 16 << 10}
	r.mu.Lock()
	if r.closed || r.locals[s.ID] != nil {
		r.mu.Unlock()
		ln.Close()
		return errors.New("registered twice at once")
	}
	r.locals[s.ID] = l
	r.bump(true)
	r.mu.Unlock()
	go func() { _ = l.srv.Serve(ln) }()
	return nil
}

// Remove forgets a service and removes its sockets.
func (r *Registry) Remove(id string) {
	r.mu.Lock()
	l := r.locals[id]
	delete(r.locals, id)
	if l != nil {
		r.bump(true)
	}
	r.mu.Unlock()
	if l != nil {
		r.stopLocal(l)
	}
}

func (r *Registry) stopLocal(l *local) {
	if l.child != nil {
		return
	}
	r.mu.Lock()
	endPresence(l.pres, "shutdown")
	l.pres = nil
	for _, p := range l.instances {
		endPresence(p, "shutdown")
	}
	clear(l.instances)
	r.mu.Unlock()
	_ = l.srv.Close()
	_ = os.Remove(filepath.Join(l.dir, "service.sock"))
	r.syncTo()
}

// SetRunning tells the registry the supervisor's view of a component: a raw
// service is up while it runs.
func (r *Registry) SetRunning(id string, running bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if l := r.locals[id]; l != nil && l.run != running {
		l.run = running
		r.bump(true)
	}
}

// present says the service claims to be there: a presence, or a running raw
// component. Streams are still tried to a present service that is shown down.
func (l *local) present() bool {
	if l.child != nil || l.spec.raw() {
		return l.run
	}
	return l.activePresence() != nil || l.managed && l.current != "" && !l.requirePresence
}

// up is what the directory shows: present and able to take streams.
func (l *local) up() bool { return l.present() && !l.noIn }

func (l *local) protocols() []string {
	if p := l.activePresence(); p != nil && p.protocols != nil {
		return p.protocols
	}
	return l.spec.Protocols
}

func copyMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func copyList(s []string) []string { return append([]string{}, s...) }

// localEntries are this node's services as peers see them. Callers hold r.mu.
func (r *Registry) localEntries() []peerEntry {
	out := make([]peerEntry, 0, len(r.locals))
	for _, l := range r.locals {
		var child string
		if l.child != nil {
			child = l.child.name
		}
		out = append(out, peerEntry{Child: child, Name: l.spec.ID, Labels: copyMap(l.spec.Labels), Annotations: copyMap(l.spec.Annotations), Protocols: copyList(l.protocols()), Up: l.up()})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Child != out[j].Child {
			return out[i].Child < out[j].Child
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// Entries is the whole directory: this node's services and every peer's.
func (r *Registry) Entries() []Entry {
	self := r.selfName()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.entriesLocked(self)
}

func (r *Registry) entriesLocked(self string) []Entry {
	var out []Entry
	add := func(key, node string, pe peerEntry) {
		if !grammar.Service(pe.Name) || object.IsReservedServiceName(pe.Name) {
			return
		}
		if pe.Child != "" {
			if node == "" || !validChild(pe.Child) {
				return
			}
			node = pe.Child + "." + node
		} else if node == "" {
			node = key
		}
		out = append(out, Entry{key: key, child: pe.Child, Address: pe.Name + "@" + node, Name: pe.Name, Node: node, Labels: nonNil(pe.Labels), Annotations: nonNil(pe.Annotations), Protocols: append([]string{}, pe.Protocols...), Up: pe.Up})
	}
	for _, pe := range r.localEntries() {
		add(r.node.Self(), self, pe)
	}
	for fp, rd := range r.remote {
		name := r.node.NameOf(fp)
		for _, pe := range rd.services {
			add(fp, name, pe)
		}
	}
	slices.SortFunc(out, func(a, b Entry) int {
		if a.Address < b.Address {
			return -1
		}
		if a.Address > b.Address {
			return 1
		}
		return 0
	})
	return out
}

func nonNil(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// Lookup finds a service in the directory by address.
func (r *Registry) Lookup(address string) (Entry, bool) {
	for _, e := range r.Entries() {
		if e.Address == address {
			return e, true
		}
	}
	return Entry{}, false
}

// Version is the directory version, which changes whenever Entries could.
func (r *Registry) Version() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ver
}

// VersionString is the version as the service API shows it: the boot epoch
// and the counter, so a restarted Warren never repeats a version a watcher
// saw before.
func (r *Registry) VersionString() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.verString()
}

func (r *Registry) verString() string { return r.epoch + "-" + strconv.FormatUint(r.ver, 10) }
