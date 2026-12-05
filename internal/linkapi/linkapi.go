// Package linkapi is Warren's side of the link API (docs/link-api.md) for one
// program filling a Link role: it serves the program's link.sock (routes, incoming
// channels) and dials the plugin's dial.sock for each channel Warren wants.
package linkapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"github.com/warren-mesh/warren-mesh/internal/handover"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/link"
)

// Limits and timings.
const (
	MaxCapabilities = 32
	MaxRoutes       = 1024
	DialTimeout     = 30 * time.Second
	// HandoverTimeout is how long a plugin has to answer the ask for the
	// socket of a channel (see internal/handover).
	HandoverTimeout = 10 * time.Second
)

// Incoming channels that are not yet past Warren's handshake (unproven) are
// limited, because anyone who can reach the plugin's port can open them.
//
// One remote address (an IPv4 address, or an IPv6 /64: any host on a LAN
// can use any address of its /64, so the nodes of one IPv6 LAN count as one
// address, like machines behind one NAT) has at most MaxUnprovenPerAddress
// at a time, so a single address cannot take the MaxUnproven of the link
// and keep everyone else's sessions, joins and streams out. It is not 1, because several
// machines behind one NAT address share it, and one member opening many
// streams at once (a program with a pool of connections behind a to/
// socket) opens one channel per stream. A channel over the address's limit
// waits up to UnprovenWait for one of its slots, at most
// MaxUnprovenWaiting of them per address, so such a burst is spread out
// instead of refused; an honest handshake takes milliseconds on a LAN and
// a few round trips on slower links, so slots turn over quickly.
//
// Loopback addresses and an empty address are only held to the link's
// limit: a link that forwards connections (ssh -W, a tunnel) shows every
// peer as loopback, and a local user can reach Warren in other ways.
const (
	MaxUnproven           = 64
	MaxUnprovenPerAddress = 8
	MaxUnprovenWaiting    = 32
	UnprovenWait          = 3 * time.Second
)

// Route is a way to reach a machine through this link.
type Route struct {
	Name    string `json:"name"`
	Address string `json:"address"`
}

// Self is what the plugin says about this machine on its network.
type Self struct {
	Name    string `json:"name"`
	Address string `json:"address"`
}

// Handlers are what the server tells Warren.
type Handlers struct {
	// Routes is called with the whole route list whenever it changes, and
	// with nil when the link goes down.
	Routes func(routes []Route)
	// Incoming is called with a channel someone else opened to this machine.
	// The handler owns the connection and calls done when the channel is
	// past Warren's handshake (it counts against MaxUnproven until then).
	Incoming func(c net.Conn, address string, done func())
}

// ErrNoLink means the link is down: no routes request is held open.
var ErrNoLink = errors.New("linkapi: link not connected")

// Server is the link API of one program.
type Server struct {
	component    string
	config       json.RawMessage
	shared       json.RawMessage
	capabilities []string
	dialSock     string
	h            Handlers
	unproven     atomic.Int64

	addrMu       sync.Mutex
	addrs        map[string]*addrSlots // by link.AddressGroup, while in use
	addrWait     time.Duration         // UnprovenWait; tests shorten it
	handoverWait time.Duration         // HandoverTimeout; tests shorten it

	// order serializes the Routes callbacks, which are delivered from the
	// current snapshot, so an older update never lands after a newer one.
	order sync.Mutex

	mu     sync.Mutex
	srv    *http.Server
	closed bool
	held   int // routes requests held open; the link is up while > 0
	self   Self
	routes []Route
	chans  map[net.Conn]struct{}
}

// DialError is a failure the plugin reported for a dial.
type DialError struct {
	Code, Detail string
}

func (e *DialError) Error() string { return "linkapi: dial " + e.Code + ": " + e.Detail }

// New makes the server for component; dialSock is the plugin's dial.sock.
// The optional sections are the Link's config and then its shared section.
func New(component, dialSock string, h Handlers, sections ...json.RawMessage) *Server {
	s := &Server{component: component, dialSock: dialSock, h: h, chans: map[net.Conn]struct{}{},
		addrs: map[string]*addrSlots{}, addrWait: UnprovenWait, handoverWait: HandoverTimeout}
	if len(sections) > 0 {
		s.config = slices.Clone(sections[0])
	}
	if len(sections) > 1 {
		s.shared = slices.Clone(sections[1])
	}
	return s
}

// Close stops serving: the listener and the connections of Serve are closed
// and the held routes requests end. Whoever makes a new Server for a component
// that already has one (mesh) must call Close on the old one. It is safe to
// call more than once.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	srv := s.srv
	s.mu.Unlock()
	if srv != nil {
		return srv.Close()
	}
	return nil
}

// Component is the component id.
func (s *Server) Component() string { return s.component }

// Up reports whether the link is up, and the plugin's self.
func (s *Server) Up() (Self, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.self, s.held > 0
}

// Capabilities is what the plugin reported with its newest held routes
// request, nil while none is held.
func (s *Server) Capabilities() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held == 0 {
		return nil
	}
	return slices.Clone(s.capabilities)
}

// Routes is the current route list.
func (s *Server) Routes() []Route {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held == 0 {
		return nil
	}
	return slices.Clone(s.routes)
}

// Limits of the link API bodies (docs/openapi/link.yaml).
const (
	MaxBody       = 1 << 20
	MaxAddressLen = 512
	MaxNameLen    = 253
)

// putRoutesRequest is the body of PUT /v1/link/routes.
type putRoutesRequest struct {
	Self         Self     `json:"self"`
	Routes       []Route  `json:"routes"`
	Capabilities []string `json:"capabilities,omitempty"`
}

// Validate checks the list: routes is required (it may be empty), at most
// MaxRoutes, every route has an address; self may be left out.
func (r *putRoutesRequest) Validate() error {
	if len(r.Capabilities) > MaxCapabilities {
		return errors.New("too many link capabilities")
	}
	for _, capability := range r.Capabilities {
		if len(capability) == 0 || len(capability) > 64 {
			return errors.New("invalid link capability")
		}
	}
	if r.Routes == nil {
		return errors.New("routes is required")
	}
	if len(r.Routes) > MaxRoutes {
		return fmt.Errorf("at most %d routes", MaxRoutes)
	}
	if err := checkPlace("self", Route(r.Self), false); err != nil {
		return err
	}
	for i, rt := range r.Routes {
		if err := checkPlace(fmt.Sprintf("routes[%d]", i), rt, true); err != nil {
			return err
		}
	}
	return nil
}

func checkPlace(what string, r Route, needAddress bool) error {
	if len(r.Name) > MaxNameLen {
		return fmt.Errorf("%s: name is at most %d bytes", what, MaxNameLen)
	}
	if len(r.Address) > MaxAddressLen || (needAddress && r.Address == "") {
		return fmt.Errorf("%s: address is required and at most %d bytes", what, MaxAddressLen)
	}
	return nil
}

// Serve answers on ln until it is closed or ctx ends.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	srv := &http.Server{Handler: s.mux(), ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return nil
	}
	s.srv = srv
	s.mu.Unlock()
	err := srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// mux is the routes of link.sock.
func (s *Server) mux() *upgrade.Mux {
	mux := upgrade.NewMux()
	mux.HandleFunc("PUT /v1/link/routes", s.putRoutes)
	mux.HandleFunc("GET /v1/link/config", func(w http.ResponseWriter, r *http.Request) {
		upgrade.WriteJSON(w, http.StatusOK, map[string]any{"config": sectionOrEmpty(s.config), "shared": sectionOrEmpty(s.shared)})
	})
	mux.HandleFunc("POST /v1/link/channels", s.incoming)
	return mux
}

// putRoutes takes the full list, answers 200 at once and holds the response
// open. The newest list wins; the link is down when no request is held.
func (s *Server) putRoutes(w http.ResponseWriter, r *http.Request) {
	var body putRoutesRequest
	if err := upgrade.ReadJSONLenient(r, MaxBody, &body); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	s.order.Lock()
	s.mu.Lock()
	s.held++
	s.self, s.routes, s.capabilities = body.Self, body.Routes, body.Capabilities
	s.mu.Unlock()
	s.deliverLocked()
	s.order.Unlock()
	w.WriteHeader(http.StatusOK)
	_ = http.NewResponseController(w).Flush()
	<-r.Context().Done()
	s.release()
}

// release ends one held request; the last one takes the link down.
func (s *Server) release() {
	s.order.Lock()
	defer s.order.Unlock()
	s.mu.Lock()
	s.held--
	if s.held > 0 {
		s.mu.Unlock()
		return
	}
	s.self, s.routes = Self{}, nil
	chans := s.chans
	s.chans = map[net.Conn]struct{}{}
	s.mu.Unlock()
	// Each channel closes on its own: a socket a plugin handed over shares
	// its file description with the plugin, which can make it blocking, and
	// closing a blocking socket waits for a read that never ends. The
	// shutdown in trackedConn.Close wakes such a read on the platforms
	// Warren runs on; closing outside s.order is defence in depth, so one
	// channel can never keep the link from coming back.
	for c := range chans {
		go func() { _ = c.Close() }()
	}
	s.deliverLocked()
}

// deliverLocked tells Warren the current routes (nil when the link is down).
// The caller holds s.order and has just changed the state; the snapshot is
// taken here, so deliveries are in order and the last one is the truth.
func (s *Server) deliverLocked() {
	if s.h.Routes == nil {
		return
	}
	s.h.Routes(s.Routes())
}

func (s *Server) incoming(w http.ResponseWriter, r *http.Request) {
	if !upgrade.WantUpgrade(w, r, "warren-channel") {
		return
	}
	if _, up := s.Up(); !up {
		upgrade.WriteError(w, http.StatusNotFound, "no-target", "link not up")
		return
	}
	address := r.Header.Get("X-Warren-Link-Address")
	releaseAddress, ok := s.takeAddress(r.Context(), link.AddressGroup(address))
	if !ok {
		upgrade.WriteError(w, http.StatusTooManyRequests, "busy", "too many channels in handshake from this address")
		return
	}
	for {
		n := s.unproven.Load()
		if n >= MaxUnproven {
			releaseAddress()
			upgrade.WriteError(w, http.StatusTooManyRequests, "busy", "too many channels in handshake")
			return
		}
		if s.unproven.CompareAndSwap(n, n+1) {
			break
		}
	}
	var once sync.Once
	done := func() {
		once.Do(func() {
			s.unproven.Add(-1)
			releaseAddress()
		})
	}
	// The plugin may offer the connection itself with the request. Warren
	// confirms in its answer only if nothing it read is left past the
	// request and the connection is a unix one; the socket then comes in the
	// exchange of internal/handover, and nothing else on it is read for
	// descriptors.
	offered := r.Header.Get(handover.Header) == handover.Value
	handing := false
	c, err := upgrade.AcceptWith(w, r, "warren-channel", func(c net.Conn, br *bufio.Reader) http.Header {
		if _, unix := handover.Unix(c); offered && unix && br.Buffered() == 0 {
			handing = true
			return http.Header{handover.Header: {handover.Value}}
		}
		return nil
	})
	if err != nil {
		done()
		return
	}
	if handing {
		nc, err := s.receive(c)
		_ = c.Close()
		if err != nil {
			done()
			return
		}
		c = nc
	}
	tc := s.track(c)
	if s.h.Incoming == nil {
		done()
		_ = tc.Close()
		return
	}
	s.h.Incoming(tc, address, done)
}

// addrSlots are the unproven channels of one address group: sem holds one
// token per channel in handshake, refs counts those and the waiters.
type addrSlots struct {
	sem  chan struct{}
	refs int
}

// takeAddress takes one of group's MaxUnprovenPerAddress slots, waiting up
// to addrWait for one; it returns the release, or false if the address has
// too many channels in handshake.
func (s *Server) takeAddress(ctx context.Context, group string) (func(), bool) {
	if group == "" {
		return func() {}, true
	}
	s.addrMu.Lock()
	a := s.addrs[group]
	if a == nil {
		a = &addrSlots{sem: make(chan struct{}, MaxUnprovenPerAddress)}
		s.addrs[group] = a
	}
	if a.refs >= MaxUnprovenPerAddress+MaxUnprovenWaiting {
		s.addrMu.Unlock()
		return nil, false
	}
	a.refs++
	s.addrMu.Unlock()
	put := func() {
		s.addrMu.Lock()
		if a.refs--; a.refs == 0 {
			delete(s.addrs, group)
		}
		s.addrMu.Unlock()
	}
	release := func() {
		<-a.sem
		put()
	}
	select {
	case a.sem <- struct{}{}:
		return release, true
	default:
	}
	t := time.NewTimer(s.addrWait)
	defer t.Stop()
	select {
	case a.sem <- struct{}{}:
		return release, true
	case <-t.C:
	case <-ctx.Done():
	}
	put()
	return nil, false
}

// track registers c so it is closed when the link goes down.
func (s *Server) track(c net.Conn) net.Conn {
	tc := &trackedConn{Conn: c}
	tc.untrack = func() {
		s.mu.Lock()
		delete(s.chans, tc)
		s.mu.Unlock()
	}
	s.mu.Lock()
	up := s.held > 0
	if up {
		s.chans[tc] = struct{}{}
	}
	s.mu.Unlock()
	if !up {
		_ = c.Close()
	}
	return tc
}

type trackedConn struct {
	net.Conn
	untrack func()
	once    sync.Once
}

func (t *trackedConn) Close() error {
	t.once.Do(t.untrack)
	handover.Shutdown(t.Conn)
	return t.Conn.Close()
}

func (t *trackedConn) CloseWrite() error { return upgrade.CloseWrite(t.Conn) }

// Dial asks the plugin for a channel to address: it connects to dial.sock,
// sends CONNECT and waits for 200, at most DialTimeout.
func (s *Server) Dial(ctx context.Context, address string) (net.Conn, error) {
	if err := CheckAddress(address); err != nil {
		return nil, &DialError{Code: "not-sent", Detail: err.Error()}
	}
	if _, up := s.Up(); !up {
		return nil, ErrNoLink
	}
	ctx, cancel := context.WithTimeout(ctx, DialTimeout)
	defer cancel()
	c, err := fsutil.DialUnix(ctx, nil, s.dialSock)
	if err != nil {
		return nil, s.dialFailure(ctx, err)
	}
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(DialTimeout))
	fail := func(err error) (net.Conn, error) {
		stop()
		_ = c.Close()
		return nil, s.dialFailure(ctx, err)
	}
	// Ask for the connection itself (see internal/handover); a plugin that
	// cannot hand it over answers as before and copies the bytes.
	if _, err := fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n%s: %s\r\n\r\n", address, address, handover.Header, handover.Value); err != nil {
		return fail(err)
	}
	resp, br, err := upgrade.ReadResponse(c, &http.Request{Method: "CONNECT"})
	if err != nil {
		return fail(err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		e := upgrade.ReadError(resp).(*upgrade.Error)
		return fail(&DialError{Code: e.Code, Detail: e.Detail})
	}
	if resp.Header.Get(handover.Header) == handover.Value {
		// The plugin writes nothing more until it is asked, so nothing may
		// be buffered; once asked there is no way back to plain HTTP, so any
		// refusal from here ends the channel.
		var nc net.Conn
		if br.Buffered() > 0 {
			err = errors.New("bytes followed the answer that hands over the connection")
		} else {
			nc, err = s.receive(c)
		}
		if err != nil {
			return fail(err)
		}
		if !stop() {
			_ = nc.Close()
			_ = c.Close()
			return nil, s.dialFailure(ctx, ctx.Err())
		}
		_ = c.Close()
		return s.track(nc), nil
	}
	if !stop() {
		_ = c.Close()
		return nil, s.dialFailure(ctx, ctx.Err())
	}
	_ = c.SetDeadline(time.Time{})
	return s.track(upgrade.Wrap(c, br)), nil
}

// receive runs the exchange of internal/handover on uc, whose HTTP message
// is read: it asks, takes the socket, acknowledges. It leaves uc open. A
// plugin has handoverWait to answer. It does not watch a context: Dial closes
// uc when its caller gives up, and an incoming channel's wait is bounded by
// handoverWait alone.
func (s *Server) receive(uc net.Conn) (net.Conn, error) {
	deadline := time.Now().Add(s.handoverWait)
	_ = uc.SetWriteDeadline(deadline)
	if err := handover.WriteAsk(uc); err != nil {
		return nil, err
	}
	nc, err := handover.Receive(uc, deadline)
	if err != nil {
		return nil, err
	}
	if err := handover.WriteAck(uc); err != nil {
		_ = nc.Close()
		return nil, err
	}
	return nc, nil
}

// dialFailure maps err to what the caller sees: the context's error if it
// ended, a DialError as is, anything else as not-sent.
func (s *Server) dialFailure(ctx context.Context, err error) error {
	var de *DialError
	switch {
	case errors.As(err, &de):
		return err
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return &DialError{Code: "not-sent", Detail: "the link did not answer in time"}
	case ctx.Err() != nil:
		return ctx.Err()
	}
	return &DialError{Code: "not-sent", Detail: err.Error()}
}

// CheckAddress refuses an address that cannot go in a CONNECT line: empty,
// over MaxAddressLen, or with CR, LF, space or another control character.
func CheckAddress(address string) error {
	if address == "" || len(address) > MaxAddressLen {
		return fmt.Errorf("address is required and at most %d bytes", MaxAddressLen)
	}
	for _, r := range address {
		if r <= ' ' || r == 0x7f || (r >= 0x80 && r < 0xa0) {
			return errors.New("address has a space or a control character")
		}
	}
	return nil
}

func sectionOrEmpty(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 || string(raw) == "null" {
		return json.RawMessage("{}")
	}
	return raw
}

// ConfigMatches reports whether the role still has the same config and
// shared section.
func (s *Server) ConfigMatches(config, shared json.RawMessage) bool {
	return s != nil && bytes.Equal(s.config, config) && bytes.Equal(s.shared, shared)
}
