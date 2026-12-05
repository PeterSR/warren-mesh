package svc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"github.com/warren-mesh/warren-mesh/internal/grammar"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/peer"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/selector"
)

// Header names of a stream.
const (
	HeaderTo           = "X-Warren-To"
	HeaderFrom         = "X-Warren-From"
	HeaderProtocol     = "X-Warren-Protocol"
	HeaderCallerKey    = "X-Warren-Caller-Key"
	HeaderVerified     = "X-Warren-Verified"
	HeaderCallerLabels = "X-Warren-Caller-Labels"
	// HeaderStream is the stream id: 16 hex digits, made by the Warren that
	// opens the stream, carried to the other node and to the service, and
	// logged at every hop. It names no payload.
	HeaderStream = "X-Warren-Stream"
)

// newStreamID makes a stream id.
func newStreamID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func validStreamID(s string) bool {
	if len(s) != 16 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// pipe runs a stream to its end and logs it. a is the side that opened the
// stream, b the side it was opened to.
func (r *Registry) pipe(sid, hop string, a, b net.Conn) {
	ab, ba := upgrade.PipeCount(a, b)
	r.log.Info("stream closed", "stream", sid, "hop", hop, "to_target", ab, "from_target", ba)
}

func serr(status int, code, detail string) *upgrade.Error {
	return &upgrade.Error{Status: status, Code: code, Detail: detail}
}

// slots counts open streams against a limit.
type slots struct {
	mu     sync.Mutex
	n, max int
}

func newSlots(max int) *slots { return &slots{max: max} }

func (s *slots) try() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.n >= s.max {
		return false
	}
	s.n++
	return true
}

func (s *slots) done() {
	s.mu.Lock()
	s.n--
	s.mu.Unlock()
}

// release runs its functions once, when the stream ends.
type release struct {
	once sync.Once
	fns  []func()
}

func (r *release) add(f func()) { r.fns = append(r.fns, f) }
func (r *release) do() {
	r.once.Do(func() {
		for _, f := range r.fns {
			f()
		}
	})
}

// relConn gives its slots back when closed. Pipe closes both ends.
type relConn struct {
	net.Conn
	rel *release
}

func (c *relConn) Close() error {
	err := c.Conn.Close()
	c.rel.do()
	return err
}

func (c *relConn) CloseWrite() error { return upgrade.CloseWrite(c.Conn) }

// peerTry takes a slot for member fp in m (peerIn or peerOut): streams in
// each direction are counted apart.
func (r *Registry) peerTry(m map[string]int, fp string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m[fp] >= MaxStreamsPerPeer {
		return false
	}
	m[fp]++
	return true
}

func (r *Registry) peerDone(m map[string]int, fp string) {
	r.mu.Lock()
	m[fp]--
	if m[fp] <= 0 {
		delete(m, fp)
	}
	r.mu.Unlock()
}

// origin is chosen by the local socket, never by request headers.
type origin struct {
	service *local
	child   *child
}

func (o origin) name() string {
	if o.child != nil {
		return selector.ChildCallerService
	}
	if o.service != nil {
		return o.service.id
	}
	return Reserved
}

func (r *Registry) open(ctx context.Context, from origin, to, proto, sid string) (net.Conn, error) {
	r.log.Info("stream open", "stream", sid, "caller", from.name(), "to", grammar.CleanDetail(to))
	c, err := r.open1(ctx, from, to, proto, sid)
	if err != nil {
		r.logRefused("origin", sid, err)
	} else {
		r.log.Info("stream accepted", "stream", sid, "hop", "origin")
	}
	return c, err
}

func (r *Registry) logRefused(hop, sid string, err error) {
	var ue *upgrade.Error
	if errors.As(err, &ue) {
		r.log.Info("stream refused", "stream", sid, "hop", hop, "status", ue.Status, "code", ue.Code)
		return
	}
	r.log.Info("stream refused", "stream", sid, "hop", hop, "err", err.Error())
}

func (r *Registry) open1(ctx context.Context, from origin, to, proto, sid string) (net.Conn, error) {
	name, node, ok := parseAddress(to)
	if !ok {
		return nil, serr(400, "bad-request", "bad address "+grammar.CleanDetail(to))
	}
	childName, host := splitNode(node)
	fp := r.keyOf(host)
	if fp == "" {
		return nil, serr(404, "no-target", "no member called "+host)
	}
	cs := r.adminSlots
	var reach selector.PeerRules
	var pin string
	switch {
	case from.child != nil:
		if !from.child.valid() {
			return nil, serr(403, "refused", "child directory is retired or replaced")
		}
		r.mu.Lock()
		reach = from.child.reach
		r.mu.Unlock()
		cs = from.child.out
	case from.service != nil:
		r.mu.Lock()
		current := r.locals[from.service.id] == from.service
		reach, pin = from.service.spec.Reach, from.service.spec.ServiceName
		r.mu.Unlock()
		if !current {
			return nil, serr(403, "refused", "service socket is retired")
		}
		cs = from.service.out
	}
	e := r.target(fp, name, childName)
	if from.name() != Reserved && !r.reaches(reach, pin, e) {
		return nil, serr(403, "refused", "target is outside reach")
	}
	if proto == "" && len(e.Protocols) != 0 {
		proto = e.Protocols[0]
	}
	if !cs.try() {
		return nil, serr(429, "busy", "too many open streams for "+from.name())
	}
	rel := &release{}
	rel.add(cs.done)
	caller := selector.Caller{Service: from.name(), Node: r.selfName()}
	if from.child != nil {
		caller.Child = from.child.name
	}
	var c net.Conn
	var err error
	if fp == r.node.Self() {
		c, err = r.toLocal(ctx, targetID(name, childName), fp, caller, proto, sid, rel, false)
	} else {
		if caller.Service == Reserved {
			caller.Service = NodeCaller
		}
		wireTarget := node
		if childName == "" {
			wireTarget = fp
		}
		if !caller.IsChild() {
			caller.Node = "" // the peer resolves the authenticated key in its view
		}
		c, err = r.toRemote(ctx, fp, name+"@"+wireTarget, callerAddress(caller, r.node.Self()), proto, sid, rel)
	}
	if err != nil {
		rel.do()
		return nil, err
	}
	c = &relConn{Conn: c, rel: rel}
	if from.child != nil {
		return from.child.track(c)
	}
	return c, nil
}

func splitNode(node string) (child, host string) {
	if child, host, ok := strings.Cut(node, "."); ok {
		return child, host
	}
	return "", node
}

func targetID(service, child string) string {
	if child == "" {
		return service
	}
	return service + "@" + child
}

func (r *Registry) keyOf(host string) string {
	if host == r.selfName() || host == r.node.Self() {
		return r.node.Self()
	}
	if object.CanonicalKey(host) == nil {
		return host
	}
	return r.node.KeyOf(host)
}

func callerAddress(c selector.Caller, key string) string {
	node := c.Node
	if node == "" {
		node = key
	}
	if c.IsChild() {
		node = c.Child + "." + node
	}
	return c.Service + "@" + node
}

func (r *Registry) target(key, name, child string) Entry {
	e := Entry{key: key, child: child, Name: name}
	r.mu.Lock()
	defer r.mu.Unlock()
	if key == r.node.Self() {
		if l := r.locals[targetID(name, child)]; l != nil {
			e.Labels, e.Protocols = nonNil(l.spec.Labels), copyList(l.protocols())
		}
	} else if dir := r.remote[key]; dir != nil {
		for _, pe := range dir.services {
			if pe.Name == name && pe.Child == child {
				e.Labels, e.Protocols = nonNil(pe.Labels), pe.Protocols
				break
			}
		}
	}
	return e
}

func (r *Registry) reaches(rules selector.PeerRules, pin string, e Entry) bool {
	if len(rules) == 0 {
		return false
	}
	match, _ := r.node.MatchServicePeer(e.key, e.facts(), pin, rules, false)
	return match
}

func (r *Registry) toRemote(ctx context.Context, fp, to, from, proto, sid string, rel *release) (net.Conn, error) {
	if !r.peerTry(r.peerOut, fp) {
		return nil, serr(429, "busy", "too many open streams to member")
	}
	rel.add(func() { r.peerDone(r.peerOut, fp) })
	h := http.Header{}
	h.Set(HeaderTo, to)
	h.Set(HeaderFrom, from)
	h.Set(HeaderProtocol, proto)
	h.Set(HeaderStream, sid)
	c, err := r.node.OpenStream(ctx, fp, h)
	if err != nil {
		var ue *upgrade.Error
		if errors.As(err, &ue) {
			return nil, ue
		}
		return nil, serr(504, "lost", grammar.CleanDetail(err.Error()))
	}
	return c, nil
}

// toLocal checks and connects a stream to a service on this node.
func (r *Registry) toLocal(ctx context.Context, id, key string, caller selector.Caller, proto, sid string, rel *release, inbound bool) (net.Conn, error) {
	r.mu.Lock()
	l := r.locals[id]
	var (
		spec     Spec
		up       bool
		protos   []string
		instance string
	)
	if l != nil {
		spec, up, protos, instance = l.spec, l.present(), copyList(l.protocols()), l.current
		if instance == "" {
			instance = Instance
		}
	}
	r.mu.Unlock()
	if l == nil {
		return nil, serr(404, "no-target", "no service "+id+" on this node")
	}
	if proto == "" && len(protos) > 0 {
		proto = protos[0]
	}
	ok, verified, labels := r.authorize(spec, key, caller, proto, inbound)
	from := callerAddress(caller, key)
	if !ok {
		return nil, serr(403, "refused", grammar.CleanDetail(from+" may not open streams to "+id))
	}
	if len(protos) > 0 && !slices.Contains(protos, proto) {
		return nil, serr(400, "unsupported", grammar.CleanDetail(id+" does not speak "+proto))
	}
	if !up {
		return nil, serr(502, "offline", id+" is not up")
	}
	if !l.in.try() {
		return nil, serr(429, "busy", "too many open streams to "+id)
	}
	rel.add(l.in.done)
	to := callerAddress(selector.Caller{Service: spec.ID, Child: l.childName(), Node: r.selfName()}, r.node.Self())
	conn, err := r.deliver(ctx, l, spec, from, key, verified, to, proto, sid, instance, labels)
	if err != nil {
		return nil, err
	}
	return r.guardGrant(conn, l, key, caller, proto, inbound), nil
}

// callerLabels are the labels the caller's directory entry carries, which
// the callee's rules may match; callers without an entry have none.
func (r *Registry) callerLabels(key string, caller selector.Caller) map[string]string {
	if caller.IsChild() || caller.Service == Reserved || caller.Service == NodeCaller {
		return nil
	}
	return r.target(key, caller.Service, "").Labels
}

func (r *Registry) authorize(spec Spec, key string, caller selector.Caller, proto string, inbound bool) (bool, string, map[string]string) {
	r.authChecks.Add(1)
	p := selector.Peer{Service: caller.Service, Child: caller.Child, Operator: !inbound && caller.Service == Reserved}
	if proto != "" {
		p.Protocols = []string{proto}
	}
	p.Labels = r.callerLabels(key, caller)
	allow := spec.Allow
	if len(allow) == 0 {
		allow = selector.PeerRules{{Operator: true}}
	}
	ok, verified := r.node.MatchServicePeer(key, p, spec.ServiceName, allow, inbound)
	return ok, verified, p.Labels
}

type grantConn struct {
	net.Conn
	stop context.CancelFunc
}

func (c *grantConn) Close() error {
	c.stop()
	return c.Conn.Close()
}

func (c *grantConn) CloseWrite() error { return upgrade.CloseWrite(c.Conn) }

// Recheck a delivered stream when caller facts or the callee's rules change.
func (r *Registry) guardGrant(conn net.Conn, l *local, key string, caller selector.Caller, proto string, inbound bool) net.Conn {
	ctx, stop := context.WithCancel(r.ctx)
	c := &grantConn{Conn: conn, stop: stop}
	go func() {
		// Only a change to this node's services or Children, to facts, or to
		// the caller's labels can alter the answer: a directory bump caused
		// by some other member's services cannot.
		recheck := true
		var seen uint64
		labels := r.callerLabels(key, caller)
		for {
			facts := r.node.ServiceFactsChanged()
			r.mu.Lock()
			changed, current, spec, ver := r.changed, r.locals[l.id] == l, l.spec, r.localVer
			r.mu.Unlock()
			if recheck || ver != seen {
				ok, _, _ := r.authorize(spec, key, caller, proto, inbound)
				if !current || !ok {
					_ = c.Close()
					return
				}
			}
			seen = ver
			recheck = false
			for !recheck {
				select {
				case <-changed:
					r.mu.Lock()
					recheck, changed = r.localVer != seen, r.changed
					r.mu.Unlock()
					if now := r.callerLabels(key, caller); !maps.Equal(now, labels) {
						labels, recheck = now, true
					}
				case <-facts:
					recheck = true
				case <-ctx.Done():
					_ = c.Close()
					return
				}
			}
		}
	}()
	return c
}

// deliver connects to the service's inbound socket (D1).
func (r *Registry) deliver(ctx context.Context, l *local, spec Spec, from, key, verified, to, proto, sid, instance string, labels map[string]string) (net.Conn, error) {
	path := filepath.Join(l.dir, instance, "in.sock")
	if l.child == nil && spec.raw() {
		path = spec.Listen
		// The path was checked when the Service was accepted; check again
		// now that something may have replaced it.
		if fi, lerr := os.Lstat(path); lerr != nil || fi.Mode()&os.ModeSocket == 0 {
			r.setNoIn(l, true)
			return nil, serr(502, "offline", "the service is not accepting streams")
		}
		if r.cfg.ResolveListen != nil {
			p, rerr := r.cfg.ResolveListen(spec.ID, spec.Listen)
			if rerr != nil {
				r.log.Warn("raw listen refused at delivery", "service", spec.ID, "err", rerr)
				return nil, serr(502, "offline", "the service is not accepting streams")
			}
			path = p
		}
	}
	d := net.Dialer{Timeout: 5 * time.Second}
	var c net.Conn
	var err error
	if l.child != nil {
		c, err = l.child.dial(ctx, spec.ID, l.childSpec)
	} else {
		c, err = fsutil.DialUnix(ctx, &d, path)
	}
	if err != nil {
		r.setNoIn(l, true)
		return nil, serr(502, "offline", "the service is not accepting streams")
	}
	r.setNoIn(l, false)
	if spec.raw() {
		return c, nil
	}
	req, _ := http.NewRequestWithContext(ctx, "POST", "http://warren/v1/stream", nil)
	req.Header.Set(HeaderFrom, from)
	req.Header.Set(HeaderCallerKey, key)
	if len(labels) != 0 {
		labelJSON, _ := json.Marshal(labels)
		req.Header.Set(HeaderCallerLabels, string(labelJSON))
	}
	if verified != "" {
		req.Header.Set(HeaderVerified, verified)
	}
	req.Header.Set(HeaderTo, to)
	req.Header.Set(HeaderProtocol, proto)
	req.Header.Set(HeaderStream, sid)
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	sc, _, err := upgrade.Dial(c, req, "warren-stream")
	if err != nil {
		c.Close()
		var ue *upgrade.Error
		if errors.As(err, &ue) {
			if ue.Status < 400 {
				ue.Status = 502
			}
			return nil, ue
		}
		return nil, serr(502, "offline", "the service did not answer the stream")
	}
	_ = c.SetDeadline(time.Time{})
	return sc, nil
}

// setNoIn records whether the service's in.sock took the last dial. A
// service that is present but cannot take streams shows as down until it
// says it is present again or a dial works. Raw services are up while the
// supervisor says they run, so they are left alone.
func (r *Registry) setNoIn(l *local, v bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if l.child != nil || l.spec.raw() {
		return
	}
	if l.noIn != v {
		l.noIn = v
		r.bump(true)
	}
}

// handleStream takes a stream channel opened to this node by member fp.
func (r *Registry) handleStream(ctx context.Context, fp string, req *http.Request, c net.Conn) {
	sid := req.Header.Get(HeaderStream)
	if !validStreamID(sid) {
		sid = newStreamID() // an older peer, or a bad one: still log under some id
	}
	refuse := func(e *upgrade.Error) {
		r.logRefused("target", sid, e)
		peer.RefuseStream(c, e.Status, e.Code, e.Detail)
	}
	node := r.node.NameOf(fp)
	from := req.Header.Get(HeaderFrom)
	// Nodes speaking the earlier stream protocol sent just the service.
	// Bind that assertion to TLS too, including for a member with no name.
	if !strings.Contains(from, "@") {
		from += "@" + fp
	}
	caller, err := selector.ParseRemoteFrom(from, node, fp)
	if err != nil {
		refuse(serr(403, "refused", grammar.CleanDetail(err.Error())))
		return
	}
	toSvc, toNode, ok := parseAddress(req.Header.Get(HeaderTo))
	toChild, host := splitNode(toNode)
	if !ok || r.keyOf(host) != r.node.Self() || (toChild != "" && !validChild(toChild)) {
		refuse(serr(400, "bad-request", "bad "+HeaderTo))
		return
	}
	proto := req.Header.Get(HeaderProtocol)
	if proto != "" && !validProtocol(proto) {
		refuse(serr(400, "bad-request", "bad "+HeaderProtocol))
		return
	}
	r.log.Info("stream arrived", "stream", sid, "from", callerAddress(caller, fp), "to", toSvc)
	if !r.peerTry(r.peerIn, fp) {
		refuse(serr(429, "busy", "too many open streams from "+fp))
		return
	}
	rel := &release{}
	rel.add(func() { r.peerDone(r.peerIn, fp) })
	sc, err := r.toLocal(ctx, targetID(toSvc, toChild), fp, caller, proto, sid, rel, true)
	if err != nil {
		rel.do()
		var ue *upgrade.Error
		if !errors.As(err, &ue) {
			ue = serr(502, "offline", "")
		}
		refuse(ue)
		return
	}
	if err := peer.AcceptStream(c); err != nil {
		sc.Close()
		rel.do()
		c.Close()
		return
	}
	r.log.Info("stream accepted", "stream", sid, "to", toSvc)
	r.pipe(sid, "target", c, &relConn{Conn: sc, rel: rel})
}
