package wgrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgbind"
	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgdevice"
	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgnet"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
	"golang.zx2c4.com/wireguard/tun/netstack"
)

// Timers are the plugin's own timers; tests shorten them. Only wireguard-go's
// own timers (5 s retransmit, the keepalive) are fixed.
type Timers struct {
	PendingPoll time.Duration // device poll while a peer waits for its first handshake
	SteadyPoll  time.Duration
	QuietAfter  time.Duration // a full set that fanned out this long without a handshake goes quiet
	FullRound   time.Duration // the full set returns after this long
	WaitMin     time.Duration // backoff for the socket, membership and store errors
	WaitMax     time.Duration
	PortRetry   time.Duration // how long a busy UDP port is retried
	PublishMin  time.Duration // at most one advert publish per this
	LeftGrace   time.Duration // a peer that left the plan stays this long
	IfacePoll   time.Duration // interfaces are read again this often
	ReportEvery time.Duration // handshake counts are logged at most this often
}

// DefaultTimers are the production values (design 5.13 and 5.14).
func DefaultTimers() Timers {
	return Timers{PendingPoll: 2 * time.Second, SteadyPoll: 30 * time.Second, QuietAfter: 90 * time.Second,
		FullRound: 5 * time.Minute, WaitMin: time.Second, WaitMax: 30 * time.Second, PortRetry: 10 * time.Second,
		PublishMin: 10 * time.Second, LeftGrace: 10 * time.Minute, IfacePoll: 30 * time.Second, ReportEvery: time.Minute}
}

// Handle is a running plugin's device, for tests that need to look at it or
// set an endpoint by hand.
type Handle interface {
	IpcSet(string) error
	IpcGet() (string, error)
	Bind() *wgbind.Bind
	Port() uint16
	Key() string // this node's WireGuard public key, hex
}

// Deps is everything Run takes from outside, so two plugins can run in one
// test process. Only Dir (or both sockets) is required.
type Deps struct {
	Dir        string // the program directory: link.sock and store.sock are in it
	LinkSock   string // default Dir/link.sock
	StoreSock  string // default Dir/store.sock
	ConfigJSON []byte // the Link config section; if non-nil it is used instead of reading link.sock
	ListenPort *int   // overrides the config's listenPort
	Lookup     wglink.LookupFunc
	Clock      Clock
	Timers     *Timers
	Log        *slog.Logger
	Ifaces     func() ([]wglink.Iface, error)
	Hostname   string
	Trace      func(kind string) // test hook: called as the run reaches a named point
	Ready      func(Handle)      // test hook: called once the device is up
}

func (d Deps) withDefaults() Deps {
	if d.LinkSock == "" {
		d.LinkSock = filepath.Join(d.Dir, "link.sock")
	}
	if d.StoreSock == "" {
		d.StoreSock = filepath.Join(d.Dir, store.Socket)
	}
	if d.Lookup == nil {
		d.Lookup = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	if d.Clock == nil {
		d.Clock = RealClock{}
	}
	if d.Timers == nil {
		t := DefaultTimers()
		d.Timers = &t
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	if d.Ifaces == nil {
		d.Ifaces = ReadInterfaces
	}
	if d.Hostname == "" {
		d.Hostname, _ = os.Hostname()
	}
	if d.Trace == nil {
		d.Trace = func(string) {}
	}
	return d
}

type handle struct {
	dev  *wgdevice.Device
	port uint16
	key  string
}

func (h handle) IpcSet(s string) error   { return h.dev.IpcSet(s) }
func (h handle) IpcGet() (string, error) { return h.dev.IpcGet() }
func (h handle) Bind() *wgbind.Bind      { return h.dev.Bind }
func (h handle) Port() uint16            { return h.port }
func (h handle) Key() string             { return h.key }

// Run is the whole plugin. It returns the exit code: 0 when ctx ends, 1 for a
// failure the supervisor should restart, 2 for a refused configuration.
func Run(ctx context.Context, d Deps) int {
	d = d.withDefaults()
	log := d.Log
	cfg, code := readConfig(ctx, d)
	if code >= 0 {
		return code
	}
	sc := store.NewSocket(d.StoreSock)
	defer sc.Close()
	w := newWaiter(sc, d.Clock, *d.Timers, log, d.Trace)
	w.vet = func(s store.Self) error { return wglink.CheckProgram(s.Program) }
	st, okm, err := w.await(ctx)
	if err != nil {
		var pe programError
		if errors.As(err, &pe) {
			log.Error(err.Error())
			return wglink.ExitConfig
		}
		return 0
	}
	self, priv, err := wglink.NewSelf(st.Mesh, st.Node, okm)
	clear(okm)
	if err != nil {
		log.Error("derived key is unusable", "err", err)
		return 1
	}
	dev, err := wgdevice.Open(self.Addr(), cfg.MTU, priv, cfg.ListenPort, log)
	clear(priv[:])
	if err != nil {
		log.Error("cannot create the device", "err", err)
		return 1
	}
	defer dev.Close()
	port, code := bringUp(ctx, d, dev, cfg.ListenPort)
	if code >= 0 {
		return code
	}
	// The program is checked once, before the key is derived. A running
	// plugin that loses access polls Self and Derive again but does not
	// re-judge the program: that must not end the store loop silently.
	w.vet = nil
	log.Info("up", "port", port, "key", self.Key)
	if d.Ready != nil {
		d.Ready(handle{dev: dev, port: port, key: self.Key})
	}
	return (&runner{d: d, cfg: cfg, self: self, dev: dev, port: port, sc: sc, w: w, mesh: st.Mesh,
		active: st.State == "active"}).run(ctx)
}

func readConfig(ctx context.Context, d Deps) (wglink.Config, int) {
	var raw, shared json.RawMessage
	if d.ConfigJSON != nil {
		raw = d.ConfigJSON
	} else if _, err := link.ReadSectionsIfServed(ctx, d.LinkSock, &raw, &shared); err != nil {
		if ctx.Err() != nil {
			return wglink.Config{}, 0
		}
		d.Log.Error("cannot read the Link's config", "err", err)
		return wglink.Config{}, 1
	}
	cfg, warns, err := wglink.ParseConfig(raw)
	for _, w := range warns {
		d.Log.Warn(w)
	}
	if w := wglink.SharedWarning(shared); w != "" {
		d.Log.Warn(w)
	}
	if err != nil {
		d.Log.Error(err.Error())
		return cfg, wglink.ExitConfig
	}
	if d.ListenPort != nil {
		cfg.ListenPort = *d.ListenPort
	}
	return cfg, -1
}

// bringUp binds the UDP port, retrying while it is busy, and returns the port
// actually bound. A negative code means success.
func bringUp(ctx context.Context, d Deps, dev *wgdevice.Device, want int) (uint16, int) {
	deadline := d.Clock.Now().Add(d.Timers.PortRetry)
	every := min(200*time.Millisecond, max(d.Timers.PortRetry/20, time.Millisecond))
	for {
		err := dev.Up()
		if err == nil {
			break
		}
		if !wgdevice.IsAddrInUse(err) {
			d.Log.Error("cannot bring the device up", "err", err)
			return 0, 1
		}
		if !d.Clock.Now().Before(deadline) {
			d.Log.Error(fmt.Sprintf("cannot listen on UDP %d: in use (another program or mesh on this host may use it; set listenPort in the Link's config)", want))
			return 0, 1
		}
		d.Log.Info("UDP port busy, retrying", "port", want)
		d.Trace("port-busy")
		if !Sleep(d.Clock, every, ctx.Done()) {
			return 0, 0
		}
	}
	st, err := dev.State()
	if err != nil {
		d.Log.Error("cannot read the device", "err", err)
		return 0, 1
	}
	return st.ListenPort, -1
}

// runner is one run's state, owned by the loop goroutine.
type runner struct {
	d    Deps
	cfg  wglink.Config
	self wglink.Self
	mesh string
	dev  *wgdevice.Device
	port uint16
	sc   *store.Client
	w    *waiter

	ctx    context.Context
	nw     *wgnet.Net
	mgr    *wgdevice.Manager
	res    *wglink.Resolver
	client *link.Client
	check  wglink.AddrCheck
	alarm  *Alarm
	sloop  *storeLoop
	wg     sync.WaitGroup // every goroutine the run starts

	// state reads the device; nil means r.dev.State. A test seam.
	state func() (wgdevice.State, error)

	routesDue bool // the route list changed in this pass and is not sent yet

	view     View
	haveView bool
	active   bool
	frozen   bool

	ifacesAt time.Time
	want     []byte
	pubAt    time.Time // publishing is allowed again at this time
	lastPub  time.Time
	inFlight bool
	pubRes   chan pubResult
	dialFail chan string

	routes  []link.Route
	selfRt  link.Self
	rep     Reporter
	once    Once
	badOnce Once
}

// newNet is the link's network, with the run's trace and its clock.
func newNet(d Deps, stack *netstack.Net, dialFailed func(key string)) *wgnet.Net {
	n := wgnet.New(stack, dialFailed)
	n.Trace = d.Trace
	n.Sleep = func(wait time.Duration, done <-chan struct{}) bool { return Sleep(d.Clock, wait, done) }
	return n
}

// selfName is this node's name, the first label of its host name made
// printable and short: the advert and the route list carry the same one.
func selfName(hostname string) string {
	host, _, _ := strings.Cut(hostname, ".")
	return wglink.SanitizeName(host)
}

// spawn runs f on a goroutine that run waits for before it returns.
func (r *runner) spawn(f func()) {
	r.wg.Add(1)
	joined.Go(&r.wg, f)
}

func (r *runner) run(parent context.Context) int {
	ctx, cancel := context.WithCancel(parent)
	r.ctx = ctx
	var ln net.Listener
	// Whatever way the run ends, nothing it started is left running when it
	// returns: cancel, close the listener, join, then let the channels go.
	defer func() {
		cancel()
		if ln != nil {
			_ = ln.Close()
		}
		r.wg.Wait()
		r.nw.Wait()
		r.res.Wait()
		r.nw.ReplacePeers(nil, r.keysKnown())
	}()
	d, log := r.d, r.d.Log
	r.dialFail = make(chan string, 64)
	r.pubRes = make(chan pubResult, 1)
	r.nw = newNet(d, r.dev.Net, func(key string) {
		select {
		case r.dialFail <- key:
		default:
		}
	})
	r.mgr = wgdevice.NewManager(wgdevice.Config{Keepalive: r.cfg.Keepalive, PendingPoll: d.Timers.PendingPoll,
		SteadyPoll: d.Timers.SteadyPoll, QuietAfter: d.Timers.QuietAfter, FullRound: d.Timers.FullRound, LeftGrace: d.Timers.LeftGrace})
	r.check = wglink.AddrCheck{Tunnel: r.self.Prefix, AllowLoopback: r.cfg.AllowLoopbackEndpoints}
	r.res = wglink.NewResolver(d.Lookup, d.Clock.Now, r.check)
	r.alarm = NewAlarm(d.Clock)
	defer r.alarm.Stop()
	r.rep = Reporter{Every: d.Timers.ReportEvery}
	r.once = Once{Every: time.Hour}
	r.badOnce = Once{Every: 1000 * time.Hour}
	r.selfRt = link.Self{Name: selfName(d.Hostname)}
	r.client = &link.Client{Socket: d.LinkSock, Self: r.selfRt, Net: r.nw, Log: log}
	clientDone := make(chan error, 1)
	r.spawn(func() { clientDone <- r.client.Run(ctx) })
	r.client.Update(r.selfRt, []link.Route{})
	ln, err := r.nw.Listen(r.dev.Addr)
	if err != nil {
		log.Error(err.Error())
		return 1
	}
	r.spawn(func() { r.nw.Serve(ctx, ln, r.client) })
	r.nw.Peers.Replace(nil)
	events := make(chan storeEvent)
	r.sloop = &storeLoop{w: r.w, mesh: r.mesh, key: r.self.Key, events: events}
	r.spawn(func() { r.sloop.run(ctx) })

	code := 0
	r.process(d.Clock.Now())
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case ev := <-events:
			if ev.kind == evRekeyed {
				log.Info("the node's key or mesh changed; restarting")
				code = 1
				break loop
			}
			r.event(ev)
		case res := <-r.pubRes:
			r.published(res)
		case <-r.res.Wake():
		case key := <-r.dialFail:
			r.apply(r.mgr.DialFailed(d.Clock.Now(), key))
		case <-r.alarm.C():
		case err := <-clientDone:
			if ctx.Err() == nil {
				log.Error("the link client stopped", "err", err)
				code = 1
			}
			clientDone <- err
			break loop
		}
		r.process(d.Clock.Now())
	}
	return code
}

func (r *runner) keysKnown() []string {
	var out []string
	for k := range r.mgr.Known() {
		out = append(out, k)
	}
	return out
}

func (r *runner) event(ev storeEvent) {
	switch ev.kind {
	case evView:
		r.view = ReadView(r.self.Node, ev.entries, r.check)
		r.haveView = true
		now := r.d.Clock.Now()
		for _, b := range r.view.Bad {
			if r.badOnce.Allow(now, b.Digest) {
				r.d.Log.Warn("an advert is ignored", "digest", b.Digest, "err", b.Err)
			}
		}
		r.d.Trace("view")
	case evFrozen:
		r.frozen = true
		r.d.Log.Warn("store access was refused; keeping every peer, route and channel as they are")
		r.d.Trace("frozen")
	case evResumed:
		r.frozen = false
		r.active = ev.state == "active"
		r.d.Log.Info("store access is back", "state", ev.state)
		r.d.Trace("resumed")
	}
}

// pubResult is the end of one publish.
type pubResult struct {
	body []byte
	err  error
}

func (r *runner) published(res pubResult) {
	r.inFlight = false
	switch err := res.err; {
	case err == nil:
		// Warren answered: the store holds this body now, as the next view
		// will say. Until it does, do not send it again.
		r.view.Own = res.body
		r.d.Trace("put")
	case refused(err):
		r.d.Trace("put-refused")
		r.frozen = true
		r.sloop.requestFreeze()
	default:
		r.d.Log.Warn("publishing the advert failed", "err", err)
		r.d.Trace("put-failed")
	}
}

// process is what runs after every event: read the interfaces and the device
// if they are due, plan, apply, publish, report, and set the one timer.
func (r *runner) process(now time.Time) {
	r.refreshIfaces(now)
	if !now.Before(r.mgr.NextCheck(now)) {
		r.poll(now)
	}
	if r.haveView {
		r.plan(now)
	}
	if r.routesDue {
		r.routesDue = false
		r.sendRoutes()
	}
	r.publish(now)
	if n, m := r.mgr.Counts(now); r.rep.Report(now, n, m) {
		r.d.Log.Info(fmt.Sprintf("handshake with %d of %d peers", n, m))
	}
	r.arm(now)
}

func (r *runner) refreshIfaces(now time.Time) {
	if now.Before(r.ifacesAt) {
		return
	}
	r.ifacesAt = now.Add(r.d.Timers.IfacePoll)
	var ifs []wglink.Iface
	if r.cfg.AutoEndpoints {
		var err error
		if ifs, err = r.d.Ifaces(); err != nil {
			r.d.Log.Warn("cannot read the interfaces", "err", err)
			return
		}
	}
	cands := wglink.LocalCandidates(r.cfg.Endpoints, r.cfg.AutoEndpoints, ifs, r.port)
	body, err := wglink.EncodeBody(r.self.Key, selfName(r.d.Hostname), cands)
	if err != nil {
		r.d.Log.Error("cannot build the advert", "err", err)
		return
	}
	if !bytes.Equal(r.want, body) {
		r.want = body
		r.d.Trace("want")
	}
}

func (r *runner) poll(now time.Time) {
	readState := r.dev.State
	if r.state != nil {
		readState = r.state
	}
	st, err := readState()
	if err != nil {
		r.d.Log.Warn("cannot read the device", "err", err)
		st = wgdevice.State{}
	}
	r.apply(r.mgr.Observe(now, st))
	r.d.Trace("poll")
}

func (r *runner) plan(now time.Time) {
	peers, names, notes := wglink.Plan(r.self, r.view.Ads, r.mgr.Learned(), r.res.Resolved())
	for _, n := range notes {
		if r.once.Allow(now, n) {
			r.d.Log.Warn(n)
		}
	}
	r.apply(r.mgr.Apply(now, peers))
	if r.ctx.Err() == nil {
		r.res.Want(r.ctx, names)
	}
	if n := r.res.Over(); n > 0 && r.once.Allow(now, "names over the cap") {
		r.d.Log.Warn(fmt.Sprintf("%d names over the resolver cap are not looked up", n))
	}
}

// apply carries out the manager's actions on the device and the channels.
func (r *runner) apply(a wgdevice.Actions) {
	if a.Empty() {
		return
	}
	if err := r.dev.Apply(a, r.cfg.Keepalive); err != nil {
		r.d.Log.Warn("applying peers failed", "err", err)
	}
	if len(a.Add) > 0 || len(a.Remove) > 0 {
		r.nw.ReplacePeers(r.mgr.Known(), a.Remove)
	}
	for range a.Remove {
		r.d.Trace("peer-removed")
	}
	for _, k := range a.Trigger {
		r.spawn(func() { r.nw.Poke(r.ctx, k, 5*time.Second) })
	}
	for _, k := range a.Held {
		if r.once.Allow(r.d.Clock.Now(), "held "+k) {
			r.d.Log.Warn("a peer has the tunnel address of another and waits for it to go", "peer", k)
		}
	}
	for _, k := range a.Flapping {
		if r.once.Allow(r.d.Clock.Now(), "flap "+k) {
			r.d.Log.Warn("a peer's endpoint keeps changing (two hosts with one node key?)", "peer", k)
		}
	}
	if a.Routes {
		r.routesDue = true
	}
}

func (r *runner) sendRoutes() {
	rs := []link.Route{}
	for _, rt := range r.mgr.Routes() {
		rs = append(rs, link.Route{Name: rt.Name, Address: wglink.RouteAddress(rt.Key)})
	}
	r.routes = rs
	r.client.Update(r.selfRt, rs)
	r.d.Trace("routes")
}

func (r *runner) publish(now time.Time) {
	p := Publish{Now: now, Min: r.d.Timers.PublishMin, Last: r.lastPub, Want: r.want, Have: r.view.Own,
		CanPublish: r.active && !r.frozen, InFlight: r.inFlight, HaveView: r.haveView}
	r.pubAt = time.Time{}
	do, wait := p.Decide()
	switch {
	case do:
		r.inFlight, r.lastPub = true, now
		body := json.RawMessage(r.want)
		r.spawn(func() {
			_, err := r.sc.PutStatus(r.ctx, wglink.AdvertName, body)
			select {
			case r.pubRes <- pubResult{body, err}:
			case <-r.ctx.Done():
			}
		})
	case wait > 0:
		r.pubAt = now.Add(wait)
	case p.CanPublish && p.HaveView && !p.InFlight && p.Want != nil:
		r.d.Trace("same")
	}
}

func (r *runner) arm(now time.Time) {
	due, ok := r.res.NextDue()
	if !ok {
		due = time.Time{}
	}
	r.alarm.Set(Earliest(r.mgr.NextCheck(now), due, r.ifacesAt, r.pubAt, r.rep.Next(r.mgr.Counts(now))))
}
