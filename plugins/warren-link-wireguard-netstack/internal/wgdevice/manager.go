package wgdevice

import (
	"net/netip"
	"slices"
	"sort"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
)

// HandshakeFresh is how recent a handshake counts as live, and the age past
// which a peer's endpoint is reset when its candidates change.
const HandshakeFresh = 180 * time.Second

// Flap limits: more than flapMax learned-endpoint changes in flapWindow.
const (
	flapMax    = 10
	flapWindow = time.Minute
)

// Config is what the manager needs of the plugin's configuration and timers.
type Config struct {
	Keepalive   int
	PendingPoll time.Duration
	SteadyPoll  time.Duration
	QuietAfter  time.Duration
	FullRound   time.Duration
	LeftGrace   time.Duration
}

// Actions are the changes the shell makes to the device and the bind. The
// shell applies them in the order of the fields: candidate sets, quiet
// switches, resets, additions, removals.
type Actions struct {
	Candidates []wglink.Peer   // candidate sets to write into the bind
	Quiet      map[string]bool // set key -> use the quiet list
	Reset      []string        // peers whose endpoint goes back to their set
	Add        []wglink.Peer   // peers new to the device
	Trigger    []string        // keepalive 0: peers to poke into a first handshake
	Remove     []string        // peers to take off the device, with their channels
	Routes     bool            // the route list changed
	Learned    bool            // the learned endpoints changed: plan again
	Flapping   []string        // peers whose endpoint changed too often
	Held       []string        // plan peers left out: another peer holds their tunnel address
}

// Empty reports whether nothing is to be done.
func (a Actions) Empty() bool {
	return len(a.Candidates) == 0 && len(a.Quiet) == 0 && len(a.Reset) == 0 && len(a.Add) == 0 &&
		len(a.Trigger) == 0 && len(a.Remove) == 0 && !a.Routes && !a.Learned && len(a.Flapping) == 0 && len(a.Held) == 0
}

// Route is a peer to be listed as a route: it completed a handshake and is in
// the plan.
type Route struct {
	Key, Name string
}

type rec struct {
	peer       wglink.Peer
	inPlan     bool
	graceAt    time.Time // when it left the plan
	everShook  bool
	handshake  time.Time
	pending    time.Time // added or reset, and no handshake since; zero otherwise
	fullSince  time.Time // start of the current round of the full set
	quiet      bool
	quietSince time.Time
	learned    netip.AddrPort
	flaps      []time.Time
}

// Manager decides what happens to the device's peers. It takes the time of
// each call, reads no clock and touches no device.
type Manager struct {
	cfg      Config
	recs     map[string]*rec
	lastSeen time.Time // the last Observe
}

// NewManager returns a manager with no peers.
func NewManager(cfg Config) *Manager {
	return &Manager{cfg: cfg, recs: map[string]*rec{}}
}

func sameAddrs(a, b []netip.AddrPort) bool { return slices.Equal(a, b) }

func (m *Manager) stale(r *rec, now time.Time) bool {
	return r.handshake.IsZero() || now.Sub(r.handshake) > HandshakeFresh
}

// reset puts a peer back to its full set, waiting for a handshake.
func (m *Manager) reset(r *rec, now time.Time, a *Actions) {
	r.pending, r.fullSince, r.quiet = now, now, false
	if !slices.Contains(a.Reset, r.peer.Key) {
		a.Reset = append(a.Reset, r.peer.Key)
	}
	if a.Quiet == nil {
		a.Quiet = map[string]bool{}
	}
	a.Quiet[r.peer.Key] = false
}

// Apply takes the plan's peers. A new peer is added with its full set; a peer
// whose candidates changed gets the new sets and the full one back; a peer
// that left the plan loses its route at once and goes after LeftGrace; one
// that returns within the grace is simply a peer again.
func (m *Manager) Apply(now time.Time, peers []wglink.Peer) Actions {
	var a Actions
	inPlan := map[string]bool{}
	for _, p := range peers {
		inPlan[p.Key] = true
		r := m.recs[p.Key]
		if r == nil {
			// wireguard-go gives an address to the peer written last, and
			// removing that peer leaves the address with no owner. So a peer
			// whose address another record holds, one in its grace included,
			// waits: the incumbent keeps it until it is removed, and the
			// newcomer is added by the plan after that. Device, table and
			// plan then always agree on who is behind an address.
			if m.holds(p.Addr) {
				a.Held = append(a.Held, p.Key)
				continue
			}
			r = &rec{peer: p, inPlan: true, pending: now, fullSince: now}
			m.recs[p.Key] = r
			a.Candidates = append(a.Candidates, p)
			a.Add = append(a.Add, p)
			if m.cfg.Keepalive == 0 {
				a.Trigger = append(a.Trigger, p.Key)
			}
			continue
		}
		if !r.inPlan {
			r.inPlan, r.graceAt = true, time.Time{}
			a.Routes = a.Routes || r.everShook
		}
		changed := !sameAddrs(r.peer.Candidates, p.Candidates) || !sameAddrs(r.peer.Quiet, p.Quiet)
		if p.Name != r.peer.Name && r.everShook {
			a.Routes = true
		}
		r.peer = p
		if changed {
			a.Candidates = append(a.Candidates, p)
			r.quiet, r.fullSince = false, now
			if a.Quiet == nil {
				a.Quiet = map[string]bool{}
			}
			a.Quiet[p.Key] = false
			if m.stale(r, now) {
				m.reset(r, now, &a)
			}
		}
	}
	for _, key := range m.keys() {
		if r := m.recs[key]; r.inPlan && !inPlan[key] {
			r.inPlan, r.graceAt = false, now
			a.Routes = a.Routes || r.everShook
		}
	}
	// Peers in their grace count toward the cap and are the first to go when
	// it binds, the longest gone first.
	for len(m.recs) > wglink.MaxPeers {
		var oldest string
		for _, key := range m.keys() {
			if r := m.recs[key]; !r.inPlan && (oldest == "" || r.graceAt.Before(m.recs[oldest].graceAt)) {
				oldest = key
			}
		}
		if oldest == "" {
			break
		}
		a.Remove = append(a.Remove, oldest)
		delete(m.recs, oldest)
	}
	return a
}

// holds reports whether a record already has the tunnel address.
func (m *Manager) holds(addr netip.Addr) bool {
	for _, r := range m.recs {
		if r.peer.Addr == addr {
			return true
		}
	}
	return false
}

// DialFailed marks a peer for an endpoint reset and its full set.
func (m *Manager) DialFailed(now time.Time, key string) Actions {
	var a Actions
	if r := m.recs[key]; r != nil {
		m.reset(r, now, &a)
	}
	return a
}

// Observe takes what the device says: handshakes, endpoints. It also does what
// time asks: quiet switches, the full round, and the end of a grace.
func (m *Manager) Observe(now time.Time, st State) Actions {
	var a Actions
	m.lastSeen = now
	for _, key := range m.keys() {
		r := m.recs[key]
		if info, ok := st.Peers[key]; ok {
			if info.Handshake.After(r.handshake) {
				r.handshake = info.Handshake
			}
			if !r.handshake.IsZero() && !r.everShook {
				r.everShook = true
				a.Routes = a.Routes || r.inPlan
			}
			if !r.pending.IsZero() && !r.handshake.Before(r.pending) {
				r.pending = time.Time{}
			}
			if ap, ok := info.Concrete(); ok && !r.handshake.IsZero() && now.Sub(r.handshake) <= HandshakeFresh && ap != r.learned {
				r.learned = ap
				a.Learned = true
				r.flaps = append(slices.DeleteFunc(r.flaps, func(t time.Time) bool { return now.Sub(t) > flapWindow }), now)
				if len(r.flaps) > flapMax {
					a.Flapping = append(a.Flapping, key)
				}
			}
		}
		switch {
		case !r.inPlan && now.Sub(r.graceAt) >= m.cfg.LeftGrace:
			a.Remove = append(a.Remove, key)
			delete(m.recs, key)
		case !r.pending.IsZero() && !r.quiet && now.Sub(r.fullSince) >= m.cfg.QuietAfter:
			r.quiet, r.quietSince = true, now
			if a.Quiet == nil {
				a.Quiet = map[string]bool{}
			}
			a.Quiet[key] = true
		case r.quiet && now.Sub(r.quietSince) >= m.cfg.FullRound:
			r.quiet, r.fullSince = false, now
			if a.Quiet == nil {
				a.Quiet = map[string]bool{}
			}
			a.Quiet[key] = false
		}
	}
	return a
}

// pollEvery is the poll period now: short while some peer is waiting for its
// first handshake after being added or reset, long otherwise.
func (m *Manager) pollEvery(now time.Time) time.Duration {
	for _, r := range m.recs {
		if !r.pending.IsZero() && now.Sub(r.pending) < m.cfg.QuietAfter {
			return m.cfg.PendingPoll
		}
	}
	return m.cfg.SteadyPoll
}

// NextCheck is when the shell should next read the device and call Observe:
// the next poll, or an earlier time-driven change. Observe at that time does
// the change, so a timer armed at NextCheck cannot spin.
func (m *Manager) NextCheck(now time.Time) time.Time {
	next := m.lastSeen.Add(m.pollEvery(now))
	for _, r := range m.recs {
		var t time.Time
		switch {
		case !r.inPlan:
			t = r.graceAt.Add(m.cfg.LeftGrace)
		case !r.pending.IsZero() && !r.quiet:
			t = r.fullSince.Add(m.cfg.QuietAfter)
		case r.quiet:
			t = r.quietSince.Add(m.cfg.FullRound)
		default:
			continue
		}
		if t.Before(next) {
			next = t
		}
	}
	return next
}

func (m *Manager) keys() []string {
	ks := make([]string, 0, len(m.recs))
	for k := range m.recs {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// Routes are the routes to report: peers in the plan that completed a
// handshake, sorted by key. A listed route stays while the peer is in the plan,
// even if handshakes lapse.
func (m *Manager) Routes() []Route {
	var out []Route
	for _, k := range m.keys() {
		if r := m.recs[k]; r.inPlan && r.everShook {
			out = append(out, Route{Key: k, Name: r.peer.Name})
		}
	}
	return out
}

// Learned is the last concrete address each peer answered from, for Plan.
func (m *Manager) Learned() map[string]netip.AddrPort {
	out := map[string]netip.AddrPort{}
	for k, r := range m.recs {
		if r.learned.IsValid() {
			out[k] = r.learned
		}
	}
	return out
}

// Known is every peer on the device, grace period included, with its tunnel
// address.
func (m *Manager) Known() map[string]netip.Addr {
	out := make(map[string]netip.Addr, len(m.recs))
	for k, r := range m.recs {
		out[k] = r.peer.Addr
	}
	return out
}

// Counts is n peers with a handshake under HandshakeFresh old, of m peers in
// the plan.
func (m *Manager) Counts(now time.Time) (n, total int) {
	for _, r := range m.recs {
		if !r.inPlan {
			continue
		}
		total++
		if !r.handshake.IsZero() && now.Sub(r.handshake) <= HandshakeFresh {
			n++
		}
	}
	return n, total
}
