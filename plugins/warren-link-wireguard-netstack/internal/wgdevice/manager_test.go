package wgdevice

import (
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

func at(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }

var testCfg = Config{Keepalive: 25, PendingPoll: 2 * time.Second, SteadyPoll: 30 * time.Second,
	QuietAfter: 90 * time.Second, FullRound: 300 * time.Second, LeftGrace: 600 * time.Second}

func key(b byte) string { return strings.Repeat(string("0123456789abcdef"[b%16]), 64) }

func ap(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }

func peer(b byte, cands ...string) wglink.Peer {
	p := wglink.Peer{Key: key(b), Name: "n" + string(rune('a'+b)), Addr: netip.MustParseAddr("fd00::" + string(rune('1'+b)))}
	for _, c := range cands {
		p.Candidates = append(p.Candidates, ap(c))
	}
	if len(p.Candidates) > 0 {
		p.Quiet = p.Candidates[:1]
	}
	return p
}

func state(handshake time.Time, endpoint string, keys ...string) State {
	st := State{Peers: map[string]PeerInfo{}}
	for _, k := range keys {
		st.Peers[k] = PeerInfo{Key: k, Handshake: handshake, Endpoint: endpoint}
	}
	return st
}

func TestNewPeerIsAddedAndRoutedOnlyAfterAHandshake(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:7782", "192.0.2.2:7782")
	a := m.Apply(at(0), []wglink.Peer{p})
	if len(a.Add) != 1 || len(a.Candidates) != 1 || len(a.Trigger) != 0 || a.Routes {
		t.Fatalf("add: %+v", a)
	}
	if len(m.Routes()) != 0 {
		t.Fatal("a route before a handshake")
	}
	if a := m.Apply(at(1), []wglink.Peer{p}); !a.Empty() {
		t.Errorf("the same plan changed something: %+v", a)
	}
	a = m.Observe(at(2), state(time.Time{}, "set:"+p.Key, p.Key))
	if a.Routes || len(m.Routes()) != 0 {
		t.Fatalf("route without a handshake: %+v", a)
	}
	a = m.Observe(at(3), state(at(3), "192.0.2.2:7782", p.Key))
	if !a.Routes || !a.Learned {
		t.Fatalf("handshake: %+v", a)
	}
	rs := m.Routes()
	if len(rs) != 1 || rs[0].Key != p.Key || rs[0].Name != p.Name {
		t.Errorf("routes %+v", rs)
	}
	if got := m.Learned()[p.Key]; got != ap("192.0.2.2:7782") {
		t.Errorf("learned %v", got)
	}
	if n, total := m.Counts(at(4)); n != 1 || total != 1 {
		t.Errorf("counts %d of %d", n, total)
	}
	// Handshakes lapse, the route stays while the peer is in the plan.
	m.Observe(at(1000), state(at(3), "192.0.2.2:7782", p.Key))
	if len(m.Routes()) != 1 {
		t.Error("route dropped when the handshake lapsed")
	}
	if n, _ := m.Counts(at(1000)); n != 0 {
		t.Errorf("a lapsed handshake counted: %d", n)
	}
}

func TestKeepaliveZeroTriggersAFirstHandshake(t *testing.T) {
	cfg := testCfg
	cfg.Keepalive = 0
	a := NewManager(cfg).Apply(at(0), []wglink.Peer{peer(1, "192.0.2.1:1")})
	if !slices.Equal(a.Trigger, []string{key(1)}) {
		t.Errorf("trigger %v", a.Trigger)
	}
}

func TestPollCadence(t *testing.T) {
	m := NewManager(testCfg)
	if !m.NextCheck(at(0)).Before(at(0).Add(time.Nanosecond)) {
		t.Error("the first check is not due at once")
	}
	m.Observe(at(0), State{})
	if got := m.NextCheck(at(0)); !got.Equal(at(30)) {
		t.Errorf("no peers: next %v", got.Sub(t0))
	}
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	if got := m.NextCheck(at(0)); !got.Equal(at(2)) {
		t.Errorf("pending: next %v", got.Sub(t0))
	}
	m.Observe(at(2), state(time.Time{}, "set:"+p.Key, p.Key))
	m.Observe(at(4), state(at(3), "192.0.2.1:1", p.Key))
	if got := m.NextCheck(at(4)); !got.Equal(at(34)) {
		t.Errorf("settled: next %v", got.Sub(t0))
	}
	// A peer offline for days costs the steady poll once its 90 s are over.
	q := peer(2, "192.0.2.2:1")
	m.Apply(at(100), []wglink.Peer{p, q})
	m.Observe(at(190), state(at(3), "192.0.2.1:1", p.Key))
	if got := m.NextCheck(at(190)); got.Sub(at(190)) != 30*time.Second {
		t.Errorf("long pending: next in %v", got.Sub(at(190)))
	}
}

func TestQuietSetAndFullRound(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1", "192.0.2.2:1")
	m.Apply(at(0), []wglink.Peer{p})
	if a := m.Observe(at(89), state(time.Time{}, "set:"+p.Key, p.Key)); len(a.Quiet) != 0 {
		t.Fatalf("quiet early: %+v", a)
	}
	if got := m.NextCheck(at(89)); got.After(at(91)) {
		t.Errorf("the quiet switch is not a deadline: %v", got.Sub(t0))
	}
	a := m.Observe(at(90), state(time.Time{}, "set:"+p.Key, p.Key))
	if !a.Quiet[p.Key] {
		t.Fatalf("not quiet at 90 s: %+v", a)
	}
	if a := m.Observe(at(300), state(time.Time{}, "set:"+p.Key, p.Key)); len(a.Quiet) != 0 {
		t.Errorf("full round early: %+v", a)
	}
	a = m.Observe(at(390), state(time.Time{}, "set:"+p.Key, p.Key))
	if v, ok := a.Quiet[p.Key]; !ok || v {
		t.Fatalf("full set did not return: %+v", a)
	}
	if a := m.Observe(at(479), state(time.Time{}, "set:"+p.Key, p.Key)); len(a.Quiet) != 0 {
		t.Errorf("quiet again early: %+v", a)
	}
	if a := m.Observe(at(480), state(time.Time{}, "set:"+p.Key, p.Key)); !a.Quiet[p.Key] {
		t.Errorf("not quiet 90 s into the new round: %+v", a)
	}
}

func TestChangedCandidatesBringTheFullSetAndResetStalePeers(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	m.Observe(at(90), state(time.Time{}, "set:"+p.Key, p.Key)) // quiet now
	p2 := peer(1, "192.0.2.1:1", "192.0.2.9:1")
	a := m.Apply(at(100), []wglink.Peer{p2})
	if len(a.Candidates) != 1 || a.Quiet[p.Key] || !slices.Equal(a.Reset, []string{p.Key}) {
		t.Fatalf("never shook: %+v", a)
	}
	// A fresh handshake: new candidates, no reset.
	m.Observe(at(101), state(at(101), "192.0.2.1:1", p.Key))
	p3 := peer(1, "192.0.2.1:1", "192.0.2.8:1")
	a = m.Apply(at(110), []wglink.Peer{p3})
	if len(a.Candidates) != 1 || len(a.Reset) != 0 {
		t.Fatalf("fresh peer reset: %+v", a)
	}
	// A stale one gets its endpoint back to the set.
	p4 := peer(1, "192.0.2.1:1", "192.0.2.7:1")
	a = m.Apply(at(101+181), []wglink.Peer{p4})
	if !slices.Equal(a.Reset, []string{p.Key}) {
		t.Errorf("stale peer not reset: %+v", a)
	}
}

func TestDialFailureResets(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	m.Observe(at(1), state(at(1), "192.0.2.1:1", p.Key))
	a := m.DialFailed(at(5), p.Key)
	if !slices.Equal(a.Reset, []string{p.Key}) || a.Quiet[p.Key] {
		t.Errorf("%+v", a)
	}
	if a := m.DialFailed(at(5), key(9)); !a.Empty() {
		t.Errorf("unknown peer: %+v", a)
	}
	if got := m.NextCheck(at(5)); got.After(at(7)) {
		t.Errorf("a reset peer is polled slowly: %v", got.Sub(t0))
	}
}

func TestRemovedPeerKeepsItsRouteOutAndItsDeviceSlotForTheGrace(t *testing.T) {
	m := NewManager(testCfg)
	p, q := peer(1, "192.0.2.1:1"), peer(2, "192.0.2.2:1")
	m.Apply(at(0), []wglink.Peer{p, q})
	m.Observe(at(1), state(at(1), "192.0.2.1:1", p.Key, q.Key))
	a := m.Apply(at(10), []wglink.Peer{q})
	if !a.Routes || len(a.Remove) != 0 {
		t.Fatalf("%+v", a)
	}
	if rs := m.Routes(); len(rs) != 1 || rs[0].Key != q.Key {
		t.Errorf("routes %+v", rs)
	}
	if _, ok := m.Known()[p.Key]; !ok {
		t.Error("peer gone at once")
	}
	if n, total := m.Counts(at(11)); total != 1 || n != 1 {
		t.Errorf("a peer in grace counts: %d of %d", n, total)
	}
	if got := m.NextCheck(at(11)); got.After(at(32)) {
		t.Errorf("grace is not a deadline soon enough: %v", got.Sub(t0))
	}
	if a := m.Observe(at(609), state(at(1), "192.0.2.1:1", p.Key, q.Key)); len(a.Remove) != 0 {
		t.Fatalf("removed early: %+v", a)
	}
	a = m.Observe(at(610), state(at(1), "192.0.2.1:1", p.Key, q.Key))
	if !slices.Equal(a.Remove, []string{p.Key}) {
		t.Fatalf("not removed after the grace: %+v", a)
	}
	if _, ok := m.Known()[p.Key]; ok {
		t.Error("still known")
	}
	if _, ok := m.Learned()[p.Key]; ok {
		t.Error("learned endpoint outlived its peer")
	}
}

func TestReturnWithinGraceIsAPeerAgain(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	m.Observe(at(1), state(at(1), "192.0.2.1:1", p.Key))
	m.Apply(at(10), nil)
	a := m.Apply(at(100), []wglink.Peer{p})
	if len(a.Add) != 0 || !a.Routes {
		t.Fatalf("%+v", a)
	}
	if len(m.Routes()) != 1 {
		t.Error("route not back")
	}
	if a := m.Observe(at(700), state(at(1), "192.0.2.1:1", p.Key)); len(a.Remove) != 0 {
		t.Errorf("a returned peer was removed: %+v", a)
	}
}

func TestFlappingEndpointIsReported(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	var flapped bool
	for i := range 12 {
		a := m.Observe(at(1+i), state(at(1+i), "192.0.2."+strconv.Itoa(i+1)+":1", p.Key))
		if !a.Learned {
			t.Fatalf("round %d: not learned", i)
		}
		flapped = flapped || len(a.Flapping) > 0
	}
	if !flapped {
		t.Error("12 changes in a minute not reported")
	}
}

func TestNextCheckDoesNotSpin(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	now := at(0)
	for range 200 {
		next := m.NextCheck(now)
		if next.Before(now) {
			next = now
		}
		now = next
		m.Observe(now, state(time.Time{}, "set:"+p.Key, p.Key))
		if m.NextCheck(now).Equal(now) {
			t.Fatalf("still due at the time it was observed: %v", now.Sub(t0))
		}
		now = now.Add(time.Millisecond)
	}
}

func TestGracePeersCountTowardTheCapAndGoFirst(t *testing.T) {
	m := NewManager(testCfg)
	var plan []wglink.Peer
	mk := func(i int) wglink.Peer {
		k := fmt.Sprintf("%064x", i+1)
		return wglink.Peer{Key: k, Addr: netip.AddrFrom16([16]byte{0xfd, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, byte(i >> 16), byte(i >> 8), byte(i)})}
	}
	for i := range wglink.MaxPeers {
		plan = append(plan, mk(i))
	}
	m.Apply(at(0), plan)
	// Peers leave the plan one after another, then new ones come: the plan is
	// full again, so those in their grace must go, the longest gone first.
	m.Apply(at(1), plan[2:])
	if got := len(m.Known()); got != wglink.MaxPeers {
		t.Fatalf("known %d", got)
	}
	m.Apply(at(2), plan[3:])
	plan2 := append(slices.Clone(plan[3:]), mk(5000), mk(5001), mk(5002))
	a := m.Apply(at(3), plan2)
	want := []string{plan[0].Key, plan[1].Key, plan[2].Key} // the longest gone first
	if !slices.Equal(a.Remove, want) {
		t.Fatalf("removed %v", a.Remove)
	}
	if got := len(m.Known()); got != wglink.MaxPeers {
		t.Errorf("known %d, want the cap", got)
	}
}

func TestLearnedNeedsAFreshHandshake(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	if a := m.Observe(at(1000), state(at(10), "192.0.2.5:1", p.Key)); a.Learned {
		t.Error("an endpoint was learned from a handshake 990 s old")
	}
	if _, ok := m.Learned()[p.Key]; ok {
		t.Error("learned entry exists")
	}
	if a := m.Observe(at(1001), state(at(1000), "192.0.2.5:1", p.Key)); !a.Learned {
		t.Error("a fresh handshake did not teach the endpoint")
	}
}

func TestRenamedPeerResendsRoutes(t *testing.T) {
	m := NewManager(testCfg)
	p := peer(1, "192.0.2.1:1")
	m.Apply(at(0), []wglink.Peer{p})
	m.Observe(at(1), state(at(1), "192.0.2.1:1", p.Key))
	p.Name = "renamed"
	a := m.Apply(at(2), []wglink.Peer{p})
	if !a.Routes {
		t.Error("a new name did not change the routes")
	}
	if rs := m.Routes(); len(rs) != 1 || rs[0].Name != "renamed" {
		t.Errorf("routes %+v", rs)
	}
}
