package wgrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgdevice"
	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wglink"
	"github.com/warren-mesh/warren-mesh/plugins/warren-link-wireguard-netstack/internal/wgnet"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

// fakeClock is time that moves only when a test moves it.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

type fakeTimer struct {
	clk     *fakeClock
	c       chan time.Time
	at      time.Time
	stopped bool
}

func (f *fakeTimer) C() <-chan time.Time { return f.c }
func (f *fakeTimer) Stop() bool {
	f.clk.mu.Lock()
	defer f.clk.mu.Unlock()
	was := !f.stopped
	f.stopped = true
	return was
}

func newFakeClock() *fakeClock { return &fakeClock{now: t0} }

func newFakeClockAt(t time.Time) *fakeClock { return &fakeClock{now: t} }

// armedAt says whether a timer that has not fired is set for at.
func (c *fakeClock) armedAt(at time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.timers, func(t *fakeTimer) bool { return !t.stopped && t.at.Equal(at) })
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }

func (c *fakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{clk: c, c: make(chan time.Time, 1), at: c.now.Add(d)}
	if d <= 0 {
		t.c <- c.now
		t.stopped = true
	} else {
		c.timers = append(c.timers, t)
	}
	return t
}

// Advance moves time and fires the timers that are due.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, t := range c.timers {
		if !t.stopped && !t.at.After(c.now) {
			t.stopped = true
			t.c <- c.now
		}
	}
}

func fired(ch <-chan time.Time) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestAlarmFiresAtItsTimeAndIsReplaced(t *testing.T) {
	clk := newFakeClock()
	a := NewAlarm(clk)
	if fired(a.C()) {
		t.Fatal("a disarmed alarm fired")
	}
	a.Set(t0.Add(10 * time.Second))
	clk.Advance(9 * time.Second)
	if fired(a.C()) {
		t.Fatal("fired early")
	}
	a.Set(t0.Add(20 * time.Second)) // replaces
	clk.Advance(time.Second)
	if fired(a.C()) {
		t.Fatal("the replaced time fired")
	}
	clk.Advance(10 * time.Second)
	if !fired(a.C()) {
		t.Fatal("did not fire at its time")
	}
	a.Set(t0)
	if !fired(a.C()) {
		t.Fatal("a past time did not fire at once")
	}
	a.Set(time.Time{})
	if fired(a.C()) {
		t.Fatal("a zero time armed it")
	}
}

func TestEarliestAndBackoff(t *testing.T) {
	if !Earliest(time.Time{}, t0.Add(5), t0.Add(2), time.Time{}).Equal(t0.Add(2)) || !Earliest().IsZero() {
		t.Error("Earliest")
	}
	b := Backoff{Min: time.Second, Max: 30 * time.Second}
	var got []time.Duration
	for range 8 {
		got = append(got, b.Next())
	}
	want := []time.Duration{1, 2, 4, 8, 16, 30, 30, 30}
	for i := range want {
		if got[i] != want[i]*time.Second {
			t.Fatalf("backoff %v", got)
		}
	}
	b.Reset()
	if b.Next() != time.Second {
		t.Error("Reset")
	}
}

func TestSleepEndsWithTheTimerOrDone(t *testing.T) {
	clk := newFakeClock()
	res := make(chan bool, 1)
	go func() { res <- Sleep(clk, time.Second, nil) }()
	testwait.For(t, "the sleeper's timer", func() bool { clk.mu.Lock(); defer clk.mu.Unlock(); return len(clk.timers) == 1 })
	clk.Advance(time.Second)
	if ok, _ := testwait.Recv(t, res, "the sleep to end"); !ok {
		t.Error("the timer did not end the sleep")
	}
	done := make(chan struct{})
	close(done)
	if Sleep(clk, time.Hour, done) {
		t.Error("done did not end the sleep")
	}
}

func TestPublishDecide(t *testing.T) {
	a, b := []byte(`{"x":1,"y":2}`), []byte(`{"y":2, "x":1}`)
	c := []byte(`{"x":2}`)
	base := Publish{Now: t0, Min: 10 * time.Second, Want: a, Have: c, CanPublish: true, HaveView: true}
	cases := []struct {
		name string
		mod  func(*Publish)
		now  bool
		wait time.Duration
	}{
		{"differs", func(*Publish) {}, true, 0},
		{"same body whatever its spacing", func(p *Publish) { p.Have = b }, false, 0},
		{"no advert yet", func(p *Publish) { p.Have = nil }, true, 0},
		{"before the first view", func(p *Publish) { p.HaveView = false }, false, 0},
		{"leaving or frozen", func(p *Publish) { p.CanPublish = false }, false, 0},
		{"one in flight", func(p *Publish) { p.InFlight = true }, false, 0},
		{"nothing wanted yet", func(p *Publish) { p.Want = nil }, false, 0},
		{"rate: 4 s ago", func(p *Publish) { p.Last = t0.Add(-4 * time.Second) }, false, 6 * time.Second},
		{"rate: 10 s ago", func(p *Publish) { p.Last = t0.Add(-10 * time.Second) }, true, 0},
	}
	for _, tc := range cases {
		p := base
		tc.mod(&p)
		if now, wait := p.Decide(); now != tc.now || wait != tc.wait {
			t.Errorf("%s: %v %v, want %v %v", tc.name, now, wait, tc.now, tc.wait)
		}
	}
}

func TestReporterAndOnce(t *testing.T) {
	r := Reporter{Every: time.Minute}
	if !r.Report(t0, 0, 2) {
		t.Fatal("the first report")
	}
	if r.Report(t0.Add(time.Hour), 0, 2) {
		t.Error("an unchanged count was reported")
	}
	if r.Report(t0.Add(10*time.Second), 1, 2) {
		t.Error("a change inside the minute was reported")
	}
	if got := r.Next(1, 2); !got.Equal(t0.Add(time.Minute)) {
		t.Errorf("held change reportable at %v", got)
	}
	if !r.Next(0, 2).IsZero() {
		t.Error("nothing held back")
	}
	if !r.Report(t0.Add(time.Minute), 1, 2) {
		t.Error("the held change was not reported when its time came")
	}
	o := Once{Every: time.Hour}
	if !o.Allow(t0, "k") || o.Allow(t0.Add(59*time.Minute), "k") || !o.Allow(t0.Add(time.Hour), "k") || !o.Allow(t0, "other") {
		t.Error("Once")
	}
}

func advertEntry(node, signer string, body any) store.Entry {
	raw, _ := json.Marshal(body)
	return store.Entry{Signer: signer, Digest: "d-" + node, Object: store.Object{Kind: "Status",
		Metadata: store.Metadata{Name: wglink.AdvertName, Scope: node}, Body: raw}}
}

func TestReadViewSortsOwnFromOthersAndSkipsWhatItShould(t *testing.T) {
	check := wglink.AddrCheck{Tunnel: wglink.Prefix("abcdefghijklmnopqrstuvwxyz234567")}
	key := func(c string) string { return strings.Repeat(c, 64) }
	body := func(k string, extra ...string) map[string]any {
		var cs []map[string]string
		for _, a := range extra {
			cs = append(cs, map[string]string{"addr": a, "kind": "local"})
		}
		return map[string]any{"state": "up", "wg": map[string]any{"v": 1, "key": k, "name": "x", "candidates": cs}}
	}
	other := advertEntry("ed25519:B", "ed25519:B", body(key("b"), "192.0.2.1:7782", "127.0.0.1:1"))
	mine := advertEntry("ed25519:A", "ed25519:A", body(key("a")))
	v2 := advertEntry("ed25519:C", "ed25519:C", map[string]any{"wg": map[string]any{"v": 2}})
	bad := advertEntry("ed25519:D", "ed25519:D", body("not a key"))
	forged := advertEntry("ed25519:E", "ed25519:F", body(key("e")))
	wrong := advertEntry("ed25519:G", "ed25519:G", body(key("f")))
	wrong.Object.Metadata.Name = "x.wireguard-netstack.other"
	v := ReadView("ed25519:A", []store.Entry{other, mine, v2, bad, forged, wrong}, check)
	if string(v.Own) != string(mine.Object.Body) {
		t.Errorf("own %s", v.Own)
	}
	if len(v.Ads) != 1 || v.Ads[0].Node != "ed25519:B" || len(v.Ads[0].Candidates) != 1 {
		t.Fatalf("ads %+v", v.Ads)
	}
	if len(v.Bad) != 1 || v.Bad[0].Digest != "d-ed25519:D" {
		t.Errorf("bad %+v", v.Bad)
	}
	if v.Seen != 3 {
		t.Errorf("seen %d", v.Seen)
	}
}

func TestNotYetAndRefused(t *testing.T) {
	forbidden := &store.Error{Status: 403, Code: "refused"}
	if !refused(forbidden) || refused(&store.Error{Status: 500}) || refused(errors.New("x")) {
		t.Error("refused")
	}
	if w, ok := notYet(forbidden); !ok || !strings.Contains(w, "active member") {
		t.Error("403")
	}
	if w, ok := notYet(&netErr{syscall.ECONNREFUSED}); !ok || !strings.Contains(w, "join a mesh") {
		t.Error("refused connection")
	}
	if _, ok := notYet(&store.Error{Status: 503, Code: "not-available"}); ok {
		t.Error("503 is not a wait")
	}
}

type netErr struct{ error }

func (n *netErr) Unwrap() error { return n.error }

func TestReadInterfacesIsUsable(t *testing.T) {
	ifs, err := ReadInterfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range ifs {
		for _, a := range i.Addrs {
			if !a.Addr.IsValid() || a.Addr.Is4In6() {
				t.Errorf("%s: %v", i.Name, a.Addr)
			}
		}
	}
	// The pure selection takes them as they are.
	_ = wglink.LocalCandidates(nil, true, ifs, 7782)
}

// The name of this node is the same in the advert and in the route list:
// the first label of the host name, printable and short.
func TestSelfNameIsTheSanitisedFirstLabel(t *testing.T) {
	long := strings.Repeat("x", 100)
	for host, want := range map[string]string{
		"host-a.example":      "host-a",
		"plain":               "plain",
		"bad\x01name\x7f.lan": "badname",
		long + ".lan":         strings.Repeat("x", wglink.MaxNameLen),
		"":                    "",
	} {
		if got := selfName(host); got != want {
			t.Errorf("selfName(%q) = %q, want %q", host, got, want)
		}
	}
}

// unitRunner is a runner over a real device that is not up and a state the
// test sets, with the trace counted.
func unitRunner(t *testing.T) (r *runner, st *wgdevice.State, trace *counter, peerKey string) {
	t.Helper()
	trace = &counter{}
	d := Deps{Trace: trace.hit, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}.withDefaults()
	var priv [32]byte
	priv[0], priv[5], priv[31] = 8, 7, 64
	self, _, err := wglink.NewSelf("abcdefghijklmnopqrstuvwxyz234567", "ed25519:self", priv[:])
	if err != nil {
		t.Fatal(err)
	}
	dev, err := wgdevice.Open(self.Addr(), 1420, priv, 0, d.Log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dev.Close)
	st = &wgdevice.State{}
	check := wglink.AddrCheck{Tunnel: self.Prefix, AllowLoopback: true}
	r = &runner{d: d, cfg: wglink.Config{Keepalive: 25}, self: self, dev: dev, ctx: context.Background(),
		mgr: wgdevice.NewManager(wgdevice.Config{Keepalive: 25, PendingPoll: time.Second, SteadyPoll: time.Second, QuietAfter: time.Hour,
			FullRound: time.Hour, LeftGrace: time.Minute}),
		res: wglink.NewResolver(d.Lookup, d.Clock.Now, check), check: check, alarm: NewAlarm(d.Clock),
		client: &link.Client{}, state: func() (wgdevice.State, error) { return *st, nil }, once: Once{Every: time.Hour},
		rep: Reporter{Every: time.Hour}, haveView: true}
	r.nw = wgnet.New(dev.Net, nil)
	t.Cleanup(r.alarm.Stop)
	return r, st, trace, fmt.Sprintf("%064x", 2)
}

func unitAdvert(key, name string) []wglink.Advert {
	return []wglink.Advert{{Node: "ed25519:other", Key: key, Name: name,
		Candidates: []wglink.Candidate{{Addr: "127.0.0.1:9", Kind: wglink.KindConfig}}}}
}

// One pass of process sends at most one route update, whatever the poll and
// the plan each found: a handshake that makes a route and a rename of that
// peer in the same pass are one list.
func TestOnePassSendsOneRouteUpdate(t *testing.T) {
	r, st, trace, peerKey := unitRunner(t)
	r.view.Ads = unitAdvert(peerKey, "one")
	r.process(t0)
	if n := trace.count("routes"); n != 0 {
		t.Fatalf("%d route updates before any handshake", n)
	}
	*st = wgdevice.State{Peers: map[string]wgdevice.PeerInfo{peerKey: {Key: peerKey, Handshake: t0.Add(time.Second)}}}
	r.view.Ads = unitAdvert(peerKey, "two")
	r.process(t0.Add(time.Minute))
	if n := trace.count("routes"); n != 1 {
		t.Errorf("one pass sent %d route updates, want 1", n)
	}
	if rs := r.mgr.Routes(); len(rs) != 1 || rs[0].Name != "two" {
		t.Errorf("routes %+v", rs)
	}
	r.process(t0.Add(2 * time.Minute))
	if n := trace.count("routes"); n != 1 {
		t.Errorf("a pass with no change sent an update (%d in all)", n)
	}
}

// A peer that goes after its grace is taken out of the table and its open
// channels are interrupted, by apply and at once.
func TestApplyRemovalInterruptsTheChannelsOfTheGonePeer(t *testing.T) {
	r, _, trace, peerKey := unitRunner(t)
	r.view.Ads = unitAdvert(peerKey, "one")
	r.process(t0)
	if _, ok := r.nw.Peers.Addr(peerKey); !ok {
		t.Fatal("the peer is not in the table")
	}
	a, b := net.Pipe()
	defer b.Close()
	oc := own.Wrap(a)
	defer oc.Close()
	r.nw.Chans.Add(peerKey, oc)
	r.view.Ads = nil
	r.process(t0.Add(time.Second)) // leaves the plan, stays for the grace
	if isDone(oc) {
		t.Fatal("the channel was interrupted inside the grace")
	}
	r.process(t0.Add(2 * time.Minute))
	if !isDone(oc) {
		t.Error("the removed peer's channel is still open")
	}
	if _, ok := r.nw.Peers.Addr(peerKey); ok {
		t.Error("the removed peer is still in the table")
	}
	if trace.count("peer-removed") != 1 {
		t.Errorf("peer-removed %d times", trace.count("peer-removed"))
	}
}

func isDone(c *own.Conn) bool {
	select {
	case <-c.Done():
		return true
	default:
		return false
	}
}

// timerLog is a clock that remembers the timers it was asked for.
type timerLog struct {
	*fakeClock
	asked []time.Duration
}

func (c *timerLog) NewTimer(d time.Duration) Timer {
	c.asked = append(c.asked, d)
	return c.fakeClock.NewTimer(d)
}

// The run's network backs off on the run's clock, not on real time.
func TestNewNetWaitsOnTheRunsClock(t *testing.T) {
	clk := &timerLog{fakeClock: newFakeClock()}
	n := newNet(Deps{Clock: clk}.withDefaults(), nil, nil)
	closed := make(chan struct{})
	close(closed)
	if n.Sleep(5*time.Millisecond, closed) {
		t.Error("a wait that was cut short passed")
	}
	if !slices.Equal(clk.asked, []time.Duration{5 * time.Millisecond}) {
		t.Errorf("the run's clock was asked for %v", clk.asked)
	}
}
