package linkapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/testwait"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/link"
)

type tcpNet struct{}

func (tcpNet) Dial(ctx context.Context, a string) (net.Conn, error) {
	var d net.Dialer
	return d.DialContext(ctx, "tcp", a)
}

type rig struct {
	s      *Server
	c      *link.Client
	routes chan []Route
	in     chan net.Conn
	sock   string
	cancel context.CancelFunc // stops the plugin
}

func newRig(t *testing.T) *rig {
	dir, _ := os.MkdirTemp("/tmp", "la")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "link.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{routes: make(chan []Route, 16), in: make(chan net.Conn, 16), sock: sock}
	r.s = New("tcp", filepath.Join(dir, "dial.sock"), Handlers{
		Routes:   func(rs []Route) { r.routes <- rs },
		Incoming: func(c net.Conn, _ string, done func()) { done(); r.in <- c },
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go r.s.Serve(ctx, ln)
	r.c = &link.Client{Socket: sock, Self: link.Self{Name: "a", Address: "x"}, Net: tcpNet{}, BackoffMin: 10 * time.Millisecond}
	pctx, pcancel := context.WithCancel(ctx)
	r.cancel = pcancel
	go r.c.Run(pctx)
	return r
}

func (r *rig) wantRoutes(t *testing.T, n int) {
	t.Helper()
	rs, _ := testwait.Recv(t, r.routes, "a routes delivery")
	if len(rs) != n {
		t.Fatalf("routes %v, want %d", rs, n)
	}
}

func TestRoutesNewestWinsAndDown(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	if self, up := r.s.Up(); !up || self.Address != "x" {
		t.Fatalf("up=%v self=%v", up, self)
	}
	r.c.SetRoutes([]link.Route{{Name: "b", Address: "127.0.0.1:1"}})
	r.wantRoutes(t, 1)
	if rs := r.s.Routes(); len(rs) != 1 {
		t.Fatalf("%v", rs)
	}
	if _, up := r.s.Up(); !up {
		t.Fatal("link dropped while the plugin handed over to a newer request")
	}
	r.cancel()
	r.wantRoutes(t, 0) // nil on down
	if _, up := r.s.Up(); up || r.s.Routes() != nil {
		t.Fatal("still up")
	}
}

func TestDialFailureAndRoundTrip(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var de *DialError
	if _, err := r.s.Dial(ctx, "127.0.0.1:1"); !errors.As(err, &de) || de.Code != "not-sent" {
		t.Fatalf("want not-sent, got %v", err)
	}
	echo, _ := net.Listen("tcp", "127.0.0.1:0")
	defer echo.Close()
	go func() {
		c, err := echo.Accept()
		if err == nil {
			io.Copy(c, c)
			c.Close()
		}
	}()
	c, err := r.s.Dial(ctx, echo.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Write([]byte("ping"))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("%q %v", buf, err)
	}
	// Half close passes through: the echo ends, we see EOF.
	upgrade.CloseWrite(c)
	if _, err := c.Read(buf); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestDownClosesChannels(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	testwait.For(t, "the link client to be up", r.c.Up)
	// An incoming channel through the plugin client.
	a, b := net.Pipe()
	go r.c.Incoming(context.Background(), b, "9.9.9.9:1", nil)
	ch, _ := testwait.Recv(t, r.in, "the incoming channel")
	go func() { a.Write([]byte("x")) }()
	buf := make([]byte, 1)
	if _, err := io.ReadFull(ch, buf); err != nil {
		t.Fatal(err)
	}
	r.cancel()
	r.wantRoutes(t, 0)
	ch.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok deadline passed to product code, scaled
	if _, err := ch.Read(buf); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("channel survived the link going down: %v", err)
	}
	if _, err := r.s.Dial(context.Background(), "127.0.0.1:1"); !errors.Is(err, ErrNoLink) {
		t.Fatalf("want ErrNoLink, got %v", err)
	}
}

func TestUnprovenLimit(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	r.s.h.Incoming = func(net.Conn, string, func()) {} // never done
	hc := func() (int, error) {
		c, err := net.Dial("unix", r.sock)
		if err != nil {
			return 0, err
		}
		req, _ := http.NewRequest("POST", "http://warren/v1/link/channels", nil)
		_, _, err = upgrade.Dial(c, req, "warren-channel")
		var e *upgrade.Error
		if errors.As(err, &e) {
			return e.Status, nil
		}
		return 101, err
	}
	for i := 0; i < MaxUnproven; i++ {
		if st, err := hc(); st != 101 || err != nil {
			t.Fatalf("channel %d: %d %v", i, st, err)
		}
	}
	if st, _ := hc(); st != 429 {
		t.Fatalf("want 429, got %d", st)
	}
}

// channelFrom asks for an incoming channel the way a plugin does, from
// address, and returns the status: 101 or the refusal.
func (r *rig) channelFrom(address string) int {
	c, err := net.Dial("unix", r.sock)
	if err != nil {
		return 0
	}
	req, _ := http.NewRequest("POST", "http://warren/v1/link/channels", nil)
	req.Header.Set("X-Warren-Link-Address", address)
	_, _, err = upgrade.Dial(c, req, "warren-channel")
	var e *upgrade.Error
	if errors.As(err, &e) {
		return e.Status
	}
	if err != nil {
		return 0
	}
	return 101
}

// held records the channels Warren took and never proves.
type heldChannels struct {
	mu    sync.Mutex
	dones []func()
	from  map[string]int
}

func holdChannels(r *rig) *heldChannels {
	h := &heldChannels{from: map[string]int{}}
	r.s.h.Incoming = func(_ net.Conn, address string, done func()) {
		h.mu.Lock()
		h.dones = append(h.dones, done)
		h.from[link.AddressGroup(address)]++
		h.mu.Unlock()
	}
	return h
}

func (h *heldChannels) count(group string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.from[group]
}

func (r *rig) addressRefs(group string) int {
	r.s.addrMu.Lock()
	defer r.s.addrMu.Unlock()
	if a := r.s.addrs[group]; a != nil {
		return a.refs
	}
	return 0
}

// One address that keeps channels in handshake (idle connections it
// re-opens) cannot take the link's slots: a second address still gets its
// channel to Warren at once. Before, MaxUnproven idle channels from any
// address refused every new session, join and stream.
func TestUnprovenPerAddress(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	held := holdChannels(r)
	const attacker = "203.0.113.7"
	n := MaxUnprovenPerAddress + MaxUnprovenWaiting
	results := make(chan int, n)
	for i := range n {
		go func() { results <- r.channelFrom(net.JoinHostPort(attacker, strconv.Itoa(4000+i))) }()
	}
	testwait.For(t, "the address's channels in handshake and waiting", func() bool {
		return held.count(attacker) == MaxUnprovenPerAddress && r.addressRefs(attacker) == n
	})
	if st := r.channelFrom(attacker + ":5000"); st != http.StatusTooManyRequests {
		t.Fatalf("one more channel from the full address: %d, want 429", st)
	}
	if st := r.channelFrom("198.51.100.3:4000"); st != 101 {
		t.Fatalf("a channel from another address: %d, want 101", st)
	}
	// A slot of the full address frees: one waiting channel takes it.
	held.mu.Lock()
	done := held.dones[0]
	held.mu.Unlock()
	done()
	if st, _ := testwait.Recv(t, results, "a waiting channel to go through"); st != 101 {
		t.Fatalf("waiting channel: %d, want 101", st)
	}
}

// A channel waits for a slot of its address only so long, then is refused.
func TestUnprovenWaitEnds(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	held := holdChannels(r)
	r.s.addrWait = 20 * time.Millisecond
	for i := range MaxUnprovenPerAddress {
		if st := r.channelFrom("[2001:db8::" + strconv.Itoa(i+1) + "]:4000"); st != 101 {
			t.Fatalf("channel %d: %d", i, st)
		}
	}
	// The slots are taken before the channel is answered.
	if got := r.addressRefs("2001:db8::/64"); got != MaxUnprovenPerAddress {
		t.Fatalf("%d slots taken for the /64, want %d", got, MaxUnprovenPerAddress)
	}
	// Warren is handed a channel only after its 101 is written, so the
	// last one may reach Incoming a moment after channelFrom returns.
	testwait.For(t, "Warren to hold the /64's channels", func() bool { return held.count("2001:db8::/64") == MaxUnprovenPerAddress })
	// Another address of the same /64 counts against the same slots.
	if st := r.channelFrom("[2001:db8::ffff]:4000"); st != http.StatusTooManyRequests {
		t.Fatalf("channel after the wait: %d, want 429", st)
	}
	testwait.For(t, "the waiter to be forgotten", func() bool { return r.addressRefs("2001:db8::/64") == MaxUnprovenPerAddress })
}

func TestAddressGroupForLimits(t *testing.T) {
	for in, want := range map[string]string{
		"203.0.113.7:4000":         "203.0.113.7",
		"203.0.113.7":              "203.0.113.7",
		"[::ffff:203.0.113.7]:1":   "203.0.113.7",
		"[2001:db8:1:2:3::4]:4000": "2001:db8:1:2::/64",
		"[fe80::1%eth0]:4000":      "fe80::/64",
		"127.0.0.1:4000":           "",
		"127.8.9.1:4000":           "",
		"[::1]:4000":               "",
		"":                         "",
		"pi.example.ts.net:7778":   "pi.example.ts.net",
		"user@host":                "user@host",
	} {
		if got := link.AddressGroup(in); got != want {
			t.Errorf("AddressGroup(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDialRefusesUnwritableAddress(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	for name, a := range map[string]string{
		"crlf":    "a:1\r\nX: y",
		"lf":      "a\nb",
		"space":   "a b",
		"control": "a\x00b",
		"empty":   "",
		"long":    string(make([]byte, MaxAddressLen+1)),
	} {
		_, err := r.s.Dial(context.Background(), a)
		var de *DialError
		if !errors.As(err, &de) || de.Code != "not-sent" {
			t.Errorf("%s: %v, want a not-sent DialError", name, err)
		}
	}
}

func TestRoutesAreDeliveredInOrder(t *testing.T) {
	var mu sync.Mutex
	var seq [][]Route
	s := New("tcp", "", Handlers{Routes: func(rs []Route) { mu.Lock(); seq = append(seq, rs); mu.Unlock() }})
	put := func(addr string) (cancel func(), done chan struct{}) {
		ctx, c := context.WithCancel(context.Background())
		body := `{"routes":[{"address":"` + addr + `"}]}`
		req := httptest.NewRequest("PUT", "/v1/link/routes", strings.NewReader(body)).WithContext(ctx)
		done = make(chan struct{})
		go func() { s.mux().ServeHTTP(httptest.NewRecorder(), req); close(done) }()
		return c, done
	}
	c1, d1 := put("one")
	c2, d2 := put("two")
	testwait.For(t, "both route requests to be delivered", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seq) >= 2
	})
	c1()
	<-d1 // the first request is released, a newer one is held: no Routes(nil)
	c2()
	<-d2
	mu.Lock()
	defer mu.Unlock()
	if n := len(seq); n < 3 || seq[n-1] != nil {
		t.Fatalf("deliveries %v: the last must be nil (down)", seq)
	}
	for i, rs := range seq[:len(seq)-1] {
		if rs == nil {
			t.Errorf("delivery %d is nil while a request was still held: %v", i, seq)
		}
	}
}

func TestCloseStopsServing(t *testing.T) {
	dir, _ := os.MkdirTemp("/tmp", "la")
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "link.sock"))
	if err != nil {
		t.Fatal(err)
	}
	s := New("tcp", "", Handlers{})
	done := make(chan error, 1)
	go func() { done <- s.Serve(context.Background(), ln) }()
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", filepath.Join(dir, "link.sock"))
	}}}
	testwait.For(t, "Serve to answer requests", func() bool {
		resp, err := hc.Get("http://link/v1/link/config")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return true
	})
	hc.CloseIdleConnections()
	s.Close()
	testwait.Recv(t, done, "Serve to end after Close")
	if _, err := net.Dial("unix", filepath.Join(dir, "link.sock")); err == nil {
		t.Error("the listener is still open")
	}
	s.Close()
	ln2, _ := net.Listen("unix", filepath.Join(dir, "l2.sock"))
	if err := s.Serve(context.Background(), ln2); err != nil {
		t.Errorf("Serve after Close: %v", err)
	}
}

// GET /v1/link/config carries both sections, each `{}` when empty, and a
// client that knows only `config` still reads it.
func TestConfigEndpointCarriesBothSections(t *testing.T) {
	get := func(s *Server) (string, linkclientBody) {
		dir, _ := os.MkdirTemp("/tmp", "la")
		t.Cleanup(func() { os.RemoveAll(dir) })
		sock := filepath.Join(dir, "link.sock")
		ln, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go s.Serve(ctx, ln)
		hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}}}
		res, err := hc.Get("http://warren/v1/link/config")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		var body linkclientBody
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		return string(raw), body
	}
	h := Handlers{}
	raw, _ := get(New("tcp", "d", h, json.RawMessage(`{"a":1}`), json.RawMessage(`{"b":2}`)))
	if !strings.Contains(raw, `"config":{"a":1}`) || !strings.Contains(raw, `"shared":{"b":2}`) {
		t.Fatalf("both sections: %s", raw)
	}
	for name, s := range map[string]*Server{"none": New("tcp", "d", h), "nil": New("tcp", "d", h, nil, nil), "null": New("tcp", "d", h, json.RawMessage("null"), json.RawMessage("null"))} {
		raw, body := get(s)
		if string(body.Config) != "{}" || string(body.Shared) != "{}" {
			t.Fatalf("%s: missing sections are not {}: %s", name, raw)
		}
	}
	// An old-shape client decodes only `config`.
	_, old := get(New("tcp", "d", h, json.RawMessage(`{"a":1}`), json.RawMessage(`{"b":2}`)))
	var cfg struct{ A int }
	if err := json.Unmarshal(old.Config, &cfg); err != nil || cfg.A != 1 {
		t.Fatalf("old-shape client: %v %+v", err, cfg)
	}
	// Only a change to either section is a different configuration.
	s := New("tcp", "d", h, json.RawMessage(`{"a":1}`), json.RawMessage(`{"b":2}`))
	if !s.ConfigMatches(json.RawMessage(`{"a":1}`), json.RawMessage(`{"b":2}`)) ||
		s.ConfigMatches(json.RawMessage(`{"a":1}`), json.RawMessage(`{"b":3}`)) || s.ConfigMatches(json.RawMessage(`{"a":2}`), json.RawMessage(`{"b":2}`)) {
		t.Fatal("ConfigMatches does not cover both sections")
	}
}

type linkclientBody struct{ Config, Shared json.RawMessage }
