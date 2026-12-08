package linkapi

import (
	"bufio"
	"bytes"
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
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/handover"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testfd"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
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
	in     chan *own.Conn
	sock   string
	cancel context.CancelFunc // stops the plugin

	incMu sync.Mutex
	inc   func(*own.Conn, string, func()) // what Warren does with an incoming channel

	dialMu sync.Mutex
	dialed []net.Conn // connections a test opened or was handed and keeps open
	over   bool       // the test ended: what arrives later is closed at once
}

// keep closes c when the test ends, or now if it has. Safe from any goroutine
// (a server goroutine can hand over a channel after the test returned).
func (r *rig) keep(c net.Conn) {
	r.dialMu.Lock()
	defer r.dialMu.Unlock()
	if r.over {
		c.Close()
		return
	}
	r.dialed = append(r.dialed, c)
}

// setIncoming replaces what Warren does with an incoming channel. The
// server is already serving, so the swap goes through a lock rather than
// writing the server's Handlers.
func (r *rig) setIncoming(f func(*own.Conn, string, func())) {
	r.incMu.Lock()
	r.inc = f
	r.incMu.Unlock()
}

func newRig(t *testing.T) *rig { return newRigWith(t, nil) }

// newRigWith is newRig with tune called on the server before it serves.
func newRigWith(t *testing.T, tune func(*Server)) *rig {
	dir, _ := os.MkdirTemp("", "la")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "link.sock")
	// Warren listens through fsutil, which on macOS reads through the
	// descriptor-closing guard; so does the rig.
	ln, err := fsutil.ListenUnix(sock)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{routes: make(chan []Route, 16), in: make(chan *own.Conn, 16), sock: sock}
	r.s = New("tcp", filepath.Join(dir, "dial.sock"), Handlers{
		Routes: func(rs []Route) { r.routes <- rs },
		Incoming: func(c *own.Conn, address string, done func()) {
			r.incMu.Lock()
			f := r.inc
			r.incMu.Unlock()
			r.keep(c) // the handlers of these tests may never close what they are given
			f(c, address, done)
		},
	})
	r.inc = func(c *own.Conn, _ string, done func()) { done(); r.in <- c }
	if tune != nil {
		tune(r.s)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	t.Cleanup(func() {
		r.dialMu.Lock()
		defer r.dialMu.Unlock()
		r.over = true
		for _, c := range r.dialed {
			c.Close()
		}
	})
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
	_ = c.CloseWrite()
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
	t.Cleanup(func() { a.Close(); b.Close() })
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
	r.setIncoming(func(*own.Conn, string, func()) {}) // never done
	hc := func() (int, error) {
		c, err := net.Dial("unix", r.sock)
		if err != nil {
			return 0, err
		}
		oc := own.Wrap(c)
		r.keep(oc)
		req, _ := http.NewRequest("POST", "http://warren/v1/link/channels", nil)
		_, err = upgrade.Dial(oc, req, "warren-channel")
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
	oc := own.Wrap(c)
	r.keep(oc)
	req, _ := http.NewRequest("POST", "http://warren/v1/link/channels", nil)
	req.Header.Set("X-Warren-Link-Address", address)
	_, err = upgrade.Dial(oc, req, "warren-channel")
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
	r.setIncoming(func(_ *own.Conn, address string, done func()) {
		h.mu.Lock()
		h.dones = append(h.dones, done)
		h.from[link.AddressGroup(address)]++
		h.mu.Unlock()
	})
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
	dir, _ := os.MkdirTemp("", "la")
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
		dir, _ := os.MkdirTemp("", "la")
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

// underlying is the connection a tracked channel wraps.
func underlying(c net.Conn) net.Conn {
	if oc, ok := c.(*own.Conn); ok {
		c = oc.NetConn()
	}
	if u, ok := c.(interface{ Unwrap() net.Conn }); ok {
		return u.Unwrap()
	}
	return c
}

// echoServer answers every connection with what it reads.
func echoServer(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	return ln
}

func roundTrip(t *testing.T, c net.Conn) {
	t.Helper()
	if _, err := c.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	_ = c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the echo answers at once
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("%q %v", buf, err)
	}
}

// A plugin built on sdk/go/link hands over the TCP connection it dialed, so the
// channel Warren gets is that socket and the plugin copies nothing.
func TestDialTakesTheHandedOverConnection(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	ln := echoServer(t)
	c, err := r.s.Dial(context.Background(), ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, ok := underlying(c).(*net.TCPConn); !ok {
		t.Fatalf("channel is a %T, want the handed over *net.TCPConn", underlying(c))
	}
	roundTrip(t, c)
}

// A plugin that does not know the hand over answers a plain 200 and copies
// the bytes itself; Warren uses the connection to dial.sock as before.
func TestDialWithAPluginThatCopies(t *testing.T) {
	ln := echoServer(t)
	dir, _ := os.MkdirTemp("", "la")
	t.Cleanup(func() { os.RemoveAll(dir) })
	dial := filepath.Join(dir, "dial.sock")
	dl, err := net.Listen("unix", dial)
	if err != nil {
		t.Fatal(err)
	}
	defer dl.Close()
	go func() {
		for {
			wc, err := dl.Accept()
			if err != nil {
				return
			}
			go func() {
				req, err := http.ReadRequest(bufio.NewReader(wc))
				if err != nil {
					wc.Close()
					return
				}
				nc, err := net.Dial("tcp", req.RequestURI)
				if err != nil {
					wc.Close()
					return
				}
				io.WriteString(wc, "HTTP/1.1 200 OK\r\n\r\n")
				own.Pipe(context.Background(), own.Wrap(wc), own.Wrap(nc))
			}()
		}
	}()
	s := New("tcp", dial, Handlers{})
	s.held = 1 // up, as if a routes request were held
	c, err := s.Dial(context.Background(), ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, ok := underlying(c).(*net.TCPConn); ok {
		t.Fatal("got a TCP connection from a plugin that did not hand one over")
	}
	roundTrip(t, c)
}

// An incoming TCP connection offered with the request reaches Warren's
// handler as that socket, and the 101 confirms the hand over.
func TestIncomingTakesTheHandedOverConnection(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	testwait.For(t, "the link client to be up", r.c.Up)
	far, mine := tcpPairFor(t)
	go r.c.Incoming(context.Background(), mine, "9.9.9.9:1", nil)
	ch, _ := testwait.Recv(t, r.in, "the incoming channel")
	defer ch.Close()
	if _, ok := underlying(ch).(*net.TCPConn); !ok {
		t.Fatalf("channel is a %T, want the handed over *net.TCPConn", underlying(ch))
	}
	go func() { far.Write([]byte("x")) }()
	buf := make([]byte, 1)
	_ = ch.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the byte is already written
	if _, err := io.ReadFull(ch, buf); err != nil {
		t.Fatal(err)
	}
}

// confirm is the answer of a plugin that hands the connection over.
const confirm = "HTTP/1.1 200 OK\r\n" + handover.Header + ": " + handover.Value + "\r\n\r\n"

// plugin is a hand written link plugin on link.sock: it sends channel
// requests the way sdk/go/link does, and may do what sdk/go/link never would.
type plugin struct {
	t  *testing.T
	c  *net.UnixConn
	br *bufio.Reader
}

// request sends a channel request, with offer if wanted and with what
// attaches to its bytes, and reads the answer. Whatever follows the request
// in the same write is trail.
func (r *rig) request(t *testing.T, offer bool, trail string, attached ...syscall.Conn) (*plugin, *http.Response, error) {
	t.Helper()
	c, err := net.Dial("unix", r.sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	req, _ := http.NewRequest("POST", "http://warren/v1/link/channels", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "warren-channel")
	req.Header.Set("X-Warren-Link-Address", "9.9.9.9:1")
	req.Host = "warren"
	if offer {
		req.Header.Set(handover.Header, handover.Value)
	}
	var b bytes.Buffer
	if err := req.Write(&b); err != nil {
		t.Fatal(err)
	}
	testfd.Attach(t, c, b.String()+trail, attached...)
	resp, br, err := upgrade.ReadResponse(c, req)
	return &plugin{t: t, c: c.(*net.UnixConn), br: br}, resp, err
}

// A request without the header, and one with it that has bytes after it,
// get a plain 101 and the plugin keeps copying; the bytes after the request
// reach Warren's handler, not a hand over.
func TestIncomingCopiesWhenItCannotConfirm(t *testing.T) {
	for _, tc := range []struct {
		name  string
		offer bool
		trail string
	}{
		{"no offer", false, ""},
		{"bytes after the offer", true, "trail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.wantRoutes(t, 0)
			testwait.For(t, "the link client to be up", r.c.Up)
			p, resp, err := r.request(t, tc.offer, tc.trail)
			if err != nil {
				t.Fatal(err)
			}
			if got := resp.Header.Get(handover.Header); got != "" {
				t.Fatalf("confirmed a hand over: %q", got)
			}
			ch, _ := testwait.Recv(t, r.in, "the incoming channel")
			defer ch.Close()
			if _, ok := underlying(ch).(*net.TCPConn); ok {
				t.Fatal("a socket arrived without a hand over")
			}
			go func() { p.c.Write([]byte("-more")) }()
			want := tc.trail + "-more"
			buf := make([]byte, len(want))
			_ = ch.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the bytes are already written
			if _, err := io.ReadFull(ch, buf); err != nil || string(buf) != want {
				t.Fatalf("read %q %v, want %q", buf, err, want)
			}
		})
	}
}

// A descriptor attached to the bytes of an ordinary request is discarded:
// the request is read like any other.
func TestDescriptorOnAnHTTPRequestIsDiscarded(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	testwait.For(t, "the link client to be up", r.c.Up)

	t.Run("a config request", func(t *testing.T) {
		sent := testfd.NewSentinel(t)
		c, err := net.Dial("unix", r.sock)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		testfd.Attach(t, c, "GET /v1/link/config HTTP/1.1\r\nHost: warren\r\n\r\n", sent.File)
		sent.Release()
		res, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil || res.StatusCode != 200 {
			t.Fatalf("answer %v %v", res, err)
		}
		sent.WantGone(t)
	})
	t.Run("a channel request without an offer", func(t *testing.T) {
		sent := testfd.NewSentinel(t)
		_, resp, err := r.request(t, false, "", sent.File)
		sent.Release()
		if err != nil || resp.StatusCode != 101 {
			t.Fatalf("answer %v %v", resp, err)
		}
		ch, _ := testwait.Recv(t, r.in, "the incoming channel")
		defer ch.Close()
		sent.WantGone(t)
	})
	t.Run("a channel request with an offer", func(t *testing.T) {
		sent := testfd.NewSentinel(t)
		p, resp, err := r.request(t, true, "", sent.File)
		sent.Release()
		if err != nil || resp.Header.Get(handover.Header) != handover.Value {
			t.Fatalf("answer %v %v", resp, err)
		}
		far, mine := tcpPairFor(t)
		if err := handover.ReadAsk(p.br); err != nil {
			t.Fatal(err)
		}
		if err := handover.Send(p.c, mine); err != nil {
			t.Fatal(err)
		}
		if err := handover.ReadAck(p.br); err != nil {
			t.Fatal(err)
		}
		ch, _ := testwait.Recv(t, r.in, "the incoming channel")
		defer ch.Close()
		if _, ok := underlying(ch).(*net.TCPConn); !ok {
			t.Fatalf("channel is a %T, want the handed over socket", underlying(ch))
		}
		go func() { far.Write([]byte("x")) }()
		_ = ch.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the byte is already written
		if _, err := io.ReadFull(ch, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		sent.WantGone(t)
	})
}

// refusalTolerant is a test whose reports of a write that Warren's refusal
// beat (a broken pipe, a reset) are not failures.
type refusalTolerant struct{ testing.TB }

func (r refusalTolerant) Error(args ...any) {
	r.Helper()
	if len(args) == 1 {
		if err, ok := args[0].(error); ok && (errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)) {
			return
		}
	}
	r.TB.Error(args...)
}

// An incoming offer that Warren confirmed and the plugin then breaks ends
// the channel, frees its handshake slot and keeps no socket.
func TestIncomingHandOverRefused(t *testing.T) {
	// do is the plugin's part; its result, if any, is a check that runs once
	// Warren has refused. A sentinel travels with the descriptors that are
	// refused, and must be gone from this process afterwards: Warren keeps
	// no socket it refuses.
	// attach is the plugin's write. Warren may refuse and close before the
	// write lands (the wait is short, a loaded machine can outrun it), and
	// then the write fails with a broken pipe or a reset: that is a refusal
	// too, and the checks after the do step are what assert it.
	attach := func(t *testing.T, c net.Conn, conns ...syscall.Conn) {
		testfd.Attach(refusalTolerant{t}, c, "S", conns...)
	}
	two := func(t *testing.T, p *plugin, sent *testfd.Sentinel) func(*testing.T) {
		a, _ := tcpPairFor(t)
		attach(t, p.c, a.(*net.TCPConn), sent.File)
		return nil
	}
	listener := func(t *testing.T, p *plugin, _ *testfd.Sentinel) func(*testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		id := testfd.IDOf(t, ln.(*net.TCPListener))
		attach(t, p.c, ln.(*net.TCPListener))
		return func(t *testing.T) {
			// Only the test's own descriptor for the listener is left.
			if fds := testfd.Snapshot(t).Referring(id); len(fds) != 1 {
				t.Fatalf("%d descriptors refer to the listener, want the test's one: %v", len(fds), fds)
			}
		}
	}
	cases := []struct {
		name string
		do   func(t *testing.T, p *plugin, sent *testfd.Sentinel) func(*testing.T)
	}{
		{"two descriptors", two},
		{"a listener", listener},
		{"no descriptor", func(t *testing.T, p *plugin, _ *testfd.Sentinel) func(*testing.T) {
			attach(t, p.c)
			return nil
		}},
		{"never answers", func(t *testing.T, p *plugin, _ *testfd.Sentinel) func(*testing.T) { return nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRigWith(t, func(s *Server) { s.handoverWait = 100 * time.Millisecond }) // testwait:ok the wait under test, shortened
			r.wantRoutes(t, 0)
			testwait.For(t, "the link client to be up", r.c.Up)
			p, resp, err := r.request(t, true, "")
			if err != nil || resp.Header.Get(handover.Header) != handover.Value {
				t.Fatalf("answer %v %v", resp, err)
			}
			if err := handover.ReadAsk(p.br); err != nil {
				t.Fatal(err)
			}
			sent := testfd.NewSentinel(t)
			defer sent.Release()
			check := tc.do(t, p, sent)
			// Warren ends the channel: the connection reads to its end,
			// with the acknowledgement of nothing.
			_ = p.c.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, Warren's close is what ends it
			if b, err := io.ReadAll(p.br); err != nil || len(b) != 0 {
				t.Fatalf("after the refusal: %q %v, want the end of the connection", b, err)
			}
			if check != nil {
				check(t)
			}
			sent.Release()
			sent.WantGone(t)
			testwait.For(t, "the handshake slot to be freed", func() bool { return r.s.unproven.Load() == 0 })
			select {
			case ch := <-r.in:
				ch.Close()
				t.Fatal("a refused hand over became a channel")
			default:
			}
		})
	}
}

// A channel request that is refused (the link is down) is not asked for a
// socket: the plugin keeps its connection, and the next thing it reads on
// the unix connection is the answer to its next request.
func TestRefusedOfferIsNotAsked(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	r.cancel()
	r.wantRoutes(t, 0)
	p, resp, err := r.request(t, true, "")
	if err != nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("answer %v %v, want 404", resp, err)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(p.c, "GET /v1/link/config HTTP/1.1\r\nHost: warren\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(p.br, nil)
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("the next answer %v %v, want 200", res, err)
	}
}

// tcpPairFor is a connected pair of TCP connections on loopback.
func tcpPairFor(t *testing.T) (a, b net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	a, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err = ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// fakeDialSock serves dial.sock with answer, which gets each connection
// after its CONNECT has been read, and returns a server dialing it. The
// server is up as if a routes request were held.
func fakeDialSock(t *testing.T, answer func(wc net.Conn)) *Server {
	t.Helper()
	dir, _ := os.MkdirTemp("", "la")
	t.Cleanup(func() { os.RemoveAll(dir) })
	dial := filepath.Join(dir, "dial.sock")
	dl, err := net.Listen("unix", dial)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dl.Close() })
	go func() {
		for {
			wc, err := dl.Accept()
			if err != nil {
				return
			}
			go func() {
				if _, err := http.ReadRequest(bufio.NewReader(wc)); err != nil {
					wc.Close()
					return
				}
				answer(wc)
			}()
		}
	}()
	s := New("tcp", dial, Handlers{})
	s.held = 1
	return s
}

// A dial whose caller gives up after the CONNECT went out, while the plugin
// is still dialing, ends with the caller's error. The read of the plugin's
// answer then fails as the connection closes, which once handed bufio a
// negative count and crashed Warren.
func TestDialCancelledWhileThePluginDials(t *testing.T) {
	asked := make(chan net.Conn, 1)
	s := fakeDialSock(t, func(wc net.Conn) { asked <- wc }) // never answers
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res := make(chan error, 1)
	go func() {
		_, err := s.Dial(ctx, "192.0.2.1:9")
		res <- err
	}()
	wc, _ := testwait.Recv(t, asked, "the CONNECT")
	defer wc.Close()
	cancel()
	if err, _ := testwait.Recv(t, res, "the dial to end"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial: %v, want context.Canceled", err)
	}
}

// confirmingPlugin is a dial.sock whose plugin confirms the hand over; step
// runs the rest of the exchange, after the answer, on the unix connection.
func confirmingPlugin(t *testing.T, step func(wc *net.UnixConn)) *Server {
	t.Helper()
	return fakeDialSock(t, func(wc net.Conn) {
		defer wc.Close()
		if _, err := io.WriteString(wc, confirm); err != nil {
			return
		}
		u, _ := handover.Unix(wc)
		step(u)
	})
}

func dialErr(t *testing.T, s *Server, ctx context.Context) error {
	t.Helper()
	c, err := s.Dial(ctx, "192.0.2.1:9")
	if err == nil {
		c.Close()
	}
	return err
}

// A plugin that confirms a hand over and then breaks the exchange ends the
// channel with not-sent; Warren does not fall back to copying, and keeps
// no descriptor it was sent.
func TestDialRefusesABadHandOver(t *testing.T) {
	// Each case is made in the test's goroutine (anything that can fail the
	// test is made here, not in the plugin's handler): do is the plugin's
	// part, wantDetail is in the error Warren gives, and check asserts
	// something that would fail if Warren did not refuse the way it should.
	cases := []struct {
		name string
		prep func(t *testing.T, sent *testfd.Sentinel) (do func(wc *net.UnixConn), wantDetail string, check func(t *testing.T))
	}{
		{"never answers the ask", func(t *testing.T, _ *testfd.Sentinel) (func(*net.UnixConn), string, func(*testing.T)) {
			asked := make(chan struct{}, 1)
			return func(wc *net.UnixConn) {
					if handover.ReadAsk(wc) != nil {
						return
					}
					asked <- struct{}{}
					_, _ = io.Copy(io.Discard, wc) // until Warren gives up and closes
				}, "i/o timeout", func(t *testing.T) {
					testwait.Recv(t, asked, "the ask Warren wrote before waiting")
				}
		}},
		{"no descriptor", func(t *testing.T, _ *testfd.Sentinel) (func(*net.UnixConn), string, func(*testing.T)) {
			return func(wc *net.UnixConn) {
				if handover.ReadAsk(wc) == nil {
					testfd.Attach(t, wc, "S")
				}
			}, "0 descriptors", nil
		}},
		{"two descriptors", func(t *testing.T, sent *testfd.Sentinel) (func(*net.UnixConn), string, func(*testing.T)) {
			a, _ := tcpPairFor(t)
			return func(wc *net.UnixConn) {
				if handover.ReadAsk(wc) == nil {
					testfd.Attach(t, wc, "S", a.(*net.TCPConn), sent.File)
					sent.Release()
				}
			}, "2 descriptors", nil // the sentinel is checked by the caller
		}},
		{"a listener", func(t *testing.T, _ *testfd.Sentinel) (func(*net.UnixConn), string, func(*testing.T)) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { ln.Close() })
			id := testfd.IDOf(t, ln.(*net.TCPListener))
			return func(wc *net.UnixConn) {
					if handover.ReadAsk(wc) == nil {
						testfd.Attach(t, wc, "S", ln.(*net.TCPListener))
					}
				}, "", func(t *testing.T) {
					// Only the test's own descriptor for the listener is
					// left: Warren's copy of it is closed.
					if fds := testfd.Snapshot(t).Referring(id); len(fds) != 1 {
						t.Fatalf("%d descriptors refer to the listener, want the test's one: %v", len(fds), fds)
					}
				}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sent := testfd.NewSentinel(t)
			defer sent.Release()
			do, wantDetail, check := tc.prep(t, sent)
			s := confirmingPlugin(t, func(wc *net.UnixConn) { do(wc) })
			s.handoverWait = 100 * time.Millisecond // testwait:ok the wait under test, shortened
			var de *DialError
			err := dialErr(t, s, context.Background())
			if !errors.As(err, &de) || de.Code != "not-sent" || !strings.Contains(de.Detail, wantDetail) {
				t.Fatalf("Dial: %v, want not-sent containing %q", err, wantDetail)
			}
			if check != nil {
				check(t)
			}
			sent.Release()
			sent.WantGone(t)
		})
	}
}

// Bytes after the answer that confirms a hand over are refused: the plugin
// promised to write nothing until asked.
func TestDialRefusesBytesAfterTheConfirmation(t *testing.T) {
	s := fakeDialSock(t, func(wc net.Conn) {
		io.WriteString(wc, confirm+"junk")
		_, _ = io.Copy(io.Discard, wc)
		wc.Close()
	})
	var de *DialError
	if err := dialErr(t, s, context.Background()); !errors.As(err, &de) || de.Code != "not-sent" || !strings.Contains(de.Detail, "bytes followed") {
		t.Fatalf("Dial: %v, want not-sent for the bytes after the answer", err)
	}
}

// A descriptor attached to the plugin's answer is discarded, whether the
// answer hands over or copies, and the dial goes on as if it had not been
// there.
func TestDescriptorOnAnHTTPAnswerIsDiscarded(t *testing.T) {
	t.Run("a plain answer", func(t *testing.T) {
		sent := testfd.NewSentinel(t)
		s := fakeDialSock(t, func(wc net.Conn) {
			testfd.Attach(t, wc, "HTTP/1.1 200 OK\r\n\r\n", sent.File)
			_, _ = io.Copy(io.Discard, wc)
			wc.Close()
		})
		c, err := s.Dial(context.Background(), "192.0.2.1:9")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		// The answer, and the descriptor with it, reached Warren before Dial
		// returned. Dropping the test's own copy only now keeps the plugin's
		// goroutine from racing the check: the one reference left is Warren's.
		sent.Release()
		sent.WantGone(t)
	})
	t.Run("an answer that hands over", func(t *testing.T) {
		sent := testfd.NewSentinel(t)
		ln := echoServer(t)
		s := fakeDialSock(t, func(wc net.Conn) {
			defer wc.Close()
			testfd.Attach(t, wc, confirm, sent.File)
			sent.Release()
			if err := handover.ReadAsk(wc); err != nil {
				return
			}
			nc, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Error(err)
				return
			}
			defer nc.Close()
			if err := handover.Send(wc, nc); err != nil {
				t.Error(err)
				return
			}
			_ = handover.ReadAck(wc)
		})
		c, err := s.Dial(context.Background(), "192.0.2.1:9")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		roundTrip(t, c)
		sent.WantGone(t)
	})
}

// A dial whose caller gives up while Warren waits for the socket after
// asking ends with the caller's error, not after the plugin's wait.
func TestDialCancelledWhileWaitingForTheSocket(t *testing.T) {
	asked := make(chan struct{})
	s := confirmingPlugin(t, func(wc *net.UnixConn) {
		if handover.ReadAsk(wc) == nil {
			close(asked)
			_, _ = io.Copy(io.Discard, wc)
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res := make(chan error, 1)
	go func() { res <- dialErr(t, s, ctx) }()
	testwait.Closed(t, asked, "the ask to reach the plugin")
	cancel()
	if err, _ := testwait.Recv(t, res, "the dial to end"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial: %v, want context.Canceled", err)
	}
}

// A plugin that kept its copy of a handed over socket and made it blocking
// cannot hang Warren's close of the channel: a read blocked in the kernel
// ignores deadlines and a plain close would wait for it forever.
func TestCloseOfABlockingHandedOverSocket(t *testing.T) {
	warren, far := tcpPairFor(t)
	defer far.Close()
	copyOf, err := warren.(*net.TCPConn).File()
	if err != nil {
		t.Fatal(err)
	}
	defer copyOf.Close()
	copyOf.Fd() // os.File.Fd makes the shared file description blocking
	tc := own.Wrap(warren)
	read := make(chan struct{})
	go func() {
		_, _ = tc.Read(make([]byte, 1))
		close(read)
	}()
	// Let the read reach the kernel; nothing can be observed to say it has.
	time.Sleep(100 * time.Millisecond) // testwait:ok no event marks a read blocked in the kernel
	closed := make(chan struct{})
	go func() {
		_ = tc.Close()
		close(closed)
	}()
	testwait.Recv(t, closed, "the close to return")
	testwait.Recv(t, read, "the blocked read to end")
}

// The link going down interrupts a channel whose socket was handed over, as
// it does one the plugin copies: its owner closes it, and the far end then
// sees the connection fail (a reset: the interrupt aborts a TCP socket).
func TestDownClosesAHandedOverChannel(t *testing.T) {
	r := newRig(t)
	r.wantRoutes(t, 0)
	testwait.For(t, "the link client to be up", r.c.Up)
	far, mine := tcpPairFor(t)
	go r.c.Incoming(context.Background(), mine, "9.9.9.9:1", nil)
	ch, _ := testwait.Recv(t, r.in, "the incoming channel")
	defer ch.Close()
	if _, ok := underlying(ch).(*net.TCPConn); !ok {
		t.Fatalf("channel is a %T, want a handed over socket", underlying(ch))
	}
	r.cancel()
	r.wantRoutes(t, 0)
	testwait.Closed(t, ch.Done(), "the link to interrupt the channel")
	_ = ch.Close()                                              // the link only interrupts: the owner closes
	_ = far.SetReadDeadline(time.Now().Add(testwait.Timeout())) // testwait:ok a safety net on the read, the close is what ends it
	if _, err := far.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Fatalf("the remote end did not see the connection fail after the link went down: %v", err)
	}
}

// A channel in handshake holds one of the link's slots and one of its
// address's, and the lease gives both back, whether it is dropped or moved
// to whoever finishes the handshake.
func TestTakeSlotsLeaseReleasesBoth(t *testing.T) {
	s := New("tcp", "d", Handlers{})
	lease, refusal := s.takeSlots(context.Background(), "10.1.2.3")
	if refusal != "" {
		t.Fatal(refusal)
	}
	if s.unproven.Load() != 1 || len(s.addrs) != 1 {
		t.Fatalf("held %d slots, %d addresses, want 1 and 1", s.unproven.Load(), len(s.addrs))
	}
	lease.Drop()
	lease.Drop()
	if s.unproven.Load() != 0 || len(s.addrs) != 0 {
		t.Fatalf("after Drop: %d slots, %d addresses", s.unproven.Load(), len(s.addrs))
	}
	lease, _ = s.takeSlots(context.Background(), "10.1.2.3")
	done := lease.Move()
	lease.Drop() // moved: nothing left to drop
	if s.unproven.Load() != 1 {
		t.Fatalf("a moved lease released early: %d", s.unproven.Load())
	}
	done()
	done()
	if s.unproven.Load() != 0 || len(s.addrs) != 0 {
		t.Fatalf("after done: %d slots, %d addresses", s.unproven.Load(), len(s.addrs))
	}
	s.unproven.Store(MaxUnproven)
	if l, refusal := s.takeSlots(context.Background(), "10.1.2.3"); l != nil || refusal == "" || len(s.addrs) != 0 {
		t.Fatalf("a full link took a channel: %v %q (%d addresses)", l, refusal, len(s.addrs))
	}
}
