// Package link is the plugin side of the link API (docs/link-api.md).
// It listens on dial.sock for Warren's CONNECT requests, holds a routes
// request open on link.sock, and hands incoming connections to Warren. A
// network only has to say how to dial an address.
package link

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/fsutil"
	"github.com/warren-mesh/warren-mesh/internal/handover"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

// Route and Self as in the link API.
type Route struct {
	Name    string `json:"name"`
	Address string `json:"address"`
}

// Self is this machine on the network.
type Self = Route

// Network is what a link plugin brings.
type Network interface {
	// Dial opens a connection to address.
	Dial(ctx context.Context, address string) (net.Conn, error)
}

// Client serves Warren while Run runs.
type Client struct {
	Socket       string // path of link.sock; dial.sock is made beside it
	Self         Self   // the initial self; Update replaces it
	Net          Network
	Log          *slog.Logger
	Capabilities []string
	Bootstrap    http.Handler

	DialTimeout time.Duration // default 10 s
	BackoffMin  time.Duration // default 1 s
	BackoffMax  time.Duration // default 30 s

	handoverWait time.Duration // default 10 s; tests shorten it

	mu     sync.Mutex
	self   Self
	routes []Route
	set    bool
	kick   chan struct{}
	up     atomic.Bool
}

func (c *Client) log() *slog.Logger {
	if c.Log == nil {
		return slog.Default()
	}
	return c.Log
}

// SetRoutes replaces the routes reported to Warren.
func (c *Client) SetRoutes(rs []Route) {
	c.mu.Lock()
	self := c.Self
	if c.set {
		self = c.self // keep a self an earlier Update set
	}
	c.mu.Unlock()
	c.Update(self, rs)
}

// Update replaces self and the routes reported to Warren. Nothing is sent
// while Self has no address and Update has not been called.
func (c *Client) Update(self Self, rs []Route) {
	c.mu.Lock()
	c.self, c.routes, c.set = self, rs, true
	c.mu.Unlock()
	c.wake()
}

func (c *Client) wake() {
	c.mu.Lock()
	if c.kick == nil {
		c.kick = make(chan struct{}, 1)
	}
	k := c.kick
	c.mu.Unlock()
	select {
	case k <- struct{}{}:
	default:
	}
}

func (c *Client) state() (Self, []Route, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	self := c.self
	if !c.set {
		self = c.Self
	}
	rs := c.routes
	if rs == nil {
		rs = []Route{}
	}
	return self, rs, c.set || c.Self.Address != ""
}

// Run serves until ctx ends: it listens on dial.sock and keeps a routes
// request held on link.sock, reconnecting with backoff.
func (c *Client) Run(ctx context.Context) error {
	dialSock := filepath.Join(filepath.Dir(c.Socket), "dial.sock")
	ln, err := fsutil.ListenUnix(dialSock)
	if err != nil {
		return err
	}
	defer ln.Close()
	go c.serveDial(ctx, ln)
	c.wake() // a first send, if the state is ready already
	lo, hi := c.BackoffMin, c.BackoffMax
	if lo <= 0 {
		lo = time.Second
	}
	if hi <= 0 {
		hi = 30 * time.Second
	}
	back := lo
	for ctx.Err() == nil {
		start := time.Now()
		err := c.hold(ctx)
		if ctx.Err() != nil {
			break
		}
		c.log().Debug("link down", "err", err)
		if time.Since(start) > 30*time.Second {
			back = lo
		}
		select {
		case <-time.After(back):
		case <-ctx.Done():
		}
		back = min(back*2, hi)
	}
	return ctx.Err()
}

// held is one routes request that Warren keeps open.
type held struct {
	cancel context.CancelFunc
	lost   chan struct{}
}

// hold sends the state on a new connection each time it changes, closing the
// previous request once Warren has answered the new one. It returns when the
// current request ends.
func (c *Client) hold(ctx context.Context) error {
	hc := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", c.Socket)
		},
		DisableKeepAlives:     true,
		ResponseHeaderTimeout: 10 * time.Second,
	}}
	var cur *held
	var last []byte
	defer func() {
		c.up.Store(false)
		if cur != nil {
			cur.cancel()
		}
	}()
	for {
		self, rs, ready := c.state()
		body, _ := json.Marshal(map[string]any{"self": self, "routes": rs, "capabilities": c.Capabilities})
		if ready && !bytes.Equal(body, last) {
			rctx, cancel := context.WithCancel(ctx)
			req, _ := http.NewRequestWithContext(rctx, "PUT", "http://warren/v1/link/routes", bytes.NewReader(body))
			resp, err := hc.Do(req)
			if err == nil && resp.StatusCode != http.StatusOK {
				err = upgrade.ReadError(resp)
				resp.Body.Close()
			}
			if err != nil {
				cancel()
				return err
			}
			h := &held{cancel: cancel, lost: make(chan struct{})}
			go func() { _, _ = io.Copy(io.Discard, resp.Body); cancel(); close(h.lost) }()
			if cur != nil {
				cur.cancel()
			}
			cur, last = h, body
			c.up.Store(true)
		}
		var lost chan struct{}
		if cur != nil {
			lost = cur.lost
		}
		c.mu.Lock()
		k := c.kick
		c.mu.Unlock()
		select {
		case <-k:
		case <-lost:
			return fmt.Errorf("warren closed the routes request")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// serveDial answers Warren's CONNECT requests on ln.
func (c *Client) serveDial(ctx context.Context, ln net.Listener) {
	go func() { <-ctx.Done(); ln.Close() }()
	for {
		wc, err := ln.Accept()
		if err != nil {
			return
		}
		go c.connect(ctx, wc)
	}
}

func (c *Client) connect(ctx context.Context, wc net.Conn) {
	_ = wc.SetReadDeadline(time.Now().Add(10 * time.Second))
	br := bufio.NewReader(wc)
	prefix, err := br.Peek(len("CONNECT "))
	if err == nil && string(prefix) != "CONNECT " && c.Bootstrap != nil {
		_ = wc.SetReadDeadline(time.Time{})
		c.serveBootstrap(ctx, upgrade.Wrap(wc, br))
		return
	}
	req, err := http.ReadRequest(br)
	if err != nil {
		reply(wc, http.StatusBadRequest, "bad-request", "want CONNECT <address>")
		return
	}
	_ = wc.SetReadDeadline(time.Time{})
	if req.Method != http.MethodConnect {
		reply(wc, http.StatusBadRequest, "bad-request", "want CONNECT <address>")
		return
	}
	to := c.DialTimeout
	if to <= 0 {
		to = 10 * time.Second
	}
	dctx, cancel := context.WithTimeout(ctx, to)
	// net/http parses a CONNECT authority as a URL and strips userinfo
	// from Host. The Link contract gives the plugin the original address.
	address := req.RequestURI
	nc, err := c.Net.Dial(dctx, address)
	timedOut := dctx.Err() == context.DeadlineExceeded
	cancel()
	if err != nil {
		status := http.StatusBadGateway
		if timedOut {
			status = http.StatusGatewayTimeout
		}
		c.log().Debug("dial failed", "address", address, "err", err)
		reply(wc, status, "not-sent", err.Error())
		return
	}
	// Warren asked for the connection itself: confirm, and hand it over
	// once Warren asks. Warren sends nothing before the answer, so nothing
	// read here is left behind.
	if req.Header.Get(handover.Header) == handover.Value && br.Buffered() == 0 && handover.Possible(wc, nc) {
		if _, err := io.WriteString(wc, "HTTP/1.1 200 OK\r\n"+handover.Header+": "+handover.Value+"\r\n\r\n"); err != nil {
			wc.Close()
			nc.Close()
			return
		}
		c.handOver(wc, br, nc)
		return
	}
	if _, err := io.WriteString(wc, "HTTP/1.1 200 OK\r\n\r\n"); err != nil {
		wc.Close()
		nc.Close()
		return
	}
	upgrade.Pipe(upgrade.Wrap(wc, br), nc)
}

// reply writes an error answer and closes wc.
func reply(wc net.Conn, status int, code, detail string) {
	b, _ := json.Marshal(map[string]string{"error": code, "detail": detail})
	fmt.Fprintf(wc, "HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nX-Warren-Error: %s\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
		status, http.StatusText(status), code, len(b), b)
	wc.Close()
}

// Incoming hands a connection someone opened to this machine to Warren and
// copies bytes until both directions end. past, if not nil, is called once
// Warren has accepted the channel (or refused it).
//
// Whether the link is up is Warren's call (it answers 404 no-target when no
// routes request is held), not Up's: Warren counts a routes request as held
// before its 200 reaches this client, so checking Up here would close a
// connection Warren was ready to take.
func (c *Client) Incoming(ctx context.Context, nc net.Conn, remote string, past func()) {
	if past == nil {
		past = func() {}
	}
	past = sync.OnceFunc(past)
	defer past()
	wc, err := (&net.Dialer{}).DialContext(ctx, "unix", c.Socket)
	if err != nil {
		nc.Close()
		return
	}
	req, _ := http.NewRequest("POST", "http://warren/v1/link/channels", nil)
	req.Header.Set("X-Warren-Link-Address", remote)
	offer := handover.Possible(wc, nc)
	if offer {
		// Offer the connection itself with the request. Warren confirms in
		// its answer once it will take it; an older Warren does not, and the
		// copy here carries the channel as before.
		req.Header.Set(handover.Header, handover.Value)
	}
	ch, resp, err := upgrade.Dial(wc, req, "warren-channel")
	if err != nil {
		c.log().Debug("channel refused", "err", err)
		wc.Close()
		nc.Close()
		return
	}
	past()
	if offer && resp.Header.Get(handover.Header) == handover.Value {
		c.handOver(wc, ch, nc)
		return
	}
	upgrade.Pipe(ch, nc)
}

// handOver is the plugin's side of the exchange in internal/handover, after
// an HTTP message that confirmed it: wait for the ask on r (which holds any
// bytes read past the message), send nc's socket, and keep nc until Warren
// acknowledges or the connection ends, then close everything. A failure
// ends the channel; the stream is no longer plain HTTP.
func (c *Client) handOver(wc net.Conn, r io.Reader, nc net.Conn) {
	defer wc.Close()
	defer nc.Close()
	wait := c.handoverWait
	if wait <= 0 {
		wait = 10 * time.Second
	}
	_ = wc.SetDeadline(time.Now().Add(wait))
	if err := handover.ReadAsk(r); err != nil {
		c.log().Debug("no ask for the socket", "err", err)
		return
	}
	if err := handover.Send(wc, nc); err != nil {
		c.log().Debug("socket not handed over", "err", err)
		return
	}
	// Whatever ends this read (the acknowledgement, the end of the
	// connection, the timeout) lets nc go: Warren either holds its own copy
	// by now or has given up.
	_ = handover.ReadAck(r)
}

// Up reports whether Warren has accepted the routes request, so incoming
// channels can be handed over.
func (c *Client) Up() bool { return c.up.Load() }

// ReadConfig reads the config section supplied by the Link role.
func ReadConfig(ctx context.Context, socket string, config any) error {
	return ReadSections(ctx, socket, config, nil)
}

// ReadSections reads the Link's two sections: config (this node's own
// values) into config and shared (what every node of the mesh carries
// identically) into shared. Either may be nil to skip it; a section the
// server leaves out reads as empty.
func ReadSections(ctx context.Context, socket string, config, shared any) error {
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://warren/v1/link/config", nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return upgrade.ReadError(res)
	}
	var body struct{ Config, Shared json.RawMessage }
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&body); err != nil {
		return err
	}
	for _, s := range []struct {
		raw json.RawMessage
		to  any
	}{{body.Config, config}, {body.Shared, shared}} {
		if s.to == nil || len(s.raw) == 0 {
			continue
		}
		if err := json.Unmarshal(s.raw, s.to); err != nil {
			return err
		}
	}
	return nil
}

// ReadConfigIfServed reads the Link config when Warren serves the Link role on
// socket (the socket exists), retrying for a few seconds while it starts. It
// reports false, and leaves config alone, when there is no such socket: the
// plugin then runs standalone on its flags.
func ReadConfigIfServed(ctx context.Context, socket string, config any) (bool, error) {
	return ReadSectionsIfServed(ctx, socket, config, nil)
}

// ReadSectionsIfServed is ReadConfigIfServed for both sections.
func ReadSectionsIfServed(ctx context.Context, socket string, config, shared any) (bool, error) {
	if _, err := os.Lstat(socket); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	var err error
	for i := 0; i < 20; i++ {
		if err = ReadSections(ctx, socket, config, shared); err == nil {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return false, err
}

// listenWait is how long ListenRetry waits for a busy address; tests
// shorten it.
var listenWait = 10 * time.Second

// ListenRetry listens on a TCP address, retrying for up to 10 seconds while
// it is in use: the instance being replaced releases its port a moment
// after the new one starts. The error names the address and says what a
// clash usually means.
func ListenRetry(ctx context.Context, addr string) (net.Listener, error) {
	deadline := time.Now().Add(listenWait)
	for {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln, nil
		}
		if time.Now().After(deadline) || !errors.Is(err, syscall.EADDRINUSE) {
			return nil, fmt.Errorf("cannot listen on %s: %w (another program or mesh on this host may use this port; set a different port in the Link's shared section)", addr, err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

type oneListener struct {
	net.Conn
	once     sync.Once
	done     chan struct{}
	accepted bool
}

func (l *oneListener) Addr() net.Addr { return l.Conn.LocalAddr() }
func (l *oneListener) Accept() (net.Conn, error) {
	if !l.accepted {
		l.accepted = true
		return l, nil
	}
	<-l.done
	return nil, net.ErrClosed
}
func (l *oneListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return l.Conn.Close()
}
func (c *Client) serveBootstrap(ctx context.Context, conn net.Conn) {
	ln := &oneListener{Conn: conn, done: make(chan struct{})}
	srv := &http.Server{Handler: c.Bootstrap, ReadHeaderTimeout: 10 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	srv.SetKeepAlivesEnabled(false)
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	_ = srv.Serve(ln)
}

// AddressGroup is how Warren groups the remote address a plugin gives with
// an incoming channel (X-Warren-Link-Address) for its limit of channels in
// handshake per address: the IP without its port, IPv6 by /64, "" for
// loopback and for no address (not limited per address), else the address
// without its port as given. A /64 is usually a whole LAN segment (and
// fe80::/64 is every link-local address), while one host can pick any
// address in its /64: grouping by less would let one host take every
// slot. So nodes on one IPv6 LAN share an address's slots, as machines
// behind one IPv4 NAT address do.
func AddressGroup(address string) string {
	host := address
	if h, _, err := net.SplitHostPort(address); err == nil {
		host = h
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	ip = ip.WithZone("").Unmap()
	if ip.IsLoopback() {
		return ""
	}
	if ip.Is6() {
		p, _ := ip.Prefix(64)
		return p.String()
	}
	return ip.String()
}
