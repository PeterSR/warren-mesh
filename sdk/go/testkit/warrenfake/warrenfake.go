// Package warrenfake is the Warren side of the link, admission and store APIs,
// for tests of plugins: it serves link.sock, admission.sock and store.sock in
// a directory. It uses only the standard library, so a plugin module's tests
// can import it from the SDK.
//
// store.sock follows docs/store-api.md and docs/openapi/store.yaml for the
// routes a link plugin uses: the view and watch with the name filter, publish
// Status, derive and self. Children, secrets, artifacts and apply are not
// served (404 unknown). Switches make the fake refuse, withhold the socket or
// act as a node that is leaving.
package warrenfake

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// Route is a route a link reported.
type Route struct {
	Name    string `json:"name"`
	Address string `json:"address"`
}

// Incoming is a channel a peer opened to this machine.
type Incoming struct {
	Address string
	Conn    net.Conn
}

// DialError is an error answer to a CONNECT.
type DialError struct {
	Status int
	Code   string
}

func (e *DialError) Error() string { return fmt.Sprintf("dial refused: %d %s", e.Status, e.Code) }

// Check is an admission check; Route may be nil.
type Check struct {
	ID        string      `json:"id"`
	Direction string      `json:"direction"`
	Claim     string      `json:"claim"`
	Key       string      `json:"key"`
	Route     *CheckRoute `json:"route,omitempty"`
	Code      string      `json:"code"`
}

// CheckRoute is the route context of a check.
type CheckRoute struct {
	Component string `json:"component"`
	Name      string `json:"name"`
	Address   string `json:"address"`
}

// Verdict is a plugin's answer to a check.
type Verdict struct {
	Verdict string `json:"verdict"`
	Node    string `json:"node"`
	Error   string `json:"error"`
	Detail  string `json:"detail"`
}

// Fake serves link.sock and admission.sock.
type Fake struct {
	dir string

	mu        sync.Mutex
	conns     []net.Conn
	routes    []Route
	routesCh  chan struct{} // closed and replaced on each PUT
	self      Route
	held      int           // routes requests held open
	heldCh    chan struct{} // closed and replaced when a routes request arrives
	admSess   int
	admCh     chan struct{}
	verdicts  map[string]chan Verdict
	closed    bool
	listeners []net.Listener
	servers   []*http.Server
	checks    chan Check
	st        *store
	incoming  chan Incoming
	ctx       context.Context
	cancel    context.CancelFunc
}

// New starts a fake in dir (which must exist; keep its path short), with the
// default store configuration.
func New(dir string) (*Fake, error) { return NewWith(dir, StoreConfig{}) }

// NewWith is New with a store configuration.
func NewWith(dir string, cfg StoreConfig) (*Fake, error) {
	ctx, cancel := context.WithCancel(context.Background())
	f := &Fake{dir: dir, ctx: ctx, st: newStore(cfg), cancel: cancel, routesCh: make(chan struct{}), heldCh: make(chan struct{}), admCh: make(chan struct{}),
		verdicts: map[string]chan Verdict{},
		checks:   make(chan Check, 64), incoming: make(chan Incoming, 64)}
	if err := f.serve("link.sock", f.linkHandler()); err != nil {
		cancel()
		return nil, err
	}
	if err := f.serve("admission.sock", f.admissionHandler()); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.serveStore(); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (f *Fake) serve(name string, h http.Handler) error {
	p := filepath.Join(f.dir, name)
	_ = os.Remove(p)
	ln, err := net.Listen("unix", p) // fsutil:ok a plugin test fake cannot import the core's internal packages
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: h}
	f.mu.Lock()
	f.listeners = append(f.listeners, ln)
	f.servers = append(f.servers, srv)
	f.mu.Unlock()
	go func() { _ = srv.Serve(ln) }()
	return nil
}

// Close stops serving and closes every session and channel, as a Warren
// restart would.
func (f *Fake) Close() {
	f.cancel()
	f.mu.Lock()
	f.closed = true
	srvs, conns := f.servers, f.conns
	f.mu.Unlock()
	f.stopStore()
	for _, s := range srvs {
		_ = s.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
}

// isClosed says whether Close has been called.
func (f *Fake) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// hijack answers 101 and returns the raw connection.
func (f *Fake) hijack(w http.ResponseWriter, hdr map[string]string, proto string) (net.Conn, bool) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "no hijack", 500)
		return nil, false
	}
	c, rw, err := hj.Hijack()
	if err != nil {
		return nil, false
	}
	_ = c.SetDeadline(time.Time{})
	s := "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + proto + "\r\n"
	for k, v := range hdr {
		s += k + ": " + v + "\r\n"
	}
	s += "\r\n"
	if _, err := io.WriteString(c, s); err != nil {
		c.Close()
		return nil, false
	}
	wc := &conn{Conn: c, r: rw.Reader}
	f.mu.Lock()
	closed := f.closed
	f.conns = append(f.conns, wc)
	f.mu.Unlock()
	if closed {
		wc.Close()
		return nil, false
	}
	return wc, true
}

type conn struct {
	net.Conn
	r io.Reader
}

func (c *conn) Read(p []byte) (int, error) { return c.r.Read(p) }
func (c *conn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Conn.Close()
}

func jsonError(w http.ResponseWriter, code int, e string) {
	w.Header().Set("X-Warren-Error", e)
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": e, "detail": ""})
}

func (f *Fake) linkHandler() http.Handler {
	mux := http.NewServeMux()
	// A routes request is answered 200 at once and held until the plugin
	// closes it.
	mux.HandleFunc("PUT /v1/link/routes", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Self   Route   `json:"self"`
			Routes []Route `json:"routes"`
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			jsonError(w, 400, "bad-request")
			return
		}
		f.mu.Lock()
		f.held++
		f.self, f.routes = body.Self, body.Routes
		close(f.routesCh)
		f.routesCh = make(chan struct{})
		close(f.heldCh)
		f.heldCh = make(chan struct{})
		f.mu.Unlock()
		w.WriteHeader(200)
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
		case <-f.ctx.Done():
		}
		f.mu.Lock()
		f.held--
		f.mu.Unlock()
	})
	mux.HandleFunc("POST /v1/link/channels", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		ok := f.held > 0
		f.mu.Unlock()
		if !ok {
			jsonError(w, 404, "no-target")
			return
		}
		addr := r.Header.Get("X-Warren-Link-Address")
		if c, ok := f.hijack(w, nil, "warren-channel"); ok {
			f.incoming <- Incoming{Address: addr, Conn: c}
		}
	})
	return mux
}

func (f *Fake) admissionHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/admission/handshake", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // the body must be read before the hijack
		f.mu.Lock()
		f.admSess++
		id := "a" + strconv.Itoa(f.admSess)
		f.mu.Unlock()
		c, ok := f.hijack(w, map[string]string{"X-Warren-Admission-Session": id, "X-Warren-Node": "fake", "X-Warren-Node-Key": "ed25519:fake"}, "h2c-warren")
		if !ok {
			return
		}
		f.mu.Lock()
		close(f.admCh)
		f.admCh = make(chan struct{})
		f.mu.Unlock()
		sm := http.NewServeMux()
		sm.HandleFunc("GET /v1/admission/checks", func(w http.ResponseWriter, r *http.Request) {
			wait, _ := strconv.Atoi(r.URL.Query().Get("wait"))
			out := []Check{}
			select {
			case c := <-f.checks:
				out = append(out, c)
			case <-time.After(time.Duration(wait) * time.Second):
			case <-r.Context().Done():
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"checks": out})
		})
		sm.HandleFunc("POST /v1/admission/checks/{id}/verdict", func(w http.ResponseWriter, r *http.Request) {
			var v Verdict
			if json.NewDecoder(r.Body).Decode(&v) != nil {
				jsonError(w, 400, "bad-request")
				return
			}
			f.mu.Lock()
			ch := f.verdicts[r.PathValue("id")]
			f.mu.Unlock()
			if ch == nil {
				jsonError(w, 404, "no-target")
				return
			}
			ch <- v
			w.WriteHeader(204)
		})
		go func() { _ = serveH2C(f.ctx, c, sm) }()
	})
	return mux
}

// Self is what the newest routes request said about the plugin's machine.
func (f *Fake) Self() Route {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.self
}

// WaitLink waits until a routes request is held open.
func (f *Fake) WaitLink(timeout time.Duration) error {
	f.mu.Lock()
	n, ch := f.held, f.heldCh
	f.mu.Unlock()
	if n > 0 {
		return nil
	}
	return wait(ch, timeout, "routes request")
}

// WaitAdmission waits until an admission session has been made.
func (f *Fake) WaitAdmission(timeout time.Duration) error {
	f.mu.Lock()
	n, ch := f.admSess, f.admCh
	f.mu.Unlock()
	if n > 0 {
		return nil
	}
	return wait(ch, timeout, "admission session")
}

func wait(ch chan struct{}, d time.Duration, what string) error {
	select {
	case <-ch:
		return nil
	case <-time.After(d):
		return fmt.Errorf("no %s within %v", what, d)
	}
}

// WaitRoutes waits until the reported routes satisfy ok, and returns them.
func (f *Fake) WaitRoutes(timeout time.Duration, ok func([]Route) bool) ([]Route, error) {
	deadline := time.After(timeout)
	for {
		f.mu.Lock()
		rs, ch := append([]Route(nil), f.routes...), f.routesCh
		f.mu.Unlock()
		if ok(rs) {
			return rs, nil
		}
		select {
		case <-ch:
		case <-deadline:
			return rs, fmt.Errorf("routes never matched, last: %v", rs)
		}
	}
}

// Dial sends CONNECT addr to the plugin's dial.sock. On 200 it returns the
// connection; otherwise a *DialError.
func (f *Fake) Dial(addr string) (net.Conn, error) {
	c, err := net.DialTimeout("unix", filepath.Join(f.dir, "dial.sock"), 5*time.Second) // fsutil:ok a test fake that stands in for Warren and reads nothing a peer could attach to
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", addr, addr)
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, &http.Request{Method: "CONNECT"})
	if err != nil {
		c.Close()
		return nil, err
	}
	if resp.StatusCode != 200 {
		defer c.Close()
		return nil, &DialError{Status: resp.StatusCode, Code: resp.Header.Get("X-Warren-Error")}
	}
	_ = c.SetDeadline(time.Time{})
	return &conn{Conn: c, r: br}, nil
}

// Incoming yields channels peers opened to this machine.
func (f *Fake) Incoming() <-chan Incoming { return f.incoming }

// Check asks the admission plugin and waits for its verdict.
func (f *Fake) Check(c Check, timeout time.Duration) (Verdict, error) {
	ch := make(chan Verdict, 1)
	f.mu.Lock()
	f.verdicts[c.ID] = ch
	f.mu.Unlock()
	f.checks <- c
	select {
	case v := <-ch:
		return v, nil
	case <-time.After(timeout):
		return Verdict{}, fmt.Errorf("no verdict for %s within %v", c.ID, timeout)
	}
}

// serveH2C serves h over HTTP/2 with prior knowledge on one connection, as
// Warren does on an admission session, until the connection closes or ctx
// ends.
func serveH2C(ctx context.Context, c net.Conn, h http.Handler) error {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	srv := &http.Server{Handler: h, Protocols: &p, ReadHeaderTimeout: 10 * time.Second}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	err := srv.Serve(&oneConn{c: c, done: make(chan struct{})})
	if errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// oneConn is a listener that accepts c once, then blocks until closed.
type oneConn struct {
	c    net.Conn
	once sync.Once
	done chan struct{}
	used bool
}

func (l *oneConn) Accept() (net.Conn, error) {
	if !l.used {
		l.used = true
		return l.c, nil
	}
	<-l.done
	return nil, net.ErrClosed
}

func (l *oneConn) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *oneConn) Addr() net.Addr { return l.c.LocalAddr() }
