// Package admission is Warren's side of the admission API
// (docs/admission-api.md): it serves the admission.sock of each component with
// that role, hands out checks and collects verdicts.
package admission

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/h2c"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

// verdictTimeout: a check unanswered after this is reported as a reject with
// error "timeout": a silent plugin must not let a join through by default,
// and nothing overrides a reject.
var verdictTimeout = 10 * time.Second

// Hub holds the admission plugins of a node.
type Hub struct {
	Node    string // this node's name, for the handshake
	NodeKey string

	mu      sync.Mutex
	plugins map[string]*plugin // by component
	next    atomic.Uint64
}

type plugin struct {
	component string
	timeout   time.Duration
	sess      string
	conn      net.Conn
	queue     []*check
	pending   map[string]*check
	wake      chan struct{}
	done      chan struct{}
}

type check struct {
	id   string
	body map[string]any
	res  chan Verdict
	// foreign: the check is about a route that is not the plugin's own, so
	// an accept from it counts as pass.
	foreign bool
	p       *plugin
}

// Check is one admission question: about a key that wants to join
// (direction "in") or about the node this one is joining ("out").
type Check struct {
	Direction string
	Claim     string
	Key       string
	Component string // program of the link the channel came through
	RouteName string
	Address   string
	Code      string // "valid" or "none"
}

// Verdict is one plugin's answer.
type Verdict struct {
	Verdict string `json:"verdict"` // accept, reject, pass
	Node    string `json:"node,omitempty"`
	Error   string `json:"error,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

// NewHub makes an empty hub.
func NewHub() *Hub { return &Hub{plugins: map[string]*plugin{}} }

// handshakeRequest is the body of POST /v1/admission/handshake.
type handshakeRequest struct {
	SoftwareVersion string `json:"software_version"`
	Versions        []int  `json:"versions"`
}

// Limits of the admission API bodies (docs/openapi/admission.yaml).
const (
	maxVersions = 16
	maxShort    = 64   // software version, node name, error code
	maxDetail   = 1024 // free text
)

// Validate checks the handshake: versions is required.
func (r *handshakeRequest) Validate() error {
	if len(r.Versions) == 0 || len(r.Versions) > maxVersions {
		return fmt.Errorf("versions is required: 1 to %d API versions", maxVersions)
	}
	for _, v := range r.Versions {
		if v < 1 {
			return errors.New("versions are positive integers")
		}
	}
	if len(r.SoftwareVersion) > maxShort {
		return fmt.Errorf("software_version is at most %d bytes", maxShort)
	}
	return nil
}

// verdictRequest is the body of POST /v1/admission/checks/{id}/verdict.
type verdictRequest struct {
	Verdict string `json:"verdict"`
	Node    string `json:"node"`
	Error   string `json:"error"`
	Detail  string `json:"detail"`
}

// Validate checks the verdict word and the sizes.
func (r *verdictRequest) Validate() error {
	if r.Verdict != "accept" && r.Verdict != "reject" && r.Verdict != "pass" {
		return errors.New("verdict must be accept, reject or pass")
	}
	if len(r.Node) > maxShort || len(r.Error) > maxShort {
		return fmt.Errorf("node and error are at most %d bytes", maxShort)
	}
	if len(r.Detail) > maxDetail {
		return fmt.Errorf("detail is at most %d bytes", maxDetail)
	}
	return nil
}

// Serve answers the admission socket of component on ln.
func (h *Hub) Serve(ctx context.Context, component string, ln net.Listener) error {
	return h.ServeConfigured(ctx, component, ln, 0, nil)
}

// ServeConfigured supplies the committed role's timeout and handshake config.
func (h *Hub) ServeConfigured(ctx context.Context, component string, ln net.Listener, timeout time.Duration, config json.RawMessage) error {
	return serveMux(ctx, ln, h.sockMuxConfigured(ctx, component, timeout, config))
}

func serveMux(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// sockMux is the routes of the admission socket: the handshake, which turns
// the connection into the session.
func (h *Hub) sockMux(ctx context.Context, component string) *upgrade.Mux {
	return h.sockMuxConfigured(ctx, component, 0, nil)
}

func (h *Hub) sockMuxConfigured(ctx context.Context, component string, timeout time.Duration, config json.RawMessage) *upgrade.Mux {
	mux := upgrade.NewMux()
	mux.HandleFunc("POST /v1/admission/handshake", func(w http.ResponseWriter, r *http.Request) {
		var req handshakeRequest
		if err := upgrade.ReadJSONLenient(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		if !slices.Contains(req.Versions, 1) {
			upgrade.WriteError(w, 426, "unsupported", "admission API version 1")
			return
		}
		if !upgrade.WantUpgrade(w, r, "h2c-warren") {
			return
		}
		id := "a" + strconv.FormatUint(h.next.Add(1), 10)
		hdr := http.Header{}
		hdr.Set("X-Warren-Admission-Session", id)
		if len(config) != 0 {
			hdr.Set("X-Warren-Admission-Config", base64.RawURLEncoding.EncodeToString(config))
		}
		h.mu.Lock()
		hdr.Set("X-Warren-Node", h.Node)
		hdr.Set("X-Warren-Node-Key", h.NodeKey)
		h.mu.Unlock()
		c, err := upgrade.Accept(w, r, "h2c-warren", hdr)
		if err != nil {
			return
		}
		p := &plugin{component: component, timeout: timeout, sess: id, conn: c, pending: map[string]*check{}, wake: make(chan struct{}), done: make(chan struct{})}
		h.mu.Lock()
		if old := h.plugins[component]; old != nil {
			h.endLocked(old)
		}
		h.plugins[component] = p
		h.mu.Unlock()
		_ = h2c.ServeConn(ctx, c, h.session(p))
		h.mu.Lock()
		if h.plugins[component] == p {
			delete(h.plugins, component)
		}
		h.endLocked(p)
		h.mu.Unlock()
	})
	return mux
}

// SetNode sets the name and key told to plugins.
func (h *Hub) SetNode(name, key string) {
	h.mu.Lock()
	h.Node, h.NodeKey = name, key
	h.mu.Unlock()
}

func (h *Hub) endLocked(p *plugin) {
	select {
	case <-p.done:
		return
	default:
	}
	close(p.done)
	if p.conn != nil {
		_ = p.conn.Close() // a replaced session's connection must not linger
	}
	for _, c := range p.pending {
		c.res <- Verdict{Verdict: "pass"}
	}
	p.pending = map[string]*check{}
}

// session is the routes of the HTTP/2 session after the handshake.
func (h *Hub) session(p *plugin) *upgrade.Mux {
	mux := upgrade.NewMux()

	mux.HandleFunc("GET /v1/admission/checks", func(w http.ResponseWriter, r *http.Request) {
		wait, _ := strconv.Atoi(r.URL.Query().Get("wait"))
		t := time.NewTimer(min(time.Duration(wait)*time.Second, 60*time.Second))
		defer t.Stop()
		for {
			h.mu.Lock()
			q := p.queue
			p.queue = nil
			wake := p.wake
			h.mu.Unlock()
			if len(q) > 0 {
				out := make([]map[string]any, len(q))
				for i, c := range q {
					out[i] = c.body
				}
				upgrade.WriteJSON(w, 200, map[string]any{"checks": out})
				return
			}
			select {
			case <-wake:
			case <-t.C:
				upgrade.WriteJSON(w, 200, map[string]any{"checks": []any{}})
				return
			case <-r.Context().Done():
				return
			case <-p.done:
				return
			}
		}
	})
	mux.HandleFunc("POST /v1/admission/checks/{id}/verdict", func(w http.ResponseWriter, r *http.Request) {
		var req verdictRequest
		if err := upgrade.ReadJSONLenient(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		v := Verdict(req)
		h.mu.Lock()
		c := p.pending[r.PathValue("id")]
		delete(p.pending, r.PathValue("id"))
		h.mu.Unlock()
		if c == nil {
			upgrade.WriteError(w, 404, "no-target", "no such check")
			return
		}
		if c.foreign && v.Verdict == "accept" {
			v = Verdict{Verdict: "pass"} // an accept only counts for the plugin's own route
		}
		c.res <- v
		w.WriteHeader(204)
	})
	return mux
}

// Ask asks every connected plugin about c and returns their verdicts. Route
// context goes only to the plugin of the component the channel came through,
// and only that plugin's accept counts for a route. A check not answered in
// verdictTimeout is taken back from the plugin and reported as
// Verdict{"reject", Error: "timeout"}; a verdict that is ready when the time
// is up wins over the expired context.
func (h *Hub) Ask(ctx context.Context, c Check) []Verdict {
	h.mu.Lock()
	results := make([]chan Verdict, 0, len(h.plugins))
	for comp, p := range h.plugins {
		body := map[string]any{"direction": c.Direction, "claim": c.Claim, "key": c.Key, "code": c.Code}
		own := comp == c.Component
		if own {
			body["route"] = map[string]string{"component": c.Component, "name": c.RouteName, "address": c.Address}
		}
		id := "c" + strconv.FormatUint(h.next.Add(1), 10)
		body["id"] = id
		ch := &check{id: id, body: body, res: make(chan Verdict, 1), foreign: c.Component != "" && !own, p: p}
		p.pending[id] = ch
		p.queue = append(p.queue, ch)
		close(p.wake)
		p.wake = make(chan struct{})
		timeout := p.timeout
		if timeout <= 0 {
			timeout = verdictTimeout
		}
		tctx, cancel := context.WithTimeout(ctx, timeout)
		result := make(chan Verdict, 1)
		results = append(results, result)
		go func() {
			defer cancel()
			result <- h.await(tctx, ch)
		}()
	}
	h.mu.Unlock()
	out := make([]Verdict, 0, len(results))
	for _, result := range results {
		out = append(out, <-result)
	}
	return out
}

func (h *Hub) await(ctx context.Context, ch *check) Verdict {
	select {
	case v := <-ch.res:
		return v
	case <-ctx.Done():
	}
	h.mu.Lock()
	_, still := ch.p.pending[ch.id]
	delete(ch.p.pending, ch.id)
	ch.p.queue = slices.DeleteFunc(ch.p.queue, func(q *check) bool { return q == ch })
	h.mu.Unlock()
	if !still {
		return <-ch.res // answered or disconnected before removal
	}
	return Verdict{Verdict: "reject", Error: "timeout"}
}
