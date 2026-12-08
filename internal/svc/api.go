package svc

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/grammar"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/selector"
)

// serviceMux is the service API on one component's service.sock.
func (r *Registry) serviceMux(l *local) *upgrade.Mux {
	mux := upgrade.NewMux()
	mux.HandleFunc("GET /v1/service/self", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		out := map[string]any{"name": l.spec.ID, "labels": nonNil(l.spec.Labels), "annotations": nonNil(l.spec.Annotations), "protocols": copyList(l.protocols())}
		r.mu.Unlock()
		out["node"] = r.selfName()
		upgrade.WriteJSON(w, 200, out)
	})
	mux.HandleFunc("PUT /v1/service/presence", func(w http.ResponseWriter, req *http.Request) { r.servePresence(l, w, req) })
	mux.HandleFunc("GET /v1/service/query", func(w http.ResponseWriter, req *http.Request) { r.serveQuery(l, w, req) })
	mux.HandleFunc("POST /v1/service/streams", func(w http.ResponseWriter, req *http.Request) { r.serveStreams(l, w, req) })
	mux.HandleFunc("GET /v1/secrets", func(w http.ResponseWriter, req *http.Request) { r.serveSecretRefs(l, w, req) })
	mux.HandleFunc("GET /v1/secrets/{name}", func(w http.ResponseWriter, req *http.Request) { r.serveSecret(l, w, req) })
	mux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		upgrade.WriteError(w, 404, "unknown", "no such endpoint")
	})
	wrapped := upgrade.NewMux()
	for _, pattern := range mux.Patterns() {
		wrapped.HandleFunc(pattern, func(w http.ResponseWriter, req *http.Request) {
			r.mu.Lock()
			_, ok := l.requestInstance(req.Header.Get("X-Warren-Instance"))
			awaiting := l.spec.Managed && len(l.instances) == 0
			r.mu.Unlock()
			if awaiting {
				upgrade.WriteError(w, 503, "instance", "waiting for the supervisor to register the instance")
				return
			}
			if !ok {
				upgrade.WriteError(w, 409, "instance", "X-Warren-Instance must identify a running instance")
				return
			}
			mux.ServeHTTP(w, req)
		})
	}
	return wrapped
}

// presenceRequest is the optional body of PUT /v1/service/presence.
type presenceRequest struct {
	Protocols []string `json:"protocols"`
}

// Validate checks the protocol list.
func (p *presenceRequest) Validate() error {
	if len(p.Protocols) > maxProtocols {
		return fmt.Errorf("at most %d protocols", maxProtocols)
	}
	for _, pr := range p.Protocols {
		if !validProtocol(pr) {
			return fmt.Errorf("bad protocol %q", grammar.CleanDetail(pr))
		}
	}
	return nil
}

// servePresence holds the request open: the service is up while it is.
func (r *Registry) servePresence(l *local, w http.ResponseWriter, req *http.Request) {
	var body presenceRequest
	if err := upgrade.ReadJSONLenientOptional(req, 64<<10, &body); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	p := &presence{protocols: body.Protocols, ended: make(chan struct{})}
	r.mu.Lock()
	instance, ok := l.requestInstance(req.Header.Get("X-Warren-Instance"))
	if !ok {
		r.mu.Unlock()
		upgrade.WriteError(w, 409, "instance", "instance is no longer registered")
		return
	}
	if instance == "" {
		endPresence(l.pres, "replaced")
		l.pres = p
	} else {
		endPresence(l.instances[instance], "replaced")
		l.instances[instance] = p
	}
	if instance == "" || instance == l.current {
		l.noIn = false
	}
	r.bump(true)
	r.mu.Unlock()
	// Headers out now, so the client knows the presence is registered.
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(200)
	_ = http.NewResponseController(w).Flush()
	select {
	case <-p.ended:
		r.mu.Lock()
		reason := p.reason
		r.mu.Unlock()
		_, _ = w.Write([]byte(`{"ended":"` + reason + `"}` + "\n"))
	case <-req.Context().Done():
		r.mu.Lock()
		if instance == "" && l.pres == p {
			l.pres = nil
			r.bump(true)
		} else if instance != "" && l.instances[instance] == p {
			l.instances[instance] = nil
			r.bump(true)
		}
		r.mu.Unlock()
	}
}

// serveQuery answers directory queries, optionally holding until a change.
func (r *Registry) serveQuery(l *local, w http.ResponseWriter, req *http.Request) {
	q := req.URL.Query()
	legacyLabels := q.Get("selector")
	sel, err := ParseSelector(legacyLabels)
	if err != nil {
		upgrade.WriteError(w, 400, "bad-request", err.Error())
		return
	}
	// The v1 client also sends a literal node or sub-node in "node".
	node := q.Get("node")
	if node != "*" && validNode(node) {
		q.Del("node")
	} else {
		node = ""
	}
	rule, err := selector.PeerRuleFromQuery(q)
	if err != nil {
		upgrade.WriteError(w, 400, "bad-request", err.Error())
		return
	}
	var rules selector.PeerRules
	if len(rule.Query()) != 0 {
		rules = selector.PeerRules{rule}
	}
	since := q.Get("since")
	watch := q.Get("watch") == "1" || q.Get("watch") == "true"
	answer := func() {
		r.mu.Lock()
		ver := r.verString()
		entries := r.entriesLocked(r.selfName())
		pin := l.spec.ServiceName
		r.mu.Unlock()
		out := make([]Entry, 0, len(entries))
		for _, e := range entries {
			if (node != "" && e.Node != node) || (legacyLabels != "" && e.child != "") || !sel.Matches(e.Labels) {
				continue
			}
			if rules != nil {
				if ok, _ := r.node.MatchServicePeer(e.key, e.facts(), pin, rules, false); !ok {
					continue
				}
			}
			out = append(out, e)
		}
		upgrade.WriteJSON(w, 200, map[string]any{"version": ver, "services": out})
	}
	if !watch || since == "" {
		answer()
		return
	}
	timeout := time.NewTimer(maxWatch)
	defer timeout.Stop()
	for {
		r.mu.Lock()
		ver, ch := r.verString(), r.changed
		r.mu.Unlock()
		if ver != since {
			answer()
			return
		}
		select {
		case <-ch:
		case <-timeout.C:
			answer()
			return
		case <-req.Context().Done():
			return
		case <-r.ctx.Done():
			return
		}
	}
}

// serveStreams opens a stream for the service behind this socket.
func (r *Registry) serveStreams(l *local, w http.ResponseWriter, req *http.Request) {
	if !upgrade.WantUpgrade(w, req, "warren-stream") {
		return
	}
	if p := req.Header.Get(HeaderProtocol); p != "" && !validProtocol(p) {
		upgrade.WriteError(w, 400, "bad-request", "bad "+HeaderProtocol)
		return
	}
	ctx, cancel := context.WithTimeout(req.Context(), 30*time.Second)
	defer cancel()
	sid := newStreamID()
	conn, err := r.open(ctx, origin{service: l}, req.Header.Get(HeaderTo), req.Header.Get(HeaderProtocol), sid)
	if err != nil {
		writeOpenError(w, err)
		return
	}
	defer conn.CloseUnlessKept()
	cc, err := upgrade.Accept(w, req, "warren-stream", nil)
	if err != nil {
		return
	}
	r.pipe(sid, "origin", cc.Keep(), conn.Keep())
}

func writeOpenError(w http.ResponseWriter, err error) {
	if ue, ok := err.(*upgrade.Error); ok {
		upgrade.WriteError(w, ue.Status, ue.Code, ue.Detail)
		return
	}
	upgrade.WriteError(w, 504, "lost", "stream failed")
}
