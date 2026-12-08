package admission

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

func newPlugin(h *Hub, comp string) *plugin {
	p := &plugin{component: comp, pending: map[string]*check{}, wake: make(chan struct{}), done: make(chan struct{})}
	h.plugins[comp] = p
	return p
}

func answer(t *testing.T, h *Hub, p *plugin, id, body string) {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/admission/checks/"+id+"/verdict", strings.NewReader(body))
	h.session(p).ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("verdict: %d %s", rec.Code, rec.Body)
	}
}

func TestSilentPluginRejects(t *testing.T) {
	old := verdictTimeout
	verdictTimeout = 50 * time.Millisecond
	defer func() { verdictTimeout = old }()
	h := NewHub()
	p := newPlugin(h, "ts")
	vs := h.Ask(context.Background(), Check{Component: "ts", Direction: "in"})
	if len(vs) != 1 || vs[0].Verdict != "reject" || vs[0].Error != "timeout" {
		t.Fatalf("verdicts %+v, want reject timeout", vs)
	}
	if len(p.pending) != 0 || len(p.queue) != 0 {
		t.Errorf("a timed out check stays: pending %d queue %d", len(p.pending), len(p.queue))
	}
}

func TestOtherComponentRouteAcceptPasses(t *testing.T) {
	h := NewHub()
	own := newPlugin(h, "ts")
	other := newPlugin(h, "tcp")
	done := make(chan []Verdict, 1)
	go func() {
		done <- h.Ask(context.Background(), Check{Component: "ts", RouteName: "r", Address: "a"})
	}()
	testwait.For(t, "both plugins to hold a pending check", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(own.pending) > 0 && len(other.pending) > 0
	})
	h.mu.Lock()
	var ownID, otherID string
	for k := range own.pending {
		ownID = k
	}
	for k := range other.pending {
		otherID = k
	}
	_, has := other.pending[otherID].body["route"]
	h.mu.Unlock()
	if has {
		t.Error("route context went to a plugin that is not the route's own")
	}
	answer(t, h, own, ownID, `{"verdict":"accept","node":"n"}`)
	answer(t, h, other, otherID, `{"verdict":"accept","node":"n"}`)
	vs := <-done
	acc, pass := 0, 0
	for _, v := range vs {
		switch v.Verdict {
		case "accept":
			acc++
		case "pass":
			pass++
		}
	}
	if acc != 1 || pass != 1 {
		t.Errorf("verdicts %+v, want one accept (own) and one pass (foreign)", vs)
	}
}

func TestVerdictBodyIgnoresUnknownFields(t *testing.T) {
	h := NewHub()
	p := newPlugin(h, "ts")
	ch := &check{id: "c1", res: make(chan Verdict, 1), p: p}
	p.pending["c1"] = ch
	answer(t, h, p, "c1", `{"verdict":"reject","error":"x","future":true}`)
	if v := <-ch.res; v.Verdict != "reject" {
		t.Errorf("%+v", v)
	}
}

func TestPluginsUseSeparateConfiguredTimeouts(t *testing.T) {
	h := NewHub()
	fast, slow := newPlugin(h, "fast"), newPlugin(h, "slow")
	fast.timeout, slow.timeout = 20*time.Millisecond, testwait.Timeout()
	result := make(chan []Verdict, 1)
	go func() { result <- h.Ask(context.Background(), Check{}) }()
	var id string
	testwait.For(t, "the fast plugin to expire while the slow plugin is pending", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		if len(slow.queue) == 1 && len(fast.pending) == 0 {
			id = slow.queue[0].id
		}
		return id != ""
	})
	answer(t, h, slow, id, `{"verdict":"accept"}`)
	var accepted, timedOut bool
	for _, v := range <-result {
		accepted = accepted || v.Verdict == "accept"
		timedOut = timedOut || (v.Verdict == "reject" && v.Error == "timeout")
	}
	if !accepted || !timedOut {
		t.Fatalf("got accept=%t and timeout=%t", accepted, timedOut)
	}
}
