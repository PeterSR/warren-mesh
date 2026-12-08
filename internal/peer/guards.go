package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Lockout guard confirms and the remote reads on peer
// sessions. A guard's principal confirms over a pipe whose session was
// opened after the guard became ready; the target closes the principal's
// older sessions at ready, and the side that dialled redials at once.

const (
	guardsPath        = "/v1/peer/guards"
	guardConfirmPath  = "/v1/peer/guard/confirm"
	requestsListPath  = "/v1/peer/requests"
	manageLogsPath    = "/v1/peer/manage/logs"
	manageStatusPath  = "/v1/peer/manage/status"
	maxRequestListing = 200
)

// GuardConfirm is the body of POST /v1/peer/guard/confirm.
type GuardConfirm struct {
	ID      *uint64 `json:"id"`
	Attempt string  `json:"attempt"`
}

// Validate requires both fields.
func (c *GuardConfirm) Validate() error {
	if c.ID == nil || c.Attempt == "" {
		return errors.New("a confirm names the guard id and attempt")
	}
	return nil
}

// ManageHandler serves the remote reads for an authenticated active member.
// The peer layer checks nothing but the session; the handler authorizes
// every call against the committed NodePolicy.
type ManageHandler func(key string, w http.ResponseWriter, r *http.Request)

// SetManageHandler sets who serves /v1/peer/manage/{logs,status}.
func (n *Node) SetManageHandler(h ManageHandler) {
	n.mu.Lock()
	n.manage = h
	n.mu.Unlock()
}

// hasDirect reports whether key has a peer session to this node in either
// direction. It is the engine's direct-channel check and takes only dmu.
func (n *Node) hasDirect(key string) bool {
	n.dmu.Lock()
	defer n.dmu.Unlock()
	return n.direct[key] > 0
}

func (n *Node) noteSession(key string, delta int) {
	n.dmu.Lock()
	if n.direct == nil {
		n.direct = map[string]int{}
	}
	n.direct[key] += delta
	if n.direct[key] <= 0 {
		delete(n.direct, key)
	}
	n.dmu.Unlock()
}

// CloseSessions closes the peer sessions with key that were opened at or
// before the given elapsed-clock reading (reason: guard). Service streams
// are not sessions and stay. The closing side marks the session (GuardClosed)
// so its redial is immediate; the other side only sees the session end, and
// if it dialled it may back off up to 30 s (inside the confirm window).
func (n *Node) CloseSessions(key string, before time.Duration) {
	n.mu.Lock()
	var close []*Session
	for id, s := range n.sessions {
		if id.key == key && s.opened <= before {
			close = append(close, s)
		}
	}
	n.mu.Unlock()
	for _, s := range close {
		s.guardClosed.Store(true)
		s.Close()
	}
}

// sessionUp runs once a session's client is ready: what waited for this
// key's direct channel is retried, and this node confirms its own ready
// guards on the target.
func (n *Node) sessionUp(s *Session) {
	n.engine.PeerConnected(s.id.key)
	s.run(func() { n.confirmLoop(s) })
}

// confirmLoop confirms this node's own guards on the session's peer: at
// once, and again while the peer lists guards of ours that are open.
func (n *Node) confirmLoop(s *Session) {
	for {
		pending, _ := n.confirmOwn(s.ctx, s.id.key)
		wait := 30 * time.Second
		if pending {
			wait = time.Second
		}
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// confirmOwn lists this node's guards on target and confirms the ready ones
// whose subject this node signed. It reports whether any stay open.
func (n *Node) confirmOwn(ctx context.Context, target string) (bool, error) {
	guards, err := n.Guards(ctx, target, "")
	if err != nil {
		return false, err
	}
	pending := false
	for _, g := range guards {
		if g.State != store.GuardReady && g.State != store.GuardCommitted {
			continue
		}
		if !n.engine.SignedBySelf(g.Subject) {
			continue
		}
		pending = true
		if g.State == store.GuardReady {
			_ = n.ConfirmGuard(ctx, target, g.ID, g.Attempt)
		}
	}
	return pending, nil
}

// Guards lists this node's guards on target (GET /v1/peer/guards), the
// open ones or, with subject, those of that subject in any state.
func (n *Node) Guards(ctx context.Context, target, subject string) ([]receive.GuardInfo, error) {
	client, err := n.pairedClient(ctx, target)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	q := ""
	if subject != "" {
		q = "?" + url.Values{"subject": {subject}}.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://warren"+guardsPath+q, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, upgrade.ReadError(resp)
	}
	var out struct {
		Guards []receive.GuardInfo `json:"guards"`
	}
	if err := readJSON(resp.Body, 1<<20, &out); err != nil {
		return nil, err
	}
	return out.Guards, nil
}

// ConfirmGuard confirms one guard on target.
func (n *Node) ConfirmGuard(ctx context.Context, target string, id uint64, attempt string) error {
	client, err := n.pairedClient(ctx, target)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	body, _ := json.Marshal(GuardConfirm{ID: &id, Attempt: attempt})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://warren"+guardConfirmPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return upgrade.ReadError(resp)
	}
	return nil
}

func (s *Session) serveGuards(w http.ResponseWriter, r *http.Request) {
	subject := r.URL.Query().Get("subject")
	if subject != "" {
		if _, err := object.ParseDigest(subject); err != nil {
			upgrade.WriteError(w, http.StatusBadRequest, "bad-request", "invalid subject digest")
			return
		}
	}
	guards, err := s.node.engine.GuardsFor(s.id.key, subject)
	if err != nil {
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "guards unavailable")
		return
	}
	upgrade.WriteJSON(w, http.StatusOK, map[string]any{"guards": guards})
}

func (s *Session) serveConfirm(w http.ResponseWriter, r *http.Request) {
	var c GuardConfirm
	if err := upgrade.ReadJSONLenient(r, 4<<10, &c); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	if !object.IsBase32ID(c.Attempt) && !isDigest(c.Attempt) {
		upgrade.WriteError(w, http.StatusBadRequest, "bad-request", "invalid attempt")
		return
	}
	err := s.node.engine.ConfirmGuard(s.id.key, *c.ID, c.Attempt, s.opened)
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, receive.ErrGuardUnknown):
		upgrade.WriteError(w, http.StatusNotFound, "no-guard", err.Error())
	case errors.Is(err, receive.ErrGuardEarly):
		upgrade.WriteError(w, http.StatusConflict, "guard-early", err.Error())
	case errors.Is(err, receive.ErrGuardRefused):
		upgrade.WriteError(w, http.StatusForbidden, "guard-refused", err.Error())
	case errors.Is(err, receive.ErrNotMember):
		upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
	default:
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "confirm unavailable")
	}
}

func isDigest(s string) bool {
	_, err := object.ParseDigest(s)
	return err == nil
}

func (s *Session) serveRequestList(w http.ResponseWriter, r *http.Request) {
	rows, err := s.node.engine.RequestOutcomes(s.id.key, s.incarnation, maxRequestListing)
	switch {
	case errors.Is(err, receive.ErrNotMember):
		upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
		return
	case err != nil:
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "request outcomes unavailable")
		return
	}
	out := make([]RequestResult, 0, len(rows))
	for _, row := range rows {
		out = append(out, RequestResult{row.Digest, row.Outcome, row.Reason, row.Gen, row.At})
	}
	upgrade.WriteJSON(w, http.StatusOK, map[string]any{"requests": out})
}

// Requests lists this node's request outcomes on target (GET
// /v1/peer/requests), newest first.
func (n *Node) Requests(ctx context.Context, target string) ([]RequestResult, error) {
	client, err := n.pairedClient(ctx, target)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://warren"+requestsListPath, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, upgrade.ReadError(resp)
	}
	var out struct {
		Requests []RequestResult `json:"requests"`
	}
	return out.Requests, readJSON(resp.Body, 1<<20, &out)
}

// Manage performs a remote read on target: GET /v1/peer/manage/<what> with
// the query. The caller closes the body; a follow stream ends when the
// target withdraws the grant.
func (n *Node) Manage(ctx context.Context, target, what string, q url.Values) (io.ReadCloser, error) {
	if what != "logs" && what != "status" {
		return nil, errors.New("peer: remote reads are logs and status")
	}
	client, err := n.pairedClient(ctx, target)
	if err != nil {
		return nil, err
	}
	u := "http://warren/v1/peer/manage/" + what
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, upgrade.ReadError(resp)
	}
	return resp.Body, nil
}

// servePeerManagement routes the guard, request listing and remote read
// endpoints. It reports whether it answered.
func (s *Session) servePeerManagement(w http.ResponseWriter, r *http.Request) bool {
	n := s.node
	route := r.Method + " " + r.URL.Path
	switch route {
	case "GET " + guardsPath, "POST " + guardConfirmPath, "GET " + requestsListPath,
		"GET " + manageLogsPath, "GET " + manageStatusPath:
	default:
		return false
	}
	if err := n.refreshPolicy(); err != nil {
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "policy unavailable")
		return true
	}
	n.mu.Lock()
	closed := s.closed || (s.id.inbound && !n.listen)
	manage := n.manage
	n.mu.Unlock()
	if _, _, active, _ := n.engine.Channel(s.id.key); closed || !active {
		upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
		return true
	}
	switch route {
	case "GET " + guardsPath:
		s.serveGuards(w, r)
	case "POST " + guardConfirmPath:
		s.serveConfirm(w, r)
	case "GET " + requestsListPath:
		s.serveRequestList(w, r)
	default:
		if manage == nil {
			upgrade.WriteError(w, http.StatusNotFound, "not-found", "remote reads are not served here")
			return true
		}
		ctx, stop := s.ctxFor(r)
		defer stop()
		manage(s.id.key, w, r.WithContext(ctx))
	}
	return true
}

// ctxFor ends a request when its session ends. The caller calls stop when
// the request is over, which releases the registration on the session.
func (s *Session) ctxFor(r *http.Request) (ctx context.Context, stop func()) {
	ctx, cancel := context.WithCancel(r.Context())
	unregister := context.AfterFunc(s.ctx, cancel) // own:ok cancels a context, no connection is involved
	return ctx, func() { unregister(); cancel() }
}

// InboundKeys lists the keys with a session this node answered.
func (n *Node) InboundKeys() []string { return n.sessionKeys(true) }

// OutboundKeys lists the keys with a session this node dialled.
func (n *Node) OutboundKeys() []string { return n.sessionKeys(false) }

func (n *Node) sessionKeys(inbound bool) []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for id := range n.sessions {
		if id.inbound == inbound {
			out = append(out, id.key)
		}
	}
	return out
}
