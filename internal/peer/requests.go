package peer

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

const requestsPath = "/v1/peer/requests/"

// RequestResult is the target's decision about one signed request.
type RequestResult struct {
	Digest  string `json:"digest"`
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"`
	Gen     uint64 `json:"gen,omitempty"`
	At      int64  `json:"at"`
}

func (s *Session) servePeer(w http.ResponseWriter, r *http.Request) {
	if digest, ok := strings.CutPrefix(r.URL.Path, requestsPath); ok && r.Method == http.MethodGet {
		s.serveRequest(w, digest)
		return
	}
	if r.URL.Path == routesPath && r.Method == http.MethodGet {
		s.serveRoutes(w)
		return
	}
	if s.servePeerManagement(w, r) {
		return
	}
	if r.URL.Path != objectsPath {
		n := s.node
		n.mu.Lock()
		extra := n.extra
		n.mu.Unlock()
		if extra != nil {
			if s.activeMember(w) {
				extra(s.id.key).ServeHTTP(w, r)
			}
			return
		}
	}
	s.serveObjects(w, r)
}

// activeMember is the gate of a peer endpoint that serves only an active
// member on an open session: it refreshes the node's policy, so a change to
// whether this node listens applies at once, and checks that the session
// is open and its member active. Otherwise it answers 503 not-available or
// 403 not-member and returns false.
func (s *Session) activeMember(w http.ResponseWriter) bool {
	n := s.node
	if err := n.refreshPolicy(); err != nil {
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "policy unavailable")
		return false
	}
	n.mu.Lock()
	closed := s.closed || (s.id.inbound && !n.listen)
	n.mu.Unlock()
	if _, _, active, _ := n.engine.Channel(s.id.key); !active || closed {
		upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
		return false
	}
	return true
}

func (s *Session) serveRequest(w http.ResponseWriter, digest string) {
	if _, err := object.ParseDigest(digest); err != nil {
		upgrade.WriteError(w, http.StatusBadRequest, "bad-request", "invalid request digest")
		return
	}
	n := s.node
	if err := n.refreshPolicy(); err != nil {
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "policy unavailable")
		return
	}
	n.mu.Lock()
	closed := s.closed || (s.id.inbound && !n.listen)
	n.mu.Unlock()
	if closed {
		upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
		return
	}
	row, err := n.engine.RequestOutcome(s.id.key, s.incarnation, digest)
	switch {
	case errors.Is(err, store.ErrNotFound):
		upgrade.WriteError(w, http.StatusNotFound, "no-request", "request outcome unavailable")
	case errors.Is(err, receive.ErrNotMember):
		upgrade.WriteError(w, http.StatusForbidden, "not-member", "inactive session")
	case err != nil:
		upgrade.WriteError(w, http.StatusServiceUnavailable, "not-available", "request outcome unavailable")
	default:
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(handshakeTimeout))
		upgrade.WriteJSON(w, http.StatusOK, RequestResult{row.Digest, row.Outcome, row.Reason, row.Gen, row.At})
	}
}

// RequestOutcome fetches a decision over the available parent or reverse
// pipe to the target. An undecided or unknown digest returns no-request.
func (n *Node) RequestOutcome(ctx context.Context, target, digest string) (RequestResult, error) {
	var result RequestResult
	if _, err := object.ParseDigest(digest); err != nil {
		return result, err
	}
	client, err := n.pairedClient(ctx, target)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://warren"+requestsPath+digest, nil)
	if err != nil {
		return result, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return result, upgrade.ReadError(resp)
	}
	if err := readJSON(resp.Body, headerBytes, &result); err != nil {
		return result, err
	}
	if result.Digest != digest || !store.ValidOutcome(result.Outcome) ||
		(result.Gen != 0) != (result.Outcome == store.OutcomeCommitted) {
		return RequestResult{}, errors.New("peer: invalid request outcome")
	}
	return result, nil
}
