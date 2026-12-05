package peer

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/own"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/internal/upgrade"
)

// Incoming bridges linkapi.Handlers.Incoming to the peer protocol. The
// context belongs to the link lifetime and past releases its pre-auth slot.
func (n *Node) Incoming(ctx context.Context, raw *own.Conn, address string, past func()) {
	select {
	case n.preauth <- struct{}{}:
	default:
		if past != nil {
			past()
		}
		_ = raw.Close()
		return
	}
	release := func() {
		<-n.preauth
		if past != nil {
			past()
		}
	}
	handedOff := false
	defer func() {
		release()
		if !handedOff {
			_ = raw.Close()
		}
	}()
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()

	// The handshake and the request headers must arrive within
	// acceptTimeout of now (the link took the channel's slots just
	// before; any wait for them came earlier), then the body and answer
	// get handshakeTimeout.
	deadline := time.Now().Add(n.acceptTimeout)
	actx, cancel := context.WithDeadline(ctx, deadline)
	c, key, err := authenticate(actx, raw, n.key, true)
	cancel()
	if err != nil || key == n.engine.Self() {
		return
	}
	_ = c.SetDeadline(deadline)
	limited := &upgrade.HeaderLimit{R: c, Left: headerBytes, Err: errHeaderLimit}
	br := bufio.NewReader(limited)
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	limited.Lift()
	_ = c.SetDeadline(time.Now().Add(handshakeTimeout))
	limit := int64(openBytes)
	if req.URL.Path == leavePath {
		limit = leaveBytes
	}
	if req.Method != http.MethodPost || req.ContentLength <= 0 || req.ContentLength > limit {
		_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("invalid request body or method"))
		return
	}
	switch req.URL.Path {
	case openPath:
		if size := req.ContentLength; size > openFreeBytes {
			// Before anything is proved: the body and what it decodes
			// to are held until the open is answered.
			if n.openSpent.Add(size) > openBudget {
				n.openSpent.Add(-size)
				_ = refuse(c, http.StatusServiceUnavailable, "busy", errors.New("too many large opens in progress"))
				return
			}
			defer n.openSpent.Add(-size)
		}
		var o openRequest
		if err := readBody(req.Body, req.ContentLength, &o); err != nil || o.Validate() != nil {
			_ = refuse(c, http.StatusBadRequest, "bad-request", receive.ErrProof)
			return
		}
		if err := n.refreshPolicy(); err != nil {
			_ = refuse(c, http.StatusServiceUnavailable, "not-available", err)
			return
		}
		n.mu.Lock()
		listen := n.listen
		n.mu.Unlock()
		if !listen {
			_ = refuse(c, http.StatusForbidden, "refused", receive.ErrNotMember)
			return
		}
		switch o.Purpose {
		case "peer":
			if req.Header.Get("Upgrade") != protocol {
				_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("missing peer upgrade"))
				return
			}
			handedOff = n.answerPeer(ctx, upgrade.Wrap(c, br), key, o)
		case "join":
			n.answerJoin(ctx, c, key, address, o)
		case "stream":
			if req.Header.Get("Upgrade") != StreamProtocol {
				_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("missing stream upgrade"))
				return
			}
			handedOff = n.answerStream(ctx, upgrade.Wrap(c, br), key, o, req)
		default:
			_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("unknown purpose"))
		}
	case reversePath:
		var r reverseRequest
		if err := readJSON(req.Body, headerBytes, &r); err != nil || r.Validate() != nil || req.Header.Get("Upgrade") != protocol {
			_ = refuse(c, http.StatusBadRequest, "bad-request", receive.ErrProof)
			return
		}
		handedOff = n.answerReverse(upgrade.Wrap(c, br), key, r)
	case leavePath:
		n.answerLeave(c, key, req)
	default:
		_ = refuse(c, http.StatusNotFound, "no-target", errors.New("unknown peer endpoint"))
	}
}

func refuse(c net.Conn, status int, code string, err error) error {
	headers := http.Header{"X-Warren-Error": []string{code}}
	return writeResponse(c, status, headers, &upgrade.Error{Status: status, Code: code, Detail: err.Error()})
}

func (n *Node) answerPeer(ctx context.Context, c net.Conn, key string, o openRequest) bool {
	if err := n.engine.Authorize(key, o.Mesh, unwrapEnvelopes(o.Chain)); err != nil {
		_ = refuse(c, http.StatusForbidden, "not-member", err)
		return false
	}
	mesh, chain, err := n.engine.Proof(n.engine.Self())
	if err != nil {
		_ = refuse(c, http.StatusForbidden, "not-member", err)
		return false
	}
	body, err := json.Marshal(chain)
	if err != nil || len(body) > openBytes {
		_ = refuse(c, http.StatusForbidden, "proof-too-large", receive.ErrProof)
		return false
	}
	s, err := n.session(ctx, key, true, c, rand.Text())
	if err != nil {
		_ = refuse(c, http.StatusConflict, "session", err)
		return false
	}
	headers := make(http.Header)
	headers.Set("X-Warren-Mesh", mesh)
	headers.Set("X-Warren-Chain", base64.StdEncoding.EncodeToString(body))
	headers.Set("X-Warren-Reverse", s.nonce)
	if err := writeResponse(c, http.StatusSwitchingProtocols, headers, nil); err != nil {
		s.Close()
		return false
	}
	_ = c.SetDeadline(time.Time{})
	timer := time.AfterFunc(handshakeTimeout, func() {
		n.mu.Lock()
		pending := s.reverse == nil
		n.mu.Unlock()
		if pending {
			s.Close()
		}
	})
	s.run(func() {
		defer timer.Stop()
		s.serve(c)
	})
	return true
}

func (n *Node) answerReverse(c net.Conn, key string, r reverseRequest) bool {
	if err := n.refreshPolicy(); err != nil {
		_ = refuse(c, http.StatusServiceUnavailable, "not-available", err)
		return false
	}
	inc, _, active, _ := n.engine.Channel(key)
	mesh := n.engine.State().Mesh
	n.mu.Lock()
	s := n.sessions[sessionKey{key, true}]
	if !active || !n.listen || s == nil || s.closed || s.incarnation != inc || s.reverse != nil ||
		r.Opener != key || r.Answerer != n.engine.Self() || r.Mesh != mesh || r.Nonce != s.nonce {
		n.mu.Unlock()
		_ = refuse(c, http.StatusForbidden, "reverse-refused", receive.ErrProof)
		return false
	}
	s.reverse = c // consume the nonce before responding
	n.mu.Unlock()
	if err := writeResponse(c, http.StatusSwitchingProtocols, nil, nil); err != nil {
		s.Close()
		return false
	}
	_ = c.SetDeadline(time.Time{})
	n.mu.Lock()
	if s.closed {
		n.mu.Unlock()
		return false
	}
	s.setClient(c)
	close(s.clientReady)
	client := s.client
	n.mu.Unlock()
	s.run(func() { s.pull(client) })
	s.run(func() { n.sessionUp(s) })
	return true
}

// ErrKeyMismatch is wrapped in the error of a dial whose far side
// authenticated as another key than the one expected.
var ErrKeyMismatch = errors.New("the node at the address has another key")

func dial(ctx context.Context, link Link, address, expected string, key *nodekey.Key) (net.Conn, error) {
	if object.CanonicalKey(expected) != nil || expected == key.Fingerprint() {
		return nil, receive.ErrProof
	}
	raw, err := link.Dial(ctx, address)
	if err != nil {
		return nil, err
	}
	c, fp, err := authenticate(ctx, raw, key, false)
	if err != nil || fp != expected {
		_ = raw.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", receive.ErrProof, ErrKeyMismatch)
	}
	deadline := time.Now().Add(handshakeTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = c.SetDeadline(deadline)
	return c, nil
}

// Connect dials an authenticated parent and pairs its reverse on a second raw
// pipe to the same route. ctx governs the resulting session's lifetime.
func (n *Node) Connect(ctx context.Context, link Link, address, expected string) (*Session, error) {
	mesh, chain, err := n.engine.Proof(n.engine.Self())
	if err != nil {
		return nil, err
	}
	raw, err := dial(ctx, link, address, expected, n.key)
	if err != nil {
		return nil, err
	}
	pending := true
	defer func() {
		if pending {
			_ = raw.Close()
		}
	}()
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	resp, parent, err := request(raw, openPath, openRequest{Purpose: "peer", Mesh: mesh, Chain: wrapEnvelopes(chain)}, true)
	if err != nil {
		return nil, err
	}
	nonce := resp.Header.Get("X-Warren-Reverse")
	proof, err := base64.StdEncoding.DecodeString(resp.Header.Get("X-Warren-Chain"))
	if err != nil || len(proof) > openBytes || len(nonce) < minNonce || len(nonce) > maxNonce {
		return nil, receive.ErrProof
	}
	var reply []envelope
	if err := json.Unmarshal(proof, &reply); err != nil || len(reply) > member.MaxDepth {
		return nil, receive.ErrProof
	}
	if err := n.engine.Authorize(expected, resp.Header.Get("X-Warren-Mesh"), unwrapEnvelopes(reply)); err != nil {
		return nil, err
	}
	s, err := n.session(ctx, expected, false, parent, "")
	if err != nil {
		return nil, err
	}
	reverse, err := dial(ctx, link, address, expected, n.key)
	if err != nil {
		s.Close()
		return nil, err
	}
	stopReverse := context.AfterFunc(ctx, func() { _ = reverse.Close() })
	defer stopReverse()
	_, paired, err := request(reverse, reversePath, reverseRequest{
		Mesh: mesh, Opener: n.engine.Self(), Answerer: expected, Nonce: nonce,
	}, true)
	if err != nil {
		_ = reverse.Close()
		s.Close()
		return nil, err
	}
	_ = parent.SetDeadline(time.Time{})
	_ = paired.SetDeadline(time.Time{})
	n.mu.Lock()
	if s.closed {
		n.mu.Unlock()
		_ = paired.Close()
		return nil, receive.ErrNotMember
	}
	s.reverse = paired
	s.setClient(parent)
	close(s.clientReady)
	client := s.client
	n.mu.Unlock()
	pending = false
	s.run(func() { s.serve(paired) })
	s.run(func() { s.pull(client) })
	s.run(func() { n.sessionUp(s) })
	return s, nil
}

type wireAdmission struct {
	Mesh    string     `json:"mesh"`
	Genesis envelope   `json:"genesis"`
	Chain   []envelope `json:"chain"`
}

func (n *Node) answerJoin(ctx context.Context, c net.Conn, key, address string, o openRequest) {
	_ = c.SetDeadline(time.Time{})
	ctx, cancel := context.WithTimeout(ctx, joinAnswerTimeout) // the admission roles bound their checks; this bounds the whole join
	defer cancel()
	state := n.engine.State()
	if n.admit == nil || state.Mesh == "" || (o.Mesh != "" && o.Mesh != state.Mesh) || state.Departing ||
		!state.Members.Active(n.engine.Self()) || state.Members.Left(key) {
		_ = refuse(c, http.StatusForbidden, "join-refused", receive.ErrNotMember)
		return
	}
	req := JoinRequest{Key: key, Mesh: state.Mesh, Name: o.Node, Secret: o.Secret, Address: address, Advertised: o.Address}
	via, err := n.admit(ctx, req)
	_ = c.SetWriteDeadline(time.Now().Add(handshakeTimeout))
	if err != nil || ctx.Err() != nil {
		_ = refuse(c, http.StatusForbidden, "untrusted", errors.New("local admission denied"))
		return
	}
	if err := n.refreshPolicy(); err != nil {
		_ = refuse(c, http.StatusServiceUnavailable, "not-available", err)
		return
	}
	n.mu.Lock()
	listen := n.listen
	n.mu.Unlock()
	if !listen {
		_ = refuse(c, http.StatusForbidden, "join-refused", receive.ErrNotMember)
		return
	}
	// The host spends the invite durably before anything is signed, so a
	// crash or a lost reply can never leave a signed key holding an unspent
	// invite. A member asking again spends nothing.
	var done func(error)
	if via != "member" && n.sponsoring != nil {
		if done, err = n.sponsoring(req); err != nil {
			_ = refuse(c, http.StatusServiceUnavailable, "not-available", errors.New("the invite could not be marked used; retry"))
			return
		}
	}
	proof, err := n.engine.Sponsor(key, o.Node, via)
	if done != nil {
		done(err)
	}
	if err != nil {
		_ = refuse(c, http.StatusConflict, "join-refused", err)
		return
	}
	answer := wireAdmission{proof.Mesh, envelope{proof.Genesis}, wrapEnvelopes(proof.Chain)}
	b, err := json.Marshal(answer)
	if err != nil || len(b) > openBytes {
		_ = refuse(c, http.StatusConflict, "proof-too-large", receive.ErrProof)
		return
	}
	_ = writeResponse(c, http.StatusOK, nil, json.RawMessage(b))
	// After the answer: saving what the host keeps about the joiner must not
	// delay the answer past its write deadline.
	if n.joined != nil {
		n.joined(ctx, req)
	}
}

// Join uses a host-issued invitation or another local admission mechanism.
// The expected sponsor key and mesh come from the trusted invitation. An
// empty mesh joins whichever mesh the sponsor is in: the host then vouches
// for the sponsor key by its own admission. advertise is this node's own
// address on the link ("" if it has none), which the sponsor keeps as a
// route back.
func (n *Node) Join(ctx context.Context, link Link, address, sponsor, mesh, name, secret, advertise string) error {
	c, err := dial(ctx, link, address, sponsor, n.key)
	if err != nil {
		return err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	// The sponsor may wait on an admission role for up to joinAnswerTimeout.
	_ = c.SetDeadline(time.Now().Add(joinAnswerTimeout + handshakeTimeout))
	resp, _, err := request(c, openPath, openRequest{Purpose: "join", Mesh: mesh, Node: name, Secret: secret, Address: advertise}, false)
	if err != nil {
		return err
	}
	var answer wireAdmission
	if err := readJSON(resp.Body, openBytes, &answer); err != nil {
		return err
	}
	if mesh == "" {
		mesh = answer.Mesh
	}
	return n.engine.Join(mesh, sponsor, name, receive.Admission{Mesh: answer.Mesh, Genesis: answer.Genesis.Envelope, Chain: unwrapEnvelopes(answer.Chain)})
}

const (
	leaveRetryInterval = time.Second
	// A maximal signed Leave envelope fits by itself.
	leaveReceiptBytes = 384 << 10
)

type leaveUpload struct {
	inFlight bool
	retryAt  time.Duration
}

func (n *Node) beginLeaveUpload(key string) bool {
	now := n.engine.Elapsed()
	n.mu.Lock()
	defer n.mu.Unlock()
	for peer, upload := range n.leaveUploads {
		if !upload.inFlight && now >= upload.retryAt {
			delete(n.leaveUploads, peer)
		}
	}
	if _, busy := n.leaveUploads[key]; busy {
		return false
	}
	n.leaveUploads[key] = leaveUpload{inFlight: true, retryAt: now + leaveRetryInterval}
	return true
}

func (n *Node) endLeaveUpload(key string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	upload := n.leaveUploads[key]
	upload.inFlight = false
	n.leaveUploads[key] = upload
}

func (n *Node) answerLeave(c net.Conn, key string, req *http.Request) {
	inventory, err := n.engine.CheckLeavePeer(key)
	if err != nil {
		_ = refuseLeave(c, err)
		return
	}
	limit := int64(leaveBytes)
	if !inventory {
		limit = leaveReceiptBytes
		if req.ContentLength > limit {
			_ = refuse(c, http.StatusRequestEntityTooLarge, "leave-receipt-only", receive.ErrInventory)
			return
		}
	}
	if !n.beginLeaveUpload(key) {
		_ = refuse(c, http.StatusTooManyRequests, "leave-rate-limited", errors.New("leave upload rate limit"))
		return
	}
	defer n.endLeaveUpload(key)
	var message wireLeave
	if err := readJSON(req.Body, limit, &message); err != nil || message.Validate() != nil {
		_ = refuse(c, http.StatusBadRequest, "bad-request", receive.ErrInventory)
		return
	}
	digest, err := n.engine.AcceptLeave(key, receive.LeaveExchange{Leave: message.Leave.Envelope, Inventory: unwrapEnvelopes(message.Inventory)})
	if err != nil {
		_ = refuseLeave(c, err)
		return
	}
	_ = writeResponse(c, http.StatusOK, nil, leaveAck{Digest: digest})
}

func refuseLeave(c net.Conn, err error) error {
	status := http.StatusConflict
	switch {
	case errors.Is(err, receive.ErrNotMember):
		status = http.StatusForbidden
	case errors.Is(err, store.ErrBroken):
		status = http.StatusServiceUnavailable
	}
	return refuse(c, status, "leave-pending", err)
}

// SendLeave attempts a durable receipt on this route. Repeating it after
// transport failure or restart sends the original signed bytes.
func (n *Node) SendLeave(ctx context.Context, link Link, address, expected string) error {
	if acknowledged, err := n.engine.LeaveAcknowledged(); err != nil || acknowledged {
		return err
	}
	leave, err := n.engine.PrepareLeave()
	if err != nil {
		return err
	}
	message := wireLeave{envelope{leave.Leave}, wrapEnvelopes(leave.Inventory)}
	ack, err := n.sendLeave(ctx, link, address, expected, message)
	if upgrade.IsCode(err, "leave-receipt-only") {
		message.Inventory = []envelope{}
		ack, err = n.sendLeave(ctx, link, address, expected, message)
	}
	if err != nil {
		return err
	}
	return n.engine.AcknowledgeLeave(ack.Digest)
}

func (n *Node) sendLeave(ctx context.Context, link Link, address, expected string, message wireLeave) (leaveAck, error) {
	var ack leaveAck
	c, err := dial(ctx, link, address, expected, n.key)
	if err != nil {
		return ack, err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	defer stop()
	resp, _, err := request(c, leavePath, message, false)
	if err != nil {
		return ack, err
	}
	if err := readJSON(resp.Body, headerBytes, &ack); err != nil {
		return ack, fmt.Errorf("peer: bad Leave acknowledgement: %w", err)
	}
	return ack, nil
}
