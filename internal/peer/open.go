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
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// Incoming bridges linkapi.Handlers.Incoming to the peer protocol. The
// context belongs to the link lifetime and past releases its pre-auth slot.
// c is the handle the link handed over: Incoming closes it, unless a session
// or a stream took it with Keep.
func (n *Node) Incoming(ctx context.Context, c *own.Conn, address string, past func()) {
	defer c.CloseUnlessKept()
	slot := own.Hold(past)
	defer slot.Drop()
	select {
	case n.preauth <- struct{}{}:
	default:
		return
	}
	defer func() { <-n.preauth }()

	// The handshake and the request headers must arrive within
	// acceptTimeout of now (the link took the channel's slots just
	// before; any wait for them came earlier), then the body and answer
	// get handshakeTimeout.
	var key string
	var req *http.Request
	var br *bufio.Reader
	err := c.Step(ctx, n.acceptTimeout, func() error {
		var err error
		if key, err = handshake(c, n.key, true); err != nil {
			return err
		}
		if key == n.engine.Self() {
			return errSelf
		}
		limited := &upgrade.HeaderLimit{R: c, Left: headerBytes, Err: errHeaderLimit}
		br = bufio.NewReader(limited)
		if req, err = http.ReadRequest(br); err != nil {
			return err
		}
		limited.Lift()
		return nil
	})
	if err != nil {
		return
	}
	var spent int64 // the open's body size that it holds of openBudget
	defer func() { n.openSpent.Add(-spent) }()
	var start func()
	var abandon func() // what to close if the step fails after the answer took something
	err = c.Step(ctx, handshakeTimeout, func() error {
		start = n.answer(ctx, c, br, key, address, req, &spent, &abandon)
		return nil
	})
	if err != nil {
		if abandon != nil {
			abandon()
		}
		return
	}
	if start == nil {
		return
	}
	// After the step: its end clears the deadline, and what starts here
	// (a session's server, a stream's handler) sets its own.
	start()
}

var errSelf = errors.New("peer: the channel is from this node")

// answer reads the request's body and answers it on c. It returns what to
// start once the answer is out and the step has ended, or nil if nothing
// goes on. A session or a stream that takes c over keeps it first (Keep).
func (n *Node) answer(ctx context.Context, c *own.Conn, br *bufio.Reader, key, address string, req *http.Request, spent *int64, abandon *func()) (start func()) {
	limit := int64(openBytes)
	if req.URL.Path == leavePath {
		limit = leaveBytes
	}
	if req.Method != http.MethodPost || req.ContentLength <= 0 || req.ContentLength > limit {
		_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("invalid request body or method"))
		return nil
	}
	switch req.URL.Path {
	case openPath:
		if size := req.ContentLength; size > openFreeBytes {
			// Before anything is proved: the body and what it decodes
			// to are held until the open is answered.
			if n.openSpent.Add(size) > openBudget {
				n.openSpent.Add(-size)
				_ = refuse(c, http.StatusServiceUnavailable, "busy", errors.New("too many large opens in progress"))
				return nil
			}
			*spent = size
		}
		var o openRequest
		if err := readBody(req.Body, req.ContentLength, &o); err != nil || o.Validate() != nil {
			_ = refuse(c, http.StatusBadRequest, "bad-request", receive.ErrProof)
			return nil
		}
		if err := n.refreshPolicy(); err != nil {
			_ = refuse(c, http.StatusServiceUnavailable, "not-available", err)
			return nil
		}
		n.mu.Lock()
		listen := n.listen
		n.mu.Unlock()
		if !listen {
			_ = refuse(c, http.StatusForbidden, "refused", receive.ErrNotMember)
			return nil
		}
		switch o.Purpose {
		case "peer":
			if req.Header.Get("Upgrade") != protocol {
				_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("missing peer upgrade"))
				return nil
			}
			c.Unread(br)
			return n.answerPeer(ctx, c, key, o, abandon)
		case "join":
			// The admission roles may take until joinAnswerTimeout, so the
			// answer is a step of its own, after this one.
			return func() {
				_ = c.Step(ctx, joinAnswerTimeout+handshakeTimeout, func() error {
					n.answerJoin(ctx, c, key, address, o)
					return nil
				})
			}
		case "stream":
			if req.Header.Get("Upgrade") != StreamProtocol {
				_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("missing stream upgrade"))
				return nil
			}
			c.Unread(br)
			return n.answerStream(ctx, c, key, o, req)
		default:
			_ = refuse(c, http.StatusBadRequest, "bad-request", errors.New("unknown purpose"))
		}
	case reversePath:
		var r reverseRequest
		if err := readJSON(req.Body, headerBytes, &r); err != nil || r.Validate() != nil || req.Header.Get("Upgrade") != protocol {
			_ = refuse(c, http.StatusBadRequest, "bad-request", receive.ErrProof)
			return nil
		}
		c.Unread(br)
		return n.answerReverse(c, key, r, abandon)
	case leavePath:
		n.answerLeave(c, key, req)
	default:
		_ = refuse(c, http.StatusNotFound, "no-target", errors.New("unknown peer endpoint"))
	}
	return nil
}

func refuse(c net.Conn, status int, code string, err error) error {
	headers := http.Header{"X-Warren-Error": []string{code}}
	return writeResponse(c, status, headers, &upgrade.Error{Status: status, Code: code, Detail: err.Error()})
}

// answerPeer answers a peer open. The session takes c (it keeps it, once its
// own checks pass); the returned function starts the session's server.
func (n *Node) answerPeer(ctx context.Context, c *own.Conn, key string, o openRequest, abandon *func()) func() {
	if err := n.engine.Authorize(key, o.Mesh, unwrapEnvelopes(o.Chain)); err != nil {
		_ = refuse(c, http.StatusForbidden, "not-member", err)
		return nil
	}
	mesh, chain, err := n.engine.Proof(n.engine.Self())
	if err != nil {
		_ = refuse(c, http.StatusForbidden, "not-member", err)
		return nil
	}
	body, err := json.Marshal(chain)
	if err != nil || len(body) > openBytes {
		_ = refuse(c, http.StatusForbidden, "proof-too-large", receive.ErrProof)
		return nil
	}
	s, err := n.session(ctx, key, true, c, rand.Text())
	if err != nil {
		_ = refuse(c, http.StatusConflict, "session", err)
		return nil
	}
	*abandon = s.Close // the session holds c: if the step fails before start, nothing else closes it
	headers := make(http.Header)
	headers.Set("X-Warren-Mesh", mesh)
	headers.Set("X-Warren-Chain", base64.StdEncoding.EncodeToString(body))
	headers.Set("X-Warren-Reverse", s.nonce)
	if err := writeResponse(s.parent, http.StatusSwitchingProtocols, headers, nil); err != nil {
		s.Close()
		return nil
	}
	return func() {
		// The timeout is a counted goroutine, so Wait joins it. It ends
		// with the session or when the serve below does.
		served := make(chan struct{})
		if n.enter() {
			joined.Go(&n.wg, func() {
				t := time.NewTimer(handshakeTimeout)
				defer t.Stop()
				select {
				case <-t.C:
					n.mu.Lock()
					pending := s.reverse == nil
					n.mu.Unlock()
					if pending {
						s.Close()
					}
				case <-served:
				case <-s.ctx.Done():
				}
			})
		}
		s.run(func() {
			defer close(served)
			s.serve(s.parent)
		})
	}
}

// answerReverse pairs a reverse pipe with its session, which keeps c; the
// returned function starts the session's pull. It sets abandon to close the
// session, for the caller to run if the step ends in an error.
func (n *Node) answerReverse(c *own.Conn, key string, r reverseRequest, abandon *func()) func() {
	if err := n.refreshPolicy(); err != nil {
		_ = refuse(c, http.StatusServiceUnavailable, "not-available", err)
		return nil
	}
	inc, _, active, _ := n.engine.Channel(key)
	mesh := n.engine.State().Mesh
	n.mu.Lock()
	s := n.sessions[sessionKey{key, true}]
	if !active || !n.listen || s == nil || s.closed || s.incarnation != inc || s.reverse != nil ||
		r.Opener != key || r.Answerer != n.engine.Self() || r.Mesh != mesh || r.Nonce != s.nonce {
		n.mu.Unlock()
		_ = refuse(c, http.StatusForbidden, "reverse-refused", receive.ErrProof)
		return nil
	}
	reverse := c.Keep()
	s.reverse = reverse // consume the nonce before responding
	n.mu.Unlock()
	// The session holds the reverse pipe from here: if the step fails (its
	// context ended) before the pull starts, nothing else closes either.
	*abandon = s.Close
	if err := writeResponse(reverse, http.StatusSwitchingProtocols, nil, nil); err != nil {
		s.Close()
		return nil
	}
	return func() {
		// After the Step has ended, so h2 never starts on a connection whose
		// deadline the Step is still clearing.
		n.mu.Lock()
		if s.closed {
			n.mu.Unlock()
			return
		}
		s.setClient(reverse)
		close(s.clientReady)
		client := s.client
		n.mu.Unlock()
		s.run(func() { s.pull(client) })
		s.run(func() { n.sessionUp(s) })
	}
}

// ErrKeyMismatch is wrapped in the error of a dial whose far side
// authenticated as another key than the one expected.
var ErrKeyMismatch = errors.New("the node at the address has another key")

// dial opens a channel on the link and authenticates the far side as
// expected. The caller owns the result.
func dial(ctx context.Context, link Link, address, expected string, key *nodekey.Key) (*own.Conn, error) {
	if object.CanonicalKey(expected) != nil || expected == key.Fingerprint() {
		return nil, receive.ErrProof
	}
	c, err := link.Dial(ctx, address)
	if err != nil {
		return nil, err
	}
	defer c.CloseUnlessKept()
	var fp string
	err = c.Step(ctx, handshakeTimeout, func() error {
		var err error
		fp, err = handshake(c, key, false)
		return err
	})
	if err != nil {
		return nil, err
	}
	if fp != expected {
		return nil, fmt.Errorf("%w: %w", receive.ErrProof, ErrKeyMismatch)
	}
	return c.Keep(), nil
}

// Connect dials an authenticated parent and pairs its reverse on a second raw
// pipe to the same route. ctx governs the resulting session's lifetime.
func (n *Node) Connect(ctx context.Context, link Link, address, expected string) (*Session, error) {
	mesh, chain, err := n.engine.Proof(n.engine.Self())
	if err != nil {
		return nil, err
	}
	parent, err := dial(ctx, link, address, expected, n.key)
	if err != nil {
		return nil, err
	}
	defer parent.CloseUnlessKept()
	var resp *http.Response
	err = parent.Step(ctx, handshakeTimeout, func() error {
		var err error
		resp, err = request(parent, openPath, openRequest{Purpose: "peer", Mesh: mesh, Chain: wrapEnvelopes(chain)}, true)
		return err
	})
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
	s, err := n.session(ctx, expected, false, parent, "") // keeps parent
	if err != nil {
		return nil, err
	}
	reverse, err := dial(ctx, link, address, expected, n.key)
	if err != nil {
		s.Close()
		return nil, err
	}
	defer reverse.CloseUnlessKept()
	err = reverse.Step(ctx, handshakeTimeout, func() error {
		_, err := request(reverse, reversePath, reverseRequest{
			Mesh: mesh, Opener: n.engine.Self(), Answerer: expected, Nonce: nonce,
		}, true)
		return err
	})
	if err != nil {
		s.Close()
		return nil, err
	}
	n.mu.Lock()
	if s.closed {
		n.mu.Unlock()
		return nil, receive.ErrNotMember
	}
	paired := reverse.Keep()
	s.reverse = paired
	s.setClient(s.parent)
	close(s.clientReady)
	client := s.client
	n.mu.Unlock()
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
	defer c.CloseUnlessKept()
	var answer wireAdmission
	// The sponsor may wait on an admission role for up to joinAnswerTimeout.
	err = c.Step(ctx, joinAnswerTimeout+handshakeTimeout, func() error {
		resp, err := request(c, openPath, openRequest{Purpose: "join", Mesh: mesh, Node: name, Secret: secret, Address: advertise}, false)
		if err != nil {
			return err
		}
		return readJSON(resp.Body, openBytes, &answer)
	})
	if err != nil {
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
	defer c.CloseUnlessKept()
	err = c.Step(ctx, handshakeTimeout, func() error {
		resp, err := request(c, leavePath, message, false)
		if err != nil {
			return err
		}
		if err := readJSON(resp.Body, headerBytes, &ack); err != nil {
			return fmt.Errorf("peer: bad Leave acknowledgement: %w", err)
		}
		return nil
	})
	return ack, err
}
