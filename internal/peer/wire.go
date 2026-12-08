package peer

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/linkapi"
	"github.com/warren-mesh/warren-mesh/internal/member"
	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/joined"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/own"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

const (
	openPath         = "/v1/peer/open"
	reversePath      = "/v1/peer/reverse-open"
	leavePath        = "/v1/peer/leave"
	objectsPath      = "/v1/peer/objects"
	protocol         = "warren-peer"
	handshakeTimeout = 10 * time.Second
	// acceptHandshakeTimeout bounds the TLS handshake and the request headers
	// of an incoming channel, which hold one of the node's maxPreauth slots
	// before anything is proved. The client sends its ClientHello as soon as
	// the channel is up and its request right after the handshake, so an
	// honest channel needs about two round trips: well under a second on a
	// LAN, tailscale (also via DERP) or ssh -W, which is already connected
	// when Warren sees the channel. The tailscale link checks the peer's
	// tag before handing the channel over, so that does not count here.
	// Five seconds leaves room for a loaded machine or a slow relay, and an
	// idle connection gives its slot back after five seconds instead of ten
	// (twenty if it finished TLS). The body and the answer then get
	// handshakeTimeout, as before.
	acceptHandshakeTimeout = 5 * time.Second
	// maxPreauth is the node's incoming channels in that phase, over all
	// links. Each link has at most 64 (linkapi.MaxUnproven, also limited
	// per remote address), so strangers who fill one link leave room for
	// the others. A slot can hold an open body of up to openFreeBytes,
	// and larger ones (up to openBytes) share openBudget, so strangers
	// can make a node hold at most about 24 MiB of open bodies.
	maxPreauth = 128
	// openFreeBytes is the open body any channel may send before it is
	// proved. An Endorsement in a membership path is under 1 KiB, so this
	// holds a path of the full 64 with room to spare.
	openFreeBytes = 128 << 10
	// openBudget is shared by the larger open bodies of all channels not
	// yet proved. When it is spent, such an open is refused as busy,
	// while ordinary opens still pass.
	openBudget = 8 << 20
	// joinAnswerTimeout bounds how long a sponsor works on one join: the
	// longest admission verdict plus the handshake margin. The joiner waits
	// one more margin for the answer to arrive.
	joinAnswerTimeout = object.MaxAdmissionTimeout + handshakeTimeout
	openBytes         = 1 << 20
	leaveBytes        = 12 << 20
	headerBytes       = 16 << 10
)

const (
	maxOpenMesh   = 128
	maxOpenNode   = 64
	maxOpenSecret = 256
	minNonce      = 26
	maxNonce      = 128
)

type openRequest struct {
	Mesh    string     `json:"mesh"`
	Node    string     `json:"node,omitempty"`
	Purpose string     `json:"purpose"`
	Chain   []envelope `json:"chain,omitempty"`
	Secret  string     `json:"secret,omitempty"`
	// Address is, for a join, the joiner's own address on the link it
	// dialled through, so the sponsor has a route back to it.
	Address string `json:"address,omitempty"`
}

type reverseRequest struct {
	Mesh     string `json:"mesh"`
	Opener   string `json:"opener"`
	Answerer string `json:"answerer"`
	Nonce    string `json:"nonce"`
}

type wireLeave struct {
	Leave     envelope   `json:"leave"`
	Inventory []envelope `json:"inventory"`
}

type leaveAck struct {
	Digest string `json:"digest"`
}

func (o *openRequest) Validate() error {
	// A join through admission plugins alone does not know the mesh yet.
	meshOK := object.IsBase32ID(o.Mesh) || (o.Purpose == "join" && o.Mesh == "")
	if (o.Purpose != "peer" && o.Purpose != "join" && o.Purpose != "stream") || !meshOK ||
		len(o.Mesh) > maxOpenMesh || len(o.Chain) > member.MaxDepth || len(o.Node) > maxOpenNode || len(o.Secret) > maxOpenSecret ||
		len(o.Address) > linkapi.MaxAddressLen {
		return errors.New("peer: invalid open request")
	}
	return nil
}

func (r *reverseRequest) Validate() error {
	if !object.IsBase32ID(r.Mesh) || object.CanonicalKey(r.Opener) != nil || object.CanonicalKey(r.Answerer) != nil ||
		r.Opener == r.Answerer || len(r.Nonce) < minNonce || len(r.Nonce) > maxNonce {
		return errors.New("peer: invalid reverse request")
	}
	return nil
}

func (l *wireLeave) Validate() error {
	if l.Leave.Payload == "" || l.Leave.Sig == "" || l.Inventory == nil || len(l.Inventory) > object.MaxLeaveInventory {
		return errors.New("peer: invalid Leave request")
	}
	return nil
}

// envelope uses the strict object parser while the peer message surrounding
// it can gain fields. Pages read their envelopes individually.
type envelope struct{ object.Envelope }

func (e *envelope) UnmarshalJSON(b []byte) error {
	v, err := object.ParseEnvelope(b)
	if err == nil {
		e.Envelope = v
	}
	return err
}

func wrapEnvelopes(in []object.Envelope) []envelope {
	out := make([]envelope, 0, len(in))
	for _, v := range in {
		out = append(out, envelope{v})
	}
	return out
}

func unwrapEnvelopes(in []envelope) []object.Envelope {
	out := make([]object.Envelope, 0, len(in))
	for _, v := range in {
		out = append(out, v.Envelope)
	}
	return out
}

// readBody reads a request body of exactly size bytes (its
// Content-Length) into a buffer of that size, then decodes it.
func readBody(r io.Reader, size int64, dst any) error {
	b := make([]byte, size)
	if _, err := io.ReadFull(r, b); err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func readJSON(r io.Reader, limit int64, dst any) error {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return err
	}
	if int64(len(b)) > limit {
		return fmt.Errorf("peer: message exceeds %d bytes", limit)
	}
	return json.Unmarshal(b, dst)
}

var errHeaderLimit = errors.New("peer: header limit exceeded")

// request sends one peer request on c and reads its answer, which carries
// the status the caller wants. On an upgrade what was read past the answer's
// headers is put back (Unread), so c is the new protocol's connection; an
// answer with a body is read through resp.Body. It is one protocol step: the
// caller runs it in a Step.
func request(c *own.Conn, path string, body any, switchProtocols bool) (*http.Response, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	limit := openBytes
	if path == leavePath {
		limit = leaveBytes
	}
	if len(b) > limit {
		return nil, errors.New("peer: outgoing request too large")
	}
	req, err := http.NewRequest(http.MethodPost, "http://warren"+path, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if switchProtocols {
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", protocol)
	}
	if path == leavePath {
		// The listener can reject the upload after its headers, while
		// the body writer is still blocked on the other end of the pipe.
		var writer sync.WaitGroup
		writer.Add(1)
		joined.Go(&writer, func() { _ = req.Write(c) })
		defer func() {
			_ = c.SetWriteDeadline(time.Now()) // own:ok cuts only the write half while the caller still reads the answer, which a Step cannot say
			writer.Wait()
		}()
	} else if err := req.Write(c); err != nil {
		return nil, err
	}
	limitHeader := int64(headerBytes)
	if path == openPath && switchProtocols {
		limitHeader += int64(base64.StdEncoding.EncodedLen(openBytes))
	}
	r := &upgrade.HeaderLimit{R: c, Left: limitHeader, Err: errHeaderLimit}
	br := bufio.NewReader(r)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		return nil, err
	}
	r.Lift()
	want := http.StatusOK
	if switchProtocols {
		want = http.StatusSwitchingProtocols
	}
	if resp.StatusCode != want {
		return nil, upgrade.ReadError(resp)
	}
	if switchProtocols && resp.Header.Get("Upgrade") != protocol {
		return nil, errors.New("peer: wrong upgrade protocol")
	}
	if switchProtocols {
		c.Unread(br) // an answer with a body keeps reading it through br: only an upgrade hands the rest back
	}
	return resp, nil
}

func writeResponse(c net.Conn, status int, headers http.Header, body any) error {
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	var b bytes.Buffer
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", status, http.StatusText(status))
	if status == http.StatusSwitchingProtocols {
		b.WriteString("Connection: Upgrade\r\nUpgrade: " + protocol + "\r\n")
	} else {
		fmt.Fprintf(&b, "Connection: close\r\nContent-Type: application/json\r\nContent-Length: %d\r\n", len(payload))
	}
	if err := headers.Write(&b); err != nil {
		return err
	}
	b.WriteString("\r\n")
	b.Write(payload)
	_, err := c.Write(b.Bytes())
	return err
}

// handshake runs the TLS handshake on c, as the server or the client, and
// returns the far side's key. The TLS layer takes the place of c's view in
// place, so there is still one connection and one owner, and c's Close still
// closes the socket under it without waiting for a peer that stopped reading.
// It is one protocol step: the caller runs it in a Step, which bounds it and
// ends it with the context. (tls.Conn.HandshakeContext is not used: it closes
// the connection itself when its context ends, a second closer.)
func handshake(c *own.Conn, key *nodekey.Key, server bool) (string, error) {
	cfg := key.TLSConfig(server)
	var tc *tls.Conn
	if err := c.Layer(func(under net.Conn) net.Conn {
		if server {
			tc = tls.Server(under, cfg)
		} else {
			tc = tls.Client(under, cfg)
		}
		return tc
	}); err != nil {
		return "", err
	}
	if err := tc.Handshake(); err != nil {
		return "", err
	}
	return nodekey.PeerKey(tc.ConnectionState())
}
