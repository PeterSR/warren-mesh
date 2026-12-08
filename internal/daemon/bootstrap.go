package daemon

import (
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/burrowproof"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/termsafe"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

type burrowInviteRequest struct {
	Token  string `json:"token"`
	Link   string `json:"link,omitempty"`
	Node   string `json:"node,omitempty"`
	Finish bool   `json:"finish,omitempty"`
}

func (r *burrowInviteRequest) Validate() error {
	token, err := hex.DecodeString(r.Token)
	if err != nil || len(token) != 32 || r.Token != strings.ToLower(r.Token) {
		return errors.New("invalid burrow token")
	}
	if (r.Link != "" && object.ValidName(object.KindLink, r.Link) != nil) || (r.Node != "" && !validNodeName(r.Node)) ||
		(r.Link == "" && r.Node != "") || (r.Finish && r.Link != "") {
		return errors.New("invalid burrow invite options")
	}
	return nil
}

type burrowProofRequest struct {
	Nonce   string `json:"nonce"`
	Target  string `json:"target"`
	Inviter string `json:"inviter"`
}

func (r *burrowProofRequest) Validate() error {
	if !burrowproof.ValidNonce(r.Nonce) || !burrowproof.ValidTarget(r.Target) || object.CanonicalKey(r.Inviter) != nil {
		return errors.New("invalid burrow proof request")
	}
	return nil
}

func (d *Daemon) registerBootstrapControl(mux *upgrade.Mux) {
	mux.HandleFunc("POST /v1/control/burrow-invite", d.serveBurrowInvite)
	mux.HandleFunc("POST /v1/control/burrow-proof", d.serveBurrowProof)
	mux.HandleFunc("GET /v1/control/manage/logs", d.remoteRead("logs"))
	mux.HandleFunc("GET /v1/control/manage/status", d.remoteRead("status"))
}

func (d *Daemon) serveBurrowInvite(w http.ResponseWriter, r *http.Request) {
	var req burrowInviteRequest
	if err := upgrade.ReadJSONStrict(r, 4096, &req); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	// found: the retained invite exists. code is returned while it can
	// still be used: before it expires, or for a re-run by the key that
	// already redeemed it. key and up say who redeemed it and whether that
	// key is an active member with an authenticated peer session now.
	answer := struct {
		Code   string `json:"code,omitempty"`
		Key    string `json:"key,omitempty"`
		Found  bool   `json:"found"`
		Up     bool   `json:"up"`
		Active bool   `json:"active"`
		// Sponsored: the invite is spent. Its key was admitted, or was being
		// signed when the sponsor stopped. If the key is not an active
		// member now, the invite cannot bring it back.
		Sponsored bool `json:"sponsored"`
		Expired   bool `json:"expired"`
	}{}
	if req.Link != "" {
		code, p, err := d.node.BurrowInvite(req.Node, req.Link, req.Token)
		if err != nil {
			fail(w, 409, "invite-unavailable", err)
			return
		}
		if time.Now().Before(p.Expires) || p.UsedBy != "" {
			answer.Code = code.String()
		}
	}
	if p, ok := d.node.BurrowRedemption(req.Token); ok {
		answer.Found = true
		answer.Key = p.UsedBy
		answer.Expired = !time.Now().Before(p.Expires)
		answer.Sponsored = p.Sponsored
		answer.Active = p.UsedBy != "" && d.node.Engine().State().Members.Active(p.UsedBy)
		answer.Up = p.UsedBy != "" && d.node.Engine().State().Members.Active(p.UsedBy) && d.node.PeerClient(p.UsedBy) != nil
	}
	if req.Finish {
		if err := d.node.FinishBurrow(req.Token); err != nil {
			fail(w, 500, "invite-unavailable", err)
			return
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	upgrade.WriteJSON(w, 200, answer)
}

// serveBurrowProof signs a burrowing node's nonce with this node's key, so
// the burrower learns which key this host holds. It answers only once the
// install is finished: this node is an active member with nothing staged,
// the condition the installer confirms before it prints the proof.
func (d *Daemon) serveBurrowProof(w http.ResponseWriter, r *http.Request) {
	var req burrowProofRequest
	if err := upgrade.ReadJSONStrict(r, 4096, &req); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	status := d.Status()
	if status.State != "active" || status.Mesh == "" || status.Staged != 0 {
		fail(w, 409, "not-ready", errors.New("this node is not an active member with its install committed"))
		return
	}
	sig := burrowproof.Sign(d.node.Key(), status.Mesh, req.Target, req.Inviter, req.Nonce)
	upgrade.WriteJSON(w, 200, map[string]string{"key": d.node.Self(), "mesh": status.Mesh, "signature": sig})
}

func (d *Daemon) remoteRead(what string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		node := q.Get("node")
		if node == "" || validTarget(node) != nil {
			fail(w, 400, "bad-request", errors.New("node must name a member"))
			return
		}
		key, err := d.resolveKey(node)
		if err != nil {
			fail(w, 404, "no-target", err)
			return
		}
		q.Del("node")
		body, err := d.node.Peer().Manage(r.Context(), key, what, q)
		if err != nil {
			var peer *upgrade.Error
			if errors.As(err, &peer) {
				fail(w, peer.Status, termsafe.Line(peer.Code), errors.New(termsafe.Line(peer.Detail)))
			} else {
				fail(w, 502, "offline", err)
			}
			return
		}
		defer body.Close()
		if what == "status" {
			w.Header().Set("Content-Type", "application/json")
		} else {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		}
		w.WriteHeader(http.StatusOK)
		stream := flushWriter{w}
		_ = http.NewResponseController(w).Flush()
		_, _ = io.Copy(stream, body)
	}
}

type flushWriter struct{ http.ResponseWriter }

func (w flushWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if err == nil {
		err = http.NewResponseController(w.ResponseWriter).Flush()
	}
	return n, err
}
