package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/invite"
	"github.com/warren-mesh/warren-mesh/internal/mesh"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/httpx"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

func serveHTTP(ctx context.Context, ln net.Listener, h http.Handler) error {
	return httpx.Serve(ctx, &http.Server{Handler: h}, ln)
}

func fail(w http.ResponseWriter, status int, code string, err error) {
	upgrade.WriteError(w, status, code, err.Error())
}

// serveControl is the control API (operators and the warren CLI). It is
// local only: there is no remote control API. A change to another node is a
// signed request this node sends for the operator (`node` in a body).
func (d *Daemon) serveControl(ctx context.Context, ln net.Listener) error {
	return serveHTTP(ctx, ln, d.tracked(d.controlMux()))
}

// remoteTimeout bounds how long a change on another node waits for that
// node's decisions.
const remoteTimeout = 5 * time.Minute

// controlMux is the routes of the control API (docs/openapi/control.yaml).
// Every body is read with upgrade.ReadJSONStrict: this is a local API, so
// unknown fields are refused.
func (d *Daemon) controlMux() *upgrade.Mux {
	mux := upgrade.NewMux()
	d.registerBootstrapControl(mux)
	mux.HandleFunc("GET /v1/control/status", func(w http.ResponseWriter, r *http.Request) {
		upgrade.WriteJSON(w, 200, d.Status())
	})
	mux.HandleFunc("POST /v1/control/init", func(w http.ResponseWriter, r *http.Request) {
		var req initRequest
		if err := upgrade.ReadJSONStrictOptional(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		if req.Node == "" {
			req.Node = d.defaultName()
		}
		if !validNodeName(req.Node) {
			fail(w, 400, "bad-request", errors.New("the default node name "+req.Node+" is not a valid name; pass node"))
			return
		}
		if err := d.node.Init(req.Node); err != nil {
			fail(w, 409, "conflict", err)
			return
		}
		d.joined()
		upgrade.WriteJSON(w, 201, map[string]string{"mesh": d.node.Mesh(), "node": d.node.Name(), "key": d.node.Self()})
	})
	mux.HandleFunc("POST /v1/control/invites", func(w http.ResponseWriter, r *http.Request) {
		var req inviteRequest
		if err := upgrade.ReadJSONStrictOptional(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		ttl := 15 * time.Minute
		if req.TTL != "" {
			ttl, _ = time.ParseDuration(req.TTL) // checked by Validate
		}
		if req.Link == "" && d.node.Mesh() != "" { // outside a mesh, Invite says so
			id, err := d.inviteLink()
			if err != nil {
				fail(w, 409, "link-choice", err)
				return
			}
			req.Link = id
		}
		code, err := d.node.Invite(req.Node, req.Link, ttl)
		if err != nil {
			fail(w, 409, "conflict", err)
			return
		}
		upgrade.WriteJSON(w, 201, map[string]string{"code": code.String()})
	})
	mux.HandleFunc("POST /v1/control/join", func(w http.ResponseWriter, r *http.Request) {
		var req joinRequest
		if err := upgrade.ReadJSONStrictOptional(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		if m := d.node.Mesh(); m != "" {
			fail(w, 409, "conflict", errors.New("this node is already in mesh "+m))
			return
		}
		opt := mesh.JoinOptions{Name: req.Node, Wait: 2 * time.Minute, Link: req.Link, Address: req.Address, KeepRoute: req.KeepRoute}
		if req.Wait != "" {
			opt.Wait, _ = time.ParseDuration(req.Wait) // checked by Validate
		}
		if req.Code != "" {
			c, err := invite.Parse(req.Code)
			if err != nil {
				fail(w, 400, "bad-request", err)
				return
			}
			opt.Code = &c
		}
		if err := d.node.Join(r.Context(), opt); err != nil {
			fail(w, 403, "refused", err)
			return
		}
		d.joined()
		upgrade.WriteJSON(w, 200, map[string]string{"mesh": d.node.Mesh(), "node": d.node.Name()})
	})
	mux.HandleFunc("POST /v1/control/leave", func(w http.ResponseWriter, r *http.Request) {
		if err := d.Leave(r.Context()); err != nil {
			fail(w, 409, "conflict", err)
			return
		}
		upgrade.WriteJSON(w, 200, map[string]string{"left": "this node left the mesh; its key and state are wiped and Warren restarts with a new key and no mesh"})
	})
	mux.HandleFunc("POST /v1/control/endorse", func(w http.ResponseWriter, r *http.Request) {
		var req endorseRequest
		if err := upgrade.ReadJSONStrict(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		key, err := d.resolveKey(req.Subject)
		if err != nil {
			fail(w, 404, "no-target", err)
			return
		}
		v, err := d.node.Engine().EndorseServiceClaim(key, req.Claim, req.Revoke)
		if err != nil {
			if errors.Is(err, object.ErrInvalid) {
				fail(w, 400, "bad-request", err)
			} else {
				fail(w, statusOf(err), "conflict", err)
			}
			return
		}
		upgrade.WriteJSON(w, 200, d.localChange(v))
	})
	mux.HandleFunc("POST /v1/control/rollout/skip", func(w http.ResponseWriter, r *http.Request) {
		var req rolloutSkipRequest
		if err := upgrade.ReadJSONStrict(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		key, err := d.resolveKey(req.Node)
		if err != nil {
			fail(w, 404, "no-target", err)
			return
		}
		v, err := d.node.Engine().RolloutSkip(req.Rollout, key)
		if err != nil {
			fail(w, statusOf(err), "conflict", err)
			return
		}
		upgrade.WriteJSON(w, 200, d.localChange(v))
	})
	mux.HandleFunc("GET /v1/control/members", func(w http.ResponseWriter, r *http.Request) {
		upgrade.WriteJSON(w, 200, map[string]any{"members": d.node.Members()})
	})
	mux.HandleFunc("GET /v1/control/peers", func(w http.ResponseWriter, r *http.Request) {
		upgrade.WriteJSON(w, 200, map[string]any{"peers": d.Peers()})
	})
	mux.HandleFunc("PUT /v1/control/peers/{key}/labels", func(w http.ResponseWriter, r *http.Request) {
		var req labelsRequest
		if err := upgrade.ReadJSONStrict(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		key, err := d.resolveKey(r.PathValue("key"))
		if err != nil {
			fail(w, 404, "no-target", err)
			return
		}
		if err := d.node.Store().SetPeerLabels(key, formatLabels(req.Labels)); err != nil {
			fail(w, 500, "internal", err)
			return
		}
		d.node.Engine().ServiceFactsChanged()
		upgrade.WriteJSON(w, 200, map[string]any{"key": key, "labels": req.Labels})
	})
	mux.HandleFunc("POST /v1/control/clock/reset", func(w http.ResponseWriter, r *http.Request) {
		if err := d.node.Engine().ResetClock(); err != nil {
			fail(w, 500, "internal", err)
			return
		}
		upgrade.WriteJSON(w, 200, map[string]string{"clock": "the clock floor is now the wall time"})
	})
	mux.HandleFunc("GET /v1/control/objects", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		objs, err := d.Objects(q.Get("kind"), q.Get("name"), q.Get("node"))
		if err != nil {
			fail(w, 404, "no-target", err)
			return
		}
		upgrade.WriteJSON(w, 200, map[string]any{"objects": objs})
	})
	mux.HandleFunc("POST /v1/control/apply", func(w http.ResponseWriter, r *http.Request) {
		var req applyRequest
		if err := upgrade.ReadJSONStrict(r, 8<<20, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), remoteTimeout)
		defer cancel()
		res, err := d.Apply(ctx, req.Node, req.Objects)
		writeChanges(w, res, err)
	})
	mux.HandleFunc("POST /v1/control/delete", func(w http.ResponseWriter, r *http.Request) {
		var req deleteRequest
		if err := upgrade.ReadJSONStrict(r, 1<<20, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), remoteTimeout)
		defer cancel()
		var res []Change
		var err error
		if req.By != "" {
			res, err = d.DeleteBy(ctx, req.Node, req.By)
		} else {
			res, err = d.deleteObjects(ctx, req.Node, req.Objects, req.Orphan)
		}
		writeChanges(w, res, err)
	})
	mux.HandleFunc("POST /v1/control/gc", func(w http.ResponseWriter, r *http.Request) {
		res, err := d.GC()
		if err != nil {
			fail(w, 500, "unavailable", err)
			return
		}
		upgrade.WriteJSON(w, 200, res)
	})
	mux.HandleFunc("POST /v1/control/secrets", func(w http.ResponseWriter, r *http.Request) {
		var req secretRequest
		if err := upgrade.ReadJSONStrict(r, 8<<20, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		in, err := d.secretInput(req)
		if err != nil {
			fail(w, 400, "bad-request", err)
			return
		}
		res, err := d.WriteSecret(req.Name, in)
		if err != nil {
			writeChanges(w, nil, err)
			return
		}
		writeChanges(w, []Change{res}, nil)
	})
	mux.HandleFunc("POST /v1/control/secrets/reveal", func(w http.ResponseWriter, r *http.Request) {
		var req revealRequest
		if err := upgrade.ReadJSONStrict(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		v, err := d.RevealSecret(req.From, req.Name)
		if err != nil {
			writeChanges(w, nil, err)
			return
		}
		defer zeroValues(v.Data)
		w.Header().Set("Cache-Control", "no-store")
		upgrade.WriteJSON(w, 200, map[string]any{"name": v.Name, "from": v.From, "epoch": v.Epoch, "data": v.Data})
	})
	mux.HandleFunc("POST /v1/control/enabled", func(w http.ResponseWriter, r *http.Request) {
		var req enabledRequest
		if err := upgrade.ReadJSONStrict(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), remoteTimeout)
		defer cancel()
		res, err := d.SetEnabled(ctx, req.Node, req.Program, *req.Enabled)
		writeChanges(w, res, err)
	})
	if d.cfg.EnableTestUpgrade {
		mux.HandleFunc("POST /v1/control/test-self-update", d.testUpgrade)
	}
	return mux
}

// rolloutSkipRequest is POST /v1/control/rollout/skip: let a Rollout of this
// node continue past a node (by name or key) whose evidence is missing.
type rolloutSkipRequest struct {
	Rollout string `json:"rollout"`
	Node    string `json:"node"`
}

func (r *rolloutSkipRequest) Validate() error {
	if object.ValidName(object.KindRollout, r.Rollout) != nil || r.Node == "" || len(r.Node) > maxKeyLen {
		return errors.New("give the Rollout's name and a member name or key")
	}
	return nil
}

// changeError is a refusal that happened before anything was changed.
type changeError struct {
	status int
	code   string
	err    error
}

func (e *changeError) Error() string { return e.err.Error() }
func (e *changeError) Unwrap() error { return e.err }

func refuse(status int, code string, format string, args ...any) error {
	return &changeError{status, code, fmt.Errorf(format, args...)}
}

// writeChanges answers a change. A change that stopped part way is still a
// 200: the answer lists what committed and says why it stopped.
func writeChanges(w http.ResponseWriter, res []Change, err error) {
	var ce *changeError
	if errors.As(err, &ce) && len(res) == 0 {
		fail(w, ce.status, ce.code, ce.err)
		return
	}
	if err != nil && len(res) == 0 {
		fail(w, 409, "conflict", err)
		return
	}
	out := map[string]any{"changes": res}
	if err != nil {
		out["stopped"] = err.Error()
	}
	upgrade.WriteJSON(w, 200, out)
}

// joined runs after init or join: the staged objects become this node's
// first committed generations.
func (d *Daemon) joined() {
	if err := d.flushStaged(); err != nil {
		d.log.Error("commit staged objects", "err", err)
	}
	if err := d.reconcile(); err != nil {
		d.log.Error("reconcile", "err", err)
	}
}

func validNodeName(s string) bool {
	return object.IsDNSLabel(s) && len(s) <= object.MaxNodeScopedName
}

// initRequest is the body of POST /v1/control/init.
type initRequest struct {
	Node string `json:"node"`
}

// Validate checks the name; an empty node means "the link's name".
func (r *initRequest) Validate() error {
	if r.Node != "" && !validNodeName(r.Node) {
		return fmt.Errorf("node names are DNS labels of at most %d bytes", object.MaxNodeScopedName)
	}
	return nil
}

// inviteRequest is the body of POST /v1/control/invites.
type inviteRequest struct {
	Node string `json:"node"`
	Link string `json:"link"`
	TTL  string `json:"ttl"`
}

// Validate checks the names and the ttl (1m to 24h; empty: 15m).
func (r *inviteRequest) Validate() error {
	if r.Node != "" && !validNodeName(r.Node) {
		return errors.New("bad node name")
	}
	if r.Link != "" && object.ValidName(object.KindLink, r.Link) != nil {
		return errors.New("bad link name")
	}
	if r.TTL != "" {
		t, err := time.ParseDuration(r.TTL)
		if err != nil || len(r.TTL) > maxDurString || t < time.Minute || t > 24*time.Hour {
			return errors.New("ttl must be a duration between 1m and 24h")
		}
	}
	return nil
}

// joinRequest is the body of POST /v1/control/join. A join without a code
// goes through the admission plugins only.
type joinRequest struct {
	Code      string `json:"code"`
	Node      string `json:"node"`
	Wait      string `json:"wait"`
	Link      string `json:"link"`
	Address   string `json:"address"`
	KeepRoute bool   `json:"keepRoute"`
}

// Validate checks the node name, the code's shape and the wait.
func (r *joinRequest) Validate() error {
	if r.Node != "" && !validNodeName(r.Node) {
		return errors.New("bad node name")
	}
	if len(r.Code) > maxCodeLen {
		return fmt.Errorf("code is at most %d bytes", maxCodeLen)
	}
	if r.Code != "" {
		if _, err := invite.Parse(r.Code); err != nil {
			return err
		}
	}
	if (r.Link == "") != (r.Address == "") || (r.Link != "" && r.Code != "") ||
		(r.Link != "" && object.ValidName(object.KindLink, r.Link) != nil) || len(r.Address) > 512 ||
		strings.ContainsAny(r.Address, " \t\n\r\x00") || (r.KeepRoute && r.Code == "" && r.Link == "") {
		return errors.New("join needs a valid invite or link and address to keep a route")
	}

	if r.Wait != "" {
		t, err := time.ParseDuration(r.Wait)
		if err != nil || len(r.Wait) > maxDurString || t <= 0 {
			return errors.New("wait must be a positive duration such as 2m")
		}
	}
	return nil
}

func validTarget(node string) error {
	if node != "" && len(node) > maxKeyLen {
		return fmt.Errorf("node is a member name or key of at most %d bytes", maxKeyLen)
	}
	return nil
}

// applyRequest is the body of POST /v1/control/apply.
type applyRequest struct {
	Node    string     `json:"node"`
	Objects []Manifest `json:"objects"`
}

// Validate checks the shape; the objects themselves are checked by Apply.
func (r *applyRequest) Validate() error {
	if err := validTarget(r.Node); err != nil {
		return err
	}
	if len(r.Objects) == 0 || len(r.Objects) > maxApplyObjects {
		return fmt.Errorf("objects is required and has at most %d entries", maxApplyObjects)
	}
	for i := range r.Objects {
		m := &r.Objects[i]
		if m.Kind == "" || len(m.Kind) > maxKindLen {
			return fmt.Errorf("objects[%d]: kind is required", i)
		}
		if m.Metadata.Name == "" || len(m.Metadata.Name) > maxNameLen {
			return fmt.Errorf("objects[%d]: metadata.name is required and at most %d bytes", i, maxNameLen)
		}
	}
	return nil
}

// ObjectRef names one object of a node.
type ObjectRef struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// deleteRequest is the body of POST /v1/control/delete: the objects to
// delete, or `by` to delete everything a key deployed.
type deleteRequest struct {
	Node    string      `json:"node"`
	Objects []ObjectRef `json:"objects"`
	By      string      `json:"by"`
	// Orphan deletes Distributions without removing what they own.
	Orphan bool `json:"orphan"`
}

// Validate checks that exactly one of objects and by is given.
func (r *deleteRequest) Validate() error {
	if err := validTarget(r.Node); err != nil {
		return err
	}
	if (len(r.Objects) == 0) == (r.By == "") {
		return errors.New("give either objects or by")
	}
	if len(r.Objects) > maxApplyObjects {
		return fmt.Errorf("objects has at most %d entries", maxApplyObjects)
	}
	if len(r.By) > maxKeyLen {
		return fmt.Errorf("by is a member name or key of at most %d bytes", maxKeyLen)
	}
	for i, o := range r.Objects {
		if r.Orphan && o.Kind != object.KindDistribution {
			return fmt.Errorf("objects[%d]: orphan applies to Distributions only", i)
		}
		if !object.NodeScoped(o.Kind) && !(r.Node == "" && (o.Kind == object.KindServiceName || o.Kind == object.KindDistribution || o.Kind == object.KindRollout || o.Kind == object.KindSecret)) {
			return fmt.Errorf("objects[%d]: %q is not a node-scoped kind", i, o.Kind)
		}
		if o.Name == "" || len(o.Name) > maxNameLen || object.ValidName(o.Kind, o.Name) != nil {
			return fmt.Errorf("objects[%d]: bad name", i)
		}
	}
	return nil
}

// enabledRequest is the body of POST /v1/control/enabled: stop or start a
// Program by changing only its spec.enabled.
type enabledRequest struct {
	Node    string `json:"node"`
	Program string `json:"program"`
	Enabled *bool  `json:"enabled"`
}

// Validate checks the program name and that enabled is given.
func (r *enabledRequest) Validate() error {
	if err := validTarget(r.Node); err != nil {
		return err
	}
	if r.Program == "" || len(r.Program) > maxNameLen || object.ValidName(object.KindProgram, r.Program) != nil {
		return errors.New("program is required and must be a Program name")
	}
	if r.Enabled == nil {
		return errors.New("enabled is required")
	}
	return nil
}

// labelsRequest is the body of PUT /v1/control/peers/{key}/labels.
type endorseRequest struct {
	Subject string `json:"subject"`
	Claim   string `json:"claim"`
	Revoke  bool   `json:"revoke"`
}

func (r *endorseRequest) Validate() error {
	if r.Subject == "" || len(r.Subject) > maxKeyLen || r.Claim == "" || len(r.Claim) > 324 {
		return errors.New("give a member name or key and a ServiceName or label claim")
	}
	return nil
}

type labelsRequest struct {
	Labels map[string]string `json:"labels"`
}

const maxPeerLabels = 64

// Validate checks the labels; an empty map removes them.
func (r *labelsRequest) Validate() error {
	if r.Labels == nil {
		return errors.New("labels is required (an empty map removes them)")
	}
	if len(r.Labels) > maxPeerLabels {
		return fmt.Errorf("at most %d labels", maxPeerLabels)
	}
	for k, v := range r.Labels {
		if k == "" || len(k) > 253 || len(v) > 63 || strings.ContainsAny(k+v, ",= \t\r\n") {
			return fmt.Errorf("bad label %q=%q", k, v)
		}
	}
	return nil
}

func formatLabels(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return strings.Join(parts, ",")
}

func parseLabels(s string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(part, "="); ok {
			out[k] = v
		}
	}
	return out
}

// resolveKey turns a member name or key into a key.
func (d *Daemon) resolveKey(s string) (string, error) {
	if object.CanonicalKey(s) == nil {
		return s, nil
	}
	if key := d.node.KeyOf(s); key != "" {
		return key, nil
	}
	return "", fmt.Errorf("no active member called %q", s)
}

func (d *Daemon) defaultName() string {
	for _, l := range d.node.Links() {
		if self, up := l.Up(); up && self.Name != "" {
			return self.Name
		}
	}
	h, _ := hostname()
	return h
}

// Change is the result of one applied, deleted or toggled object.
type Change struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
	// Outcome is `committed`, `staged` (this node is in no mesh yet),
	// `unchanged`, or for a change on another node that node's decision
	// (for example `stale-base`, `not-accepted`, `held`, ...).
	Outcome    string `json:"outcome"`
	Reason     string `json:"reason,omitempty"`
	Digest     string `json:"digest,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
	// Guard is the state of the lockout guard a change on another node
	// opened: `confirmed`, `rolled-back`, or still `committed` or `ready`.
	Guard string `json:"guard,omitempty"`
}

// localChange is the result of a commit this node just made. Its generation
// is the one the store holds for the object: commits of requests from other
// members can land between a node's own, so it cannot be counted back from
// the last generation.
func (d *Daemon) localChange(v *object.Version) Change {
	c := Change{Kind: v.Object.Kind, Name: v.Object.Metadata.Name, Outcome: store.OutcomeCommitted, Digest: v.Digest.String()}
	id := object.Identity{Kind: v.Object.Kind, Scope: d.node.Self(), Name: v.Object.Metadata.Name}
	if row, err := d.node.Store().Committed(id.Key()); err == nil {
		c.Generation = row.Gen
	}
	return c
}

// ObjectView is a stored object as `warren get` shows it.
type ObjectView struct {
	Object object.Object `json:"object"`
	Digest string        `json:"digest,omitempty"`
	Signer string        `json:"signer,omitempty"`
	Seq    uint64        `json:"seq,omitempty"`
	// Generation is the generation this node committed the object at, when
	// this version is the committed one (not for a request or a staged object).
	Generation uint64 `json:"generation,omitempty"`
	Staged     bool   `json:"staged,omitempty"`
	Request    bool   `json:"request,omitempty"`
	// Local is set for this node's own objects that its operator applied
	// (staged, or committed by this node with no other author, request or
	// bundle: locallyApplied). `warren node add` changes only those.
	Local bool `json:"local,omitempty"`
}

// Objects lists objects by kind and name (both optional). Without node it
// is this node's committed objects (staged ones outside a mesh); with node,
// that member's committed objects as this node has them; node "*" lists
// every stored version of every kind and signer, requests included.
func (d *Daemon) Objects(kind, name, node string) ([]ObjectView, error) {
	out := []ObjectView{}
	match := func(o *object.Object) bool {
		return (kind == "" || strings.EqualFold(o.Kind, kind)) && (name == "" || o.Metadata.Name == name)
	}
	if node == "" && d.node.Mesh() == "" {
		objs, err := d.staged()
		for _, o := range objs {
			if match(&o) {
				out = append(out, ObjectView{Object: o, Staged: true, Local: true})
			}
		}
		return out, err
	}
	signer := d.node.Self()
	if node == "*" {
		signer = ""
	} else if node != "" {
		var err error
		if signer, err = d.resolveKey(node); err != nil {
			return nil, err
		}
	}
	var rows []store.StoredVersion
	var err error
	if signer != "" {
		rows, err = d.node.Store().BySignerBlobs(signer)
	} else {
		rows, err = d.node.Store().SinceBlobs(0, 100000)
	}
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.Tomb || (kind != "" && !strings.EqualFold(row.Kind, kind)) {
			continue
		}
		v := row.Version
		if !match(&v.Object) || (signer != "" && v.Role() != object.RoleCommitted && v.Role() != object.RoleWish) {
			continue
		}
		role := v.Role()
		self := d.node.Self()
		// Local: this node's own committed object or wish, in its scope, as
		// its operator applied it; never a request it sent to another node.
		local := (role == object.RoleCommitted || role == object.RoleWish) && v.Object.Metadata.Scope == self && locallyApplied(v, self)
		var gen uint64
		if role == object.RoleCommitted || role == object.RoleWish {
			id := object.Identity{Kind: v.Object.Kind, Scope: v.Object.Metadata.Scope, Name: v.Object.Metadata.Name}
			if c, err := d.node.Store().Committed(id.Key()); err == nil && c.Digest == row.Digest {
				gen = c.Gen
			}
		}
		out = append(out, ObjectView{Object: v.Object, Digest: row.Digest, Signer: row.Signer, Seq: row.Seq, Generation: gen, Request: role == object.RoleRequest,
			Local: local})
	}
	slices.SortFunc(out, func(a, b ObjectView) int {
		if c := strings.Compare(a.Object.Kind, b.Object.Kind); c != 0 {
			return c
		}
		if c := strings.Compare(a.Object.Metadata.Name, b.Object.Metadata.Name); c != 0 {
			return c
		}
		return strings.Compare(a.Signer, b.Signer)
	})
	return out, nil
}

// Apply applies manifests to this node (node ""), or sends them as signed
// requests to another node and waits for each decision.
func (d *Daemon) Apply(ctx context.Context, node string, ms []Manifest) ([]Change, error) {
	if node != "" {
		objs := make([]object.Object, 0, len(ms))
		for i := range ms {
			o, err := ms[i].Object(ms[i].Metadata.Scope)
			if err != nil {
				return nil, refuse(400, "bad-request", "%w", err)
			}
			if !object.NodeScoped(o.Kind) {
				return nil, refuse(400, "bad-request", "%s can only be applied by its local creator", o.Kind)
			}
			objs = append(objs, o)
		}
		res, err := d.node.Peer().ApplyOn(ctx, node, objs)
		return peerChanges(res), err
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	self := d.node.Self()
	objs := make([]object.Object, 0, len(ms))
	seen := map[string]bool{}
	for i := range ms {
		o, err := ms[i].Object(self)
		if err != nil {
			return nil, refuse(400, "bad-request", "%w", err)
		}
		id := o.Kind + "/" + o.Metadata.Name
		if seen[id] {
			return nil, refuse(400, "bad-request", "%s is given twice", id)
		}
		seen[id] = true
		if object.IsReservedProgram(o.Kind, o.Metadata.Name) {
			return nil, refuse(400, "bad-request", "Program/%s is Warren's own and changes only through install", object.WarrenProgram)
		}
		if err := d.checkObject(o); err != nil {
			return nil, refuse(400, "bad-request", "%s: %w", id, err)
		}
		if err := checkLocalScript(o); err != nil {
			return nil, refuse(400, "bad-request", "%s: %w", id, err)
		}
		objs = append(objs, o)
	}
	d.claimProgramArtifacts(objs)
	if err := d.checkSet(objs); err != nil {
		return nil, refuse(400, "bad-request", "%w", err)
	}
	if d.afterCheck != nil {
		d.afterCheck()
	}
	sortObjects(objs)
	var out []Change
	var err error
	for _, o := range objs {
		if d.node.Mesh() == "" {
			if err = d.stage(o, false); err != nil {
				break
			}
			out = append(out, Change{Kind: o.Kind, Name: o.Metadata.Name, Outcome: "staged"})
			continue
		}
		var v *object.Version
		if v, err = d.node.Engine().Publish(o, false); err != nil {
			break
		}
		if err = d.unstage(o.Kind, o.Metadata.Name); err != nil {
			break
		}
		out = append(out, d.localChange(v))
	}
	if d.afterCommit != nil {
		d.afterCommit()
	}
	return d.afterLocal(out, err)
}

// afterLocal reconciles after local commits.
func (d *Daemon) afterLocal(out []Change, err error) ([]Change, error) {
	if len(out) > 0 {
		if rerr := d.reconcile(); rerr != nil && err == nil {
			err = fmt.Errorf("committed, but not all of it could be carried out: %w", rerr)
		}
	}
	if err != nil && len(out) == 0 {
		return nil, refuse(statusOf(err), "conflict", "%w", err)
	}
	return out, err
}

func statusOf(err error) int {
	switch {
	case errors.Is(err, receive.ErrNotMember), errors.Is(err, receive.ErrLeft), errors.Is(err, receive.ErrClockAhead):
		return 409
	case errors.Is(err, store.ErrLimit):
		return 507
	}
	return 409
}

// checkSet checks what a single object's validation cannot see: that roles
// point at programs that will exist, one Service per program, the listen
// path of raw Services, and the number of children.
func (d *Daemon) checkSet(applied []object.Object) error {
	cur, _, _, err := d.current()
	if err != nil {
		return err
	}
	set := map[string]object.Object{}
	for _, o := range cur {
		set[o.Kind+"/"+o.Metadata.Name] = o
	}
	for _, o := range applied {
		set[o.Kind+"/"+o.Metadata.Name] = o
	}
	has := func(program string) bool {
		_, p := set[object.KindProgram+"/"+program]
		_, x := set[object.KindExternalProgram+"/"+program]
		return p || x
	}
	owner := map[string]string{}
	children := 0
	for _, o := range set {
		switch o.Kind {
		case object.KindChild:
			children++
			if _, err := d.childSpec(o); err != nil {
				return err
			}
		case object.KindService:
			var s serviceSpec
			_ = json.Unmarshal(o.Spec, &s)
			if other, dup := owner[s.Program]; dup {
				return fmt.Errorf("program %s would have two Services, %s and %s", s.Program, other, o.Metadata.Name)
			}
			owner[s.Program] = o.Metadata.Name
		}
	}
	if children > object.MaxChildren {
		return fmt.Errorf("a node holds at most %d children", object.MaxChildren)
	}
	for _, o := range applied {
		switch o.Kind {
		case object.KindProgram:
			if _, x := set[object.KindExternalProgram+"/"+o.Metadata.Name]; x {
				return fmt.Errorf("%s is already an ExternalProgram", o.Metadata.Name)
			}
			if err := checkProgramPaths(d.cfg.RuntimeDir, o.Metadata.Name); err != nil {
				return err
			}
		case object.KindExternalProgram:
			if _, p := set[object.KindProgram+"/"+o.Metadata.Name]; p {
				return fmt.Errorf("%s is already a Program", o.Metadata.Name)
			}
		case object.KindService, object.KindLink, object.KindAdmission, object.KindSupervisor, object.KindStoreAccess:
			var r roleSpec
			_ = json.Unmarshal(o.Spec, &r)
			if !has(r.Program) {
				return fmt.Errorf("%s/%s: its program %q is not there; apply the Program first or in the same call", o.Kind, o.Metadata.Name, r.Program)
			}
			if o.Kind == object.KindService {
				spec, err := serviceToSpec(o)
				if err == nil {
					err = checkListen(d.cfg.RuntimeDir, r.Program, spec.Listen, true)
				}
				if err != nil {
					return fmt.Errorf("in Service/%s: %w", o.Metadata.Name, err)
				}
			}
		}
	}
	return nil
}

// Delete deletes objects of this node, or requests their deletion on
// another node, roles before the programs they refer to.
func (d *Daemon) Delete(ctx context.Context, node string, refs []ObjectRef) ([]Change, error) {
	return d.deleteObjects(ctx, node, refs, false)
}

func (d *Daemon) deleteObjects(ctx context.Context, node string, refs []ObjectRef, orphan bool) ([]Change, error) {
	if node != "" {
		ids := make([]object.Identity, 0, len(refs))
		for _, r := range refs {
			ids = append(ids, object.Identity{Kind: r.Kind, Name: r.Name})
		}
		res, err := d.node.Peer().DeleteOn(ctx, node, ids)
		return peerChanges(res), err
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	cur, _, _, err := d.current()
	if err != nil {
		return nil, err
	}
	var objs []object.Object
	var unreadable []Change
	for _, r := range refs {
		var o object.Object
		i := slices.IndexFunc(cur, func(o object.Object) bool { return o.Kind == r.Kind && o.Metadata.Name == r.Name })
		if i >= 0 {
			o = cur[i]
		} else if r.Kind == object.KindServiceName || r.Kind == object.KindDistribution || r.Kind == object.KindRollout || r.Kind == object.KindSecret {
			id := object.Identity{Kind: r.Kind, Scope: d.node.Self(), Name: r.Name}
			row, v, err := d.node.Store().VersionBlob(id.Key(), d.node.Self())
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
			if err == nil && !row.Tomb {
				o = v.Object
			}
		}
		if o.Kind == "" {
			if bad, err := d.isUnreadableStaged(r.Kind, r.Name); err != nil {
				return nil, err
			} else if bad {
				unreadable = append(unreadable, Change{Kind: r.Kind, Name: r.Name, Outcome: "dropped"})
				continue
			}
			return nil, refuse(404, "no-target", "no %s called %q", r.Kind, r.Name)
		}
		if object.IsReservedProgram(o.Kind, o.Metadata.Name) {
			return nil, refuse(400, "bad-request", "Program/%s is Warren's own", object.WarrenProgram)
		}
		objs = append(objs, o)
	}
	// Every ref has been checked: only now is anything changed, so a ref that
	// cannot be deleted leaves the others alone.
	for _, c := range unreadable {
		if err := d.dropStaged(c.Kind, c.Name); err != nil {
			return nil, err
		}
	}
	sortObjects(objs)
	slices.Reverse(objs)
	out := unreadable
	for _, o := range objs {
		if d.node.Mesh() == "" {
			if err = d.stage(o, true); err != nil {
				break
			}
			out = append(out, Change{Kind: o.Kind, Name: o.Metadata.Name, Outcome: "staged"})
			continue
		}
		if _, cerr := d.committed(o.Kind, o.Metadata.Name); object.NodeScoped(o.Kind) && errors.Is(cerr, store.ErrNotFound) {
			// Only staged (a leftover of a flush that has not finished):
			// there is nothing committed to delete.
			if err = d.stage(o, true); err != nil {
				break
			}
			out = append(out, Change{Kind: o.Kind, Name: o.Metadata.Name, Outcome: "staged"})
			continue
		}
		if orphan && o.Kind == object.KindDistribution {
			o.Metadata.Annotations = map[string]string{object.AnnOrphan: "true"}
		}
		var v *object.Version
		if v, err = d.node.Engine().Publish(o, true); err != nil {
			break
		}
		if err = d.unstage(o.Kind, o.Metadata.Name); err != nil {
			break
		}
		out = append(out, d.localChange(v))
	}
	return d.afterLocal(out, err)
}

// DeleteBy deletes every committed object the key deployed: on this node as
// one local generation, on another node as one request per object.
func (d *Daemon) DeleteBy(ctx context.Context, node, by string) ([]Change, error) {
	key, err := d.resolveKey(by)
	if err != nil {
		return nil, refuse(404, "no-target", "%w", err)
	}
	if node != "" {
		res, err := d.node.Peer().DeleteByOn(ctx, node, key)
		return peerChanges(res), err
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	var out []Change
	cur, _, _, err := d.current()
	if err != nil {
		return nil, err
	}
	for _, o := range cur {
		if o.Metadata.Annotations[object.AnnBy] == key {
			out = append(out, Change{Kind: o.Kind, Name: o.Metadata.Name, Outcome: store.OutcomeCommitted})
		}
	}
	gen, err := d.node.Engine().DeleteBy(key)
	if err != nil {
		return nil, refuse(statusOf(err), "conflict", "%w", err)
	}
	for i := range out {
		out[i].Generation = gen
	}
	if err := d.reconcile(); err != nil {
		return out, err
	}
	return out, nil
}

// SetEnabled stops or starts a Program by changing only spec.enabled.
func (d *Daemon) SetEnabled(ctx context.Context, node, name string, enabled bool) ([]Change, error) {
	if node != "" {
		on := d.node.Peer().StopOn
		if enabled {
			on = d.node.Peer().StartOn
		}
		res, err := on(ctx, node, name)
		if err == nil && res.Digest == "" {
			return []Change{{Kind: object.KindProgram, Name: name, Outcome: "unchanged"}}, nil
		}
		return peerChanges([]peerChange{res}), err
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	cur, _, _, err := d.current()
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(cur, func(o object.Object) bool { return o.Kind == object.KindProgram && o.Metadata.Name == name })
	if i < 0 {
		return nil, refuse(404, "no-target", "no Program called %q", name)
	}
	o := cur[i]
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(o.Spec, &spec); err != nil {
		return nil, err
	}
	was := true
	if raw := spec["enabled"]; raw != nil {
		_ = json.Unmarshal(raw, &was)
	}
	if was == enabled {
		return []Change{{Kind: o.Kind, Name: name, Outcome: "unchanged"}}, nil
	}
	spec["enabled"], _ = json.Marshal(enabled)
	if o.Spec, err = json.Marshal(spec); err != nil {
		return nil, err
	}
	if d.node.Mesh() == "" {
		if err := d.stage(o, false); err != nil {
			return nil, err
		}
		return d.afterLocal([]Change{{Kind: o.Kind, Name: name, Outcome: "staged"}}, nil)
	}
	v, err := d.node.Engine().Publish(o, false)
	if err != nil {
		return nil, refuse(statusOf(err), "conflict", "%w", err)
	}
	if err := d.unstage(o.Kind, o.Metadata.Name); err != nil {
		return nil, err
	}
	return d.afterLocal([]Change{d.localChange(v)}, nil)
}

// inviteLink picks the link an invitation names when the request gives none:
// the only link that is up and advertises an address. With none or several it
// refuses and names the links that are up, so the operator can choose.
func (d *Daemon) inviteLink() (string, error) {
	links := d.node.Links()
	ids := make([]string, 0, len(links))
	for id := range links {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var usable, up []string
	for _, id := range ids {
		self, ok := links[id].Up()
		if !ok {
			continue
		}
		up = append(up, id)
		if self.Address != "" {
			usable = append(usable, id)
		}
	}
	switch len(usable) {
	case 1:
		return usable[0], nil
	case 0:
		if len(up) == 0 {
			return "", errors.New("no link is up, so there is no address to invite through")
		}
		return "", fmt.Errorf("no link that is up advertises an address (up: %s)", strings.Join(up, ", "))
	}
	return "", fmt.Errorf("several links advertise an address (%s); name one in the link field", strings.Join(usable, ", "))
}
