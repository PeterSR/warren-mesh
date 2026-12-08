package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/nodekey"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/internal/receive"
	"github.com/warren-mesh/warren-mesh/internal/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

type storeSocket struct {
	role receive.StoreRole
	stop context.CancelFunc
	ln   net.Listener
}

func (s storeSocket) close() {
	s.stop()
	_ = s.ln.Close()
}

func (d *Daemon) reconcileStores(want map[string]receive.StoreRole) error {
	for program, sock := range d.run.stores {
		if want[program] != sock.role {
			sock.close()
			delete(d.run.stores, program)
		}
	}
	var errs []error
	for program, role := range want {
		if _, ok := d.run.stores[program]; ok {
			continue
		}
		path := filepath.Join(d.programDir(program), "store.sock")
		ln, err := fsutil.ListenUnix(path)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		ctx, stop := context.WithCancel(d.ctx)
		d.run.stores[program] = storeSocket{role: role, stop: stop, ln: ln}
		if !d.spawn(func() { _ = serveHTTP(ctx, ln, d.tracked(d.storeMux(ctx, role))) }) {
			_ = ln.Close()
		}
	}
	return errors.Join(errs...)
}

type statusPut struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name  string `json:"name"`
		Scope string `json:"scope"`
	} `json:"metadata"`
	Body json.RawMessage `json:"body"`
}

func (s *statusPut) Validate() error {
	if s.Kind != object.KindStatus || s.APIVersion != object.GroupWarren {
		return errors.New("expected a warren/v1 Status")
	}
	if err := object.ValidName(object.KindStatus, s.Metadata.Name); err != nil {
		return err
	}
	if len(s.Body) == 0 {
		return errors.New("Status body is required")
	}
	return nil
}

type distributionApply struct {
	Distribution string `json:"distribution"`
}

func (a *distributionApply) Validate() error {
	if a.Distribution == "" {
		return errors.New("distribution is required")
	}
	return nil
}

type childPut struct {
	Spec json.RawMessage `json:"spec"`
}

func (c *childPut) Validate() error {
	if len(c.Spec) == 0 || !json.Valid(c.Spec) || c.Spec[0] != '{' {
		return errors.New("a Child spec must be a JSON object")
	}
	return nil
}

func (d *Daemon) storeMux(ctx context.Context, role receive.StoreRole) *upgrade.Mux {
	mux := upgrade.NewMux()
	mux.HandleFunc("GET /v1/store/objects", func(w http.ResponseWriter, r *http.Request) {
		d.storeView(ctx, w, r, role, false)
	})
	mux.HandleFunc("GET /v1/store/watch", func(w http.ResponseWriter, r *http.Request) {
		d.storeView(ctx, w, r, role, true)
	})
	mux.HandleFunc("GET /v1/store/self", func(w http.ResponseWriter, r *http.Request) {
		self, err := d.node.Engine().StoreSelf(role)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		upgrade.WriteJSON(w, 200, self)
	})
	mux.HandleFunc("POST /v1/store/keys/derive", func(w http.ResponseWriter, r *http.Request) {
		d.storeDerive(w, r, role)
	})
	mux.HandleFunc("PUT /v1/store/objects", func(w http.ResponseWriter, r *http.Request) {
		var req statusPut
		if err := upgrade.ReadJSONLenient(r, object.MaxPayload, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		if req.Metadata.Scope == "" {
			req.Metadata.Scope = d.node.Self()
		}
		o := object.Object{APIVersion: req.APIVersion, Kind: req.Kind, Body: req.Body,
			Metadata: object.Metadata{Name: req.Metadata.Name, Scope: req.Metadata.Scope}}
		v, err := d.node.Engine().StorePublish(role, o, false)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		upgrade.WriteJSON(w, 200, d.localChange(v))
	})
	mux.HandleFunc("POST /v1/store/apply", func(w http.ResponseWriter, r *http.Request) {
		var req distributionApply
		if err := upgrade.ReadJSONLenient(r, 64<<10, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		// The check and the apply are not one step: a departure that lands
		// between them lets this one call through, which is harmless (signing
		// is refused while departing), as with a revocation in that window.
		if err := d.node.Engine().StoreCanApply(role, receive.StoreWrite); err != nil {
			writeStoreError(w, err)
			return
		}
		res, err := d.storeApply(req.Distribution)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		upgrade.WriteJSON(w, 200, res)
	})
	mux.HandleFunc("GET /v1/store/artifacts/{sha256}", func(w http.ResponseWriter, r *http.Request) {
		d.serveArtifact(w, r, role)
	})
	mux.HandleFunc("PUT /v1/store/artifacts/{sha256}", func(w http.ResponseWriter, r *http.Request) {
		d.putArtifact(w, r, role)
	})
	mux.HandleFunc("PUT /v1/store/children/{name}", func(w http.ResponseWriter, r *http.Request) {
		d.storeChild(w, r, role, false)
	})
	mux.HandleFunc("DELETE /v1/store/children/{name}", func(w http.ResponseWriter, r *http.Request) {
		d.storeChild(w, r, role, true)
	})
	mux.HandleFunc("PUT /v1/store/secrets/{name}", func(w http.ResponseWriter, r *http.Request) {
		d.storeSecretPut(w, r, role)
	})
	mux.HandleFunc("GET /v1/store/secrets/{name}", func(w http.ResponseWriter, r *http.Request) {
		d.storeSecretGet(w, r, role)
	})
	mux.HandleFunc("DELETE /v1/store/secrets/{name}", func(w http.ResponseWriter, r *http.Request) {
		d.storeSecretDelete(w, r, role)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		upgrade.WriteError(w, 404, "unknown", "no such endpoint")
	})
	return mux
}

type deriveRequest struct {
	Purpose string `json:"purpose"`
}

func (q *deriveRequest) Validate() error { return nodekey.ValidPurpose(q.Purpose) }

// storeDerive answers a key for the program behind the socket. The key is
// zeroed once encoded; the encoded copies cannot be, and nothing is logged.
func (d *Daemon) storeDerive(w http.ResponseWriter, r *http.Request, role receive.StoreRole) {
	var req deriveRequest
	if err := upgrade.ReadJSONLenient(r, 4<<10, &req); err != nil {
		upgrade.WriteBodyError(w, err)
		return
	}
	key, err := d.node.Engine().StoreDerive(role, req.Purpose)
	defer clear(key)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	upgrade.WriteJSON(w, 200, map[string]string{"purpose": req.Purpose, "key": base64.RawURLEncoding.EncodeToString(key)})
}

// maxViewNames bounds the repeated name parameter of the store view.
const maxViewNames = 8

// validViewName holds a name to the characters every object name grammar
// uses (DNS labels, Status names with dots, base32 ids), so a name cannot
// carry bytes that blur the cursor's framing, such as a NUL.
func validViewName(n string) bool {
	if n == "" || len(n) > object.MaxStatusName {
		return false
	}
	for i := 0; i < len(n); i++ {
		c := n[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '.' && c != '-' {
			return false
		}
	}
	return true
}

// viewNames reads the repeated name parameter: sorted, without duplicates.
func viewNames(q url.Values) ([]string, bool) {
	names := slices.Clone(q["name"])
	if len(names) > maxViewNames {
		return nil, false
	}
	for _, n := range names {
		if !validViewName(n) {
			return nil, false
		}
	}
	slices.Sort(names)
	return slices.Compact(names), true
}

func (d *Daemon) storeView(ctx context.Context, w http.ResponseWriter, r *http.Request, role receive.StoreRole, watch bool) {
	q := r.URL.Query()
	kind, scope, since := q.Get("kind"), q.Get("scope"), q.Get("since")
	names, namesOK := viewNames(q)
	if (kind != "" && !object.Known(kind)) || (scope != "" && object.CanonicalKey(scope) != nil) || len(since) > 64 || !namesOK {
		upgrade.WriteError(w, 400, "bad-request", "invalid kind, scope, name or cursor")
		return
	}
	wait := time.NewTimer(25 * time.Second)
	defer wait.Stop()
	for {
		items, changed, err := d.node.Engine().StoreView(role, kind, scope, names)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		h := sha256.New()
		h.Write([]byte(role.UID + "\n" + kind + "\n" + scope + "\n"))
		for _, n := range names {
			h.Write([]byte(n + "\x00"))
		}
		for _, v := range items {
			h.Write(v.Digest[:])
		}
		version := hex.EncodeToString(h.Sum(nil))
		if version != since {
			out := make([]ObjectView, 0, len(items))
			for _, v := range items {
				out = append(out, ObjectView{Object: v.Object, Digest: v.Digest.String(), Signer: v.Signer, Seq: v.Seq})
			}
			upgrade.WriteJSON(w, 200, map[string]any{"version": version, "reset": true, "objects": out})
			return
		}
		if !watch {
			upgrade.WriteJSON(w, 200, map[string]any{"version": version, "reset": false, "objects": []ObjectView{}})
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-r.Context().Done():
			return
		case <-wait.C:
			watch = false // recheck authorization before answering
		case <-changed:
		}
	}
}

func (d *Daemon) storeChild(w http.ResponseWriter, r *http.Request, role receive.StoreRole, deleted bool) {
	name := r.PathValue("name")
	if err := object.ValidName(object.KindChild, name); err != nil {
		writeStoreError(w, err)
		return
	}
	o := object.Object{Kind: object.KindChild, APIVersion: object.GroupWarren, Metadata: object.Metadata{Name: name, Scope: d.node.Self()}}
	if !deleted {
		var req childPut
		if err := upgrade.ReadJSONLenient(r, object.MaxPayload, &req); err != nil {
			upgrade.WriteBodyError(w, err)
			return
		}
		o.Spec = req.Spec
		if err := d.checkObject(o); err != nil {
			writeStoreError(w, err)
			return
		}
		if _, err := d.childSpec(o); err != nil {
			fail(w, 400, "bad-request", err)
			return
		}
	}
	d.changeMu.Lock()
	defer d.changeMu.Unlock()
	v, err := d.node.Engine().StorePublish(role, o, deleted)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	changes, err := d.afterLocal([]Change{d.localChange(v)}, nil)
	if err != nil {
		fail(w, 500, "reconcile", err)
		return
	}
	upgrade.WriteJSON(w, 200, changes[0])
}

func writeStoreError(w http.ResponseWriter, err error) {
	var ce *changeError
	switch {
	case errors.As(err, &ce):
		fail(w, ce.status, ce.code, ce.err)
	case errors.Is(err, receive.ErrStoreAccess):
		fail(w, 403, "refused", err)
	case errors.Is(err, receive.ErrNoKey):
		fail(w, 503, "not-available", err)
	case errors.Is(err, store.ErrNotFound):
		fail(w, 404, "no-target", err)
	case errors.Is(err, object.ErrInvalid), errors.Is(err, object.ErrUnknownField):
		fail(w, 400, "bad-request", err)
	default:
		fail(w, statusOf(err), "conflict", err)
	}
}
