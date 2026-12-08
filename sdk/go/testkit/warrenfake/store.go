package warrenfake

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

// Limits of a Status PUT, the same as Warren's (internal/object, which this
// package cannot import; a test in the root module holds them together).
const (
	MaxPayload        = 256 << 10 // the request body
	MaxStatusName     = 128
	MaxNodeScopedName = 24 // the program in x.<program>.<name>
	MaxStatusState    = 64
	MaxStatusSince    = 64
	MaxStatusDetail   = 4096
)

var (
	statusNamePart = regexp.MustCompile(`^[a-z0-9-]{1,63}$`)
	base32ID       = regexp.MustCompile(`^[a-z2-7]{32}$`)
	digestRE       = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// ParseStatusName checks a name against Warren's Status grammar for a
// program's own: x.<program>.<name>[.<uid>], where <program> is a DNS label of
// at most 24 bytes, <name> is 1 to 63 of a-z, 0-9 and hyphen (no dots), and
// <uid>, if present, is 32 base32 characters. It returns the program. Warren's
// reserved prefixes (node, distribution, ...) are valid names there and
// refused to a program; here any prefix but x is an error.
func ParseStatusName(n string) (program string, err error) {
	if n == "" || len(n) > MaxStatusName {
		return "", fmt.Errorf("status name length %d", len(n))
	}
	parts := strings.Split(n, ".")
	if parts[0] != "x" || len(parts) < 3 || len(parts) > 4 {
		return "", fmt.Errorf("status name %q", n)
	}
	program = parts[1]
	if !dnsLabel(program) || len(program) > MaxNodeScopedName {
		return "", fmt.Errorf("status program %q", program)
	}
	if !statusNamePart.MatchString(parts[2]) {
		return "", fmt.Errorf("status name part %q", parts[2])
	}
	if len(parts) == 4 && !base32ID.MatchString(parts[3]) {
		return "", fmt.Errorf("status uid %q", parts[3])
	}
	return program, nil
}

func dnsLabel(s string) bool {
	if s == "" || len(s) > 63 || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	for _, c := range []byte(s) {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// checkStatusBody is Warren's check of a Status body: a state of 1 to 64
// bytes, a detail of at most 4096, a since of at most 64 and a subject that
// is a full object digest.
func checkStatusBody(body json.RawMessage) error {
	var b struct {
		State   string `json:"state"`
		Detail  string `json:"detail"`
		Since   string `json:"since"`
		Subject string `json:"subject"`
	}
	if err := json.Unmarshal(body, &b); err != nil {
		return err
	}
	switch {
	case b.State == "" || len(b.State) > MaxStatusState:
		return errors.New("status state")
	case len(b.Detail) > MaxStatusDetail || len(b.Since) > MaxStatusSince:
		return errors.New("status detail or since too long")
	case b.Subject != "" && !digestRE.MatchString(b.Subject):
		return errors.New("status subject")
	}
	return nil
}

// Operations of store.sock, for Refuse.
const (
	OpObjects = "objects" // GET /v1/store/objects
	OpWatch   = "watch"   // GET /v1/store/watch
	OpPut     = "put"     // PUT /v1/store/objects
	OpSelf    = "self"    // GET /v1/store/self
	OpDerive  = "derive"  // POST /v1/store/keys/derive
)

// StoreConfig is what the fake's store.sock says about the program behind it.
// A zero field takes its default.
//
// Where the fake is looser than Warren: a kind in a filter is checked by shape,
// not against Warren's list (a misspelt kind is an empty view here and 400
// there); a PUT is not checked for a duplicate or the quota; the stored object
// lacks the created time Warren adds; derive has no switch for 503
// not-available. The fake keeps a PUT's body as sent (compacted), as Warren
// does, so a plugin that compares what it published should still compare
// parsed values.
type StoreConfig struct {
	Mesh    string // the 32-character mesh id; default "abcdefghijklmnopqrstuvwxyz234567"
	Node    string // this node's key; default "ed25519:AAAA"
	Program string // the program behind the socket; default "example"
	// ReadKinds are the kinds the role may read; default just Status.
	ReadKinds []string
	// WatchWait is how long a watch with nothing new is held; default 25 s,
	// the real server's.
	WatchWait time.Duration
}

// Self is the answer of GET /v1/store/self.
type Self struct {
	Mesh    string `json:"mesh"`
	Node    string `json:"node"`
	Program string `json:"program"`
	State   string `json:"state"`
}

// Put is one PUT /v1/store/objects.
type Put struct {
	Name     string
	Body     json.RawMessage // the manifest's body
	Manifest json.RawMessage // the whole request body
	Rejected bool            // answered 400 or 403
}

type storeObj struct {
	kind, scope, name string
	entry             entry
}

type entry struct {
	Object json.RawMessage `json:"object"`
	Digest string          `json:"digest"`
	Signer string          `json:"signer"`
	Seq    uint64          `json:"seq"`
}

// store is the state behind store.sock.
type store struct {
	cfg StoreConfig

	mu       sync.Mutex
	withheld bool
	ln       net.Listener
	srv      *http.Server
	objs     map[string]*storeObj
	gen      uint64
	genCh    chan struct{} // closed and replaced when the view changes or a switch moves
	seq      uint64
	leaving  bool
	refused  map[string]bool
	keySeed  string
	selfOver *Self
	puts     []Put
	held     int
}

var (
	nameRe    = regexp.MustCompile(`^[a-z0-9.-]{1,128}$`)
	kindRe    = regexp.MustCompile(`^[A-Z][A-Za-z]{0,63}$`)
	purposeRe = regexp.MustCompile(`^[a-z][a-z0-9.-]{0,63}$`)
)

func newStore(cfg StoreConfig) *store {
	if cfg.Mesh == "" {
		cfg.Mesh = "abcdefghijklmnopqrstuvwxyz234567"
	}
	if cfg.Node == "" {
		cfg.Node = "ed25519:AAAA"
	}
	if cfg.Program == "" {
		cfg.Program = "example"
	}
	if len(cfg.ReadKinds) == 0 {
		cfg.ReadKinds = []string{"Status"}
	}
	if cfg.WatchWait == 0 {
		cfg.WatchWait = 25 * time.Second
	}
	return &store{cfg: cfg, objs: map[string]*storeObj{}, genCh: make(chan struct{}), refused: map[string]bool{}, keySeed: "seed-1"}
}

// bump marks the view or a switch changed and wakes every watch. The caller
// holds s.mu.
func (s *store) bump(view bool) {
	if view {
		s.gen++
	}
	close(s.genCh)
	s.genCh = make(chan struct{})
}

// serveStore (re)creates store.sock unless it is withheld.
func (f *Fake) serveStore() error {
	s := f.st
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.withheld || s.ln != nil || f.isClosed() {
		return nil
	}
	p := filepath.Join(f.dir, "store.sock")
	_ = os.Remove(p)
	ln, err := net.Listen("unix", p) // fsutil:ok a test fake that stands in for Warren
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: f.storeHandler()}
	s.ln, s.srv = ln, srv
	go func() { _ = srv.Serve(ln) }()
	return nil
}

// stopStore closes store.sock and every connection on it, and removes the
// socket file.
func (f *Fake) stopStore() {
	s := f.st
	s.mu.Lock()
	srv, ln := s.srv, s.ln
	s.ln, s.srv = nil, nil
	s.bump(false)
	s.mu.Unlock()
	if srv != nil {
		_ = srv.Close()
	}
	if ln != nil {
		// Close the listener here, not only through the server: if Serve has
		// not started yet it closes the listener later, and a unix listener
		// unlinks its path on close, which would remove a socket served anew.
		_ = ln.Close()
	}
	_ = os.Remove(filepath.Join(f.dir, "store.sock"))
}

// WithholdStore takes store.sock away (on) or brings it back (off). Taking it
// away closes the connections on it, as Warren stopping would; bringing it
// back serves a new socket with the same state.
func (f *Fake) WithholdStore(on bool) error {
	f.st.mu.Lock()
	f.st.withheld = on
	f.st.mu.Unlock()
	if on {
		f.stopStore()
		return nil
	}
	return f.serveStore()
}

// RestartStore closes store.sock and its connections and serves it again: a
// Warren restart, with the state kept.
func (f *Fake) RestartStore() error {
	f.stopStore()
	return f.serveStore()
}

// Refuse makes the named operations answer 403 refused (and ends the watches
// held open), as a role without the grant, a revoked role or a node that has
// left does. Refuse() with no operation lifts every refusal.
func (f *Fake) Refuse(ops ...string) {
	s := f.st
	s.mu.Lock()
	s.refused = map[string]bool{}
	for _, o := range ops {
		s.refused[o] = true
	}
	s.bump(false)
	s.mu.Unlock()
}

// SetLeaving puts the store in (or out of) the state of a node that has begun
// to leave: self says "leaving", every write is 403 refused, reads and key
// derivation keep answering.
func (f *Fake) SetLeaving(on bool) {
	s := f.st
	s.mu.Lock()
	s.leaving = on
	s.bump(false)
	s.mu.Unlock()
}

// SetSelf makes self answer v (an empty field keeps the configured value),
// until SetSelf is called with the zero value.
func (f *Fake) SetSelf(v Self) {
	s := f.st
	s.mu.Lock()
	if v == (Self{}) {
		s.selfOver = nil
	} else {
		s.selfOver = &v
	}
	s.mu.Unlock()
}

// SetKeySeed changes every key the derive endpoint answers, as another node
// key would.
func (f *Fake) SetKeySeed(seed string) {
	f.st.mu.Lock()
	f.st.keySeed = seed
	f.st.mu.Unlock()
}

// DerivedKey is what derive answers for a purpose now: 32 bytes of SHA-256
// over the seed, the mesh, the program and the purpose, base64url without
// padding. It is not Warren's HKDF; it has the same properties (stable, and
// different by seed, mesh, program and purpose).
func (f *Fake) DerivedKey(purpose string) string {
	s := f.st
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := sha256.Sum256([]byte(s.keySeed + "\x00" + s.cfg.Mesh + "\x00" + s.cfg.Program + "\x00" + purpose))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// AddObject puts an object into the view as signed by signer (as another
// member's Status), replacing the one of the same kind, scope and name. The
// manifest is anything that marshals to a warren/v1 object with metadata.name;
// metadata.scope may be empty. It returns the digest.
func (f *Fake) AddObject(signer string, manifest any) (string, error) {
	raw, err := json.Marshal(manifest)
	if err != nil {
		return "", err
	}
	return f.addRaw(signer, raw)
}

func (f *Fake) addRaw(signer string, raw []byte) (string, error) {
	var m struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Name  string `json:"name"`
			Scope string `json:"scope"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &m); err != nil || m.Kind == "" || m.Metadata.Name == "" {
		return "", errors.New("warrenfake: an object needs kind and metadata.name")
	}
	s := f.st
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	sum := sha256.Sum256(append([]byte(signer+"\x00"), raw...))
	d := "sha256:" + hex.EncodeToString(sum[:]) + fmt.Sprintf("-%d", s.seq)
	s.objs[m.Kind+"\x00"+m.Metadata.Scope+"\x00"+m.Metadata.Name] = &storeObj{kind: m.Kind, scope: m.Metadata.Scope, name: m.Metadata.Name,
		entry: entry{Object: raw, Digest: d, Signer: signer, Seq: s.seq}}
	s.bump(true)
	return d, nil
}

// RemoveObject takes an object out of the view (a member that left, an
// advert that lapsed).
func (f *Fake) RemoveObject(kind, scope, name string) {
	s := f.st
	s.mu.Lock()
	defer s.mu.Unlock()
	k := kind + "\x00" + scope + "\x00" + name
	if _, ok := s.objs[k]; ok {
		delete(s.objs, k)
		s.bump(true)
	}
}

// Puts is every PUT /v1/store/objects the fake has received, accepted or
// refused, oldest first.
func (f *Fake) Puts() []Put {
	f.st.mu.Lock()
	defer f.st.mu.Unlock()
	return slices.Clone(f.st.puts)
}

// SetWatchWait changes how long a watch with nothing new is held.
func (f *Fake) SetWatchWait(d time.Duration) {
	f.st.mu.Lock()
	f.st.cfg.WatchWait = d
	f.st.mu.Unlock()
}

// StorePath is the path of store.sock.
func (f *Fake) StorePath() string { return filepath.Join(f.dir, "store.sock") }

// HeldWatches is how many watches are held open now.
func (f *Fake) HeldWatches() int {
	f.st.mu.Lock()
	defer f.st.mu.Unlock()
	return f.st.held
}

// StoreNode is the node key the fake signs published Statuses with.
func (f *Fake) StoreNode() string { return f.st.cfg.Node }

func (s *store) refusedNow(op string, write bool) bool {
	return s.refused[op] || (write && s.leaving)
}

func (s *store) readable(kind string) bool { return slices.Contains(s.cfg.ReadKinds, kind) }

// filter is a parsed view request.
type filter struct {
	kind, scope string
	names       []string
	since       string
}

func parseFilter(q url.Values) (filter, string) {
	f := filter{kind: q.Get("kind"), scope: q.Get("scope"), since: q.Get("since")}
	if f.kind != "" && !kindRe.MatchString(f.kind) {
		return f, "unknown kind"
	}
	if len(f.since) > 64 {
		return f, "cursor over 64 bytes"
	}
	f.names = q["name"]
	if len(f.names) > 8 {
		return f, "more than 8 names"
	}
	for _, n := range f.names {
		if !nameRe.MatchString(n) {
			return f, "bad name " + n
		}
	}
	return f, ""
}

// token is the view's cursor: a hash of the filter (with the names sorted, so
// a cursor of one filter is not taken for another's) and of the digests of
// what the filter keeps, so a change outside the view leaves it unchanged.
func (f filter) token(view []entry) string {
	names := slices.Clone(f.names)
	slices.Sort(names)
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%s", f.kind, f.scope, strings.Join(names, ","))
	for _, e := range view {
		fmt.Fprintf(h, "\x00%s", e.Digest)
	}
	return "v" + hex.EncodeToString(h.Sum(nil)[:12])
}

// view is the objects the filter keeps, in a stable order. The caller holds s.mu.
func (s *store) view(f filter) []entry {
	var keys []string
	for k := range s.objs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := []entry{}
	for _, k := range keys {
		o := s.objs[k]
		switch {
		case !s.readable(o.kind),
			f.kind != "" && o.kind != f.kind,
			f.scope != "" && o.scope != f.scope,
			len(f.names) > 0 && !slices.Contains(f.names, o.name):
			continue
		}
		out = append(out, o.entry)
	}
	return out
}

// StorePatterns are the routes of store.sock the fake serves, as ServeMux
// patterns; everything else of the real API is 404 unknown.
var StorePatterns = []string{
	"GET /v1/store/objects",
	"PUT /v1/store/objects",
	"GET /v1/store/watch",
	"GET /v1/store/self",
	"POST /v1/store/keys/derive",
}

type storeMux struct{ *http.ServeMux }

// HandleFunc registers a pattern the fake documents as served.
func (m storeMux) HandleFunc(p string, h func(http.ResponseWriter, *http.Request)) {
	if p != "/" && !slices.Contains(StorePatterns, p) {
		panic("warrenfake: " + p + " is not in StorePatterns")
	}
	m.ServeMux.HandleFunc(p, h)
}

func (f *Fake) storeHandler() http.Handler {
	s := f.st
	mux := storeMux{http.NewServeMux()}
	list := func(op string, wait bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			// As Warren does, the filter is parsed (400) before the role is
			// looked at (403).
			flt, bad := parseFilter(r.URL.Query())
			if bad != "" {
				storeError(w, 400, "bad-request")
				return
			}
			s.mu.Lock()
			refused := s.refusedNow(op, false)
			s.mu.Unlock()
			if refused {
				storeError(w, 403, "refused")
				return
			}
			var deadline <-chan time.Time
			if wait {
				s.mu.Lock()
				s.held++
				s.mu.Unlock()
				defer func() {
					s.mu.Lock()
					s.held--
					s.mu.Unlock()
				}()
				s.mu.Lock()
				d := s.cfg.WatchWait
				s.mu.Unlock()
				t := time.NewTimer(d)
				defer t.Stop()
				deadline = t.C
			}
			for {
				s.mu.Lock()
				if s.refusedNow(op, false) {
					s.mu.Unlock()
					storeError(w, 403, "refused")
					return
				}
				objs := s.view(flt)
				tok := flt.token(objs)
				if !wait || flt.since != tok {
					resp := map[string]any{"version": tok, "reset": true, "objects": objs}
					if flt.since == tok {
						resp["reset"], resp["objects"] = false, []entry{}
					}
					s.mu.Unlock()
					writeJSON(w, resp)
					return
				}
				ch := s.genCh
				s.mu.Unlock()
				select {
				case <-ch:
				case <-deadline:
					writeJSON(w, map[string]any{"version": tok, "reset": false, "objects": []entry{}})
					return
				case <-r.Context().Done():
					return
				case <-f.ctx.Done():
					return
				}
			}
		}
	}
	mux.HandleFunc("GET /v1/store/objects", list(OpObjects, false))
	mux.HandleFunc("GET /v1/store/watch", list(OpWatch, true))
	mux.HandleFunc("PUT /v1/store/objects", f.putStatus)
	mux.HandleFunc("GET /v1/store/self", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.refusedNow(OpSelf, false) {
			storeError(w, 403, "refused")
			return
		}
		v := Self{Mesh: s.cfg.Mesh, Node: s.cfg.Node, Program: s.cfg.Program, State: "active"}
		if s.leaving {
			v.State = "leaving"
		}
		if o := s.selfOver; o != nil {
			if o.Mesh != "" {
				v.Mesh = o.Mesh
			}
			if o.Node != "" {
				v.Node = o.Node
			}
			if o.Program != "" {
				v.Program = o.Program
			}
			if o.State != "" {
				v.State = o.State
			}
		}
		writeJSON(w, v)
	})
	mux.HandleFunc("POST /v1/store/keys/derive", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Purpose string `json:"purpose"`
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil || !purposeRe.MatchString(body.Purpose) {
			storeError(w, 400, "bad-request") // checked before the grant, as Warren does
			return
		}
		s.mu.Lock()
		refused := s.refusedNow(OpDerive, false)
		s.mu.Unlock()
		if refused {
			storeError(w, 403, "refused")
			return
		}
		writeJSON(w, map[string]string{"purpose": body.Purpose, "key": f.DerivedKey(body.Purpose)})
	})
	// Children, secrets, artifacts and apply are not served by the fake.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { storeError(w, 404, "unknown") })
	return mux.ServeMux
}

func (f *Fake) putStatus(w http.ResponseWriter, r *http.Request) {
	s := f.st
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxPayload))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			storeError(w, 413, "too-large")
			return
		}
		storeError(w, 400, "bad-request")
		return
	}
	var m struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Metadata   struct {
			Name  string `json:"name"`
			Scope string `json:"scope"`
		} `json:"metadata"`
		Body json.RawMessage `json:"body"`
	}
	put := Put{Manifest: slices.Clone(raw)}
	// answer records the PUT and answers with an error.
	answer := func(code int, e string) {
		s.mu.Lock()
		put.Name, put.Body, put.Rejected = m.Metadata.Name, m.Body, true
		s.puts = append(s.puts, put)
		s.mu.Unlock()
		storeError(w, code, e)
	}
	// As Warren does, the manifest is checked first (400), then the role, the
	// scope and the program's namespace (403), then the body (400).
	if json.Unmarshal(raw, &m) != nil || m.APIVersion != "warren/v1" || m.Kind != "Status" || len(m.Body) == 0 {
		answer(400, "bad-request")
		return
	}
	program, err := ParseStatusName(m.Metadata.Name)
	if err != nil {
		answer(400, "bad-request")
		return
	}
	if m.Metadata.Scope == "" {
		m.Metadata.Scope = s.cfg.Node
	}
	s.mu.Lock()
	refused := s.refusedNow(OpPut, true)
	s.mu.Unlock()
	if refused || m.Metadata.Scope != s.cfg.Node || program != s.cfg.Program {
		answer(403, "refused")
		return
	}
	if checkStatusBody(m.Body) != nil {
		answer(400, "bad-request")
		return
	}
	// Warren signs it: the object in the view has this node's key as scope
	// and signer, and the annotation that says which program made it. The body
	// is kept as sent (compacted, its keys in the sender's order).
	signed, err := json.Marshal(storedStatus{
		APIVersion: m.APIVersion, Kind: m.Kind, Body: m.Body,
		Metadata: storedMeta{Name: m.Metadata.Name, Scope: s.cfg.Node, Annotations: map[string]string{"warren/by": "local:" + s.cfg.Program}},
	})
	if err != nil {
		answer(400, "bad-request")
		return
	}
	s.mu.Lock()
	put.Name, put.Body = m.Metadata.Name, m.Body
	s.puts = append(s.puts, put)
	s.mu.Unlock()
	digest, err := f.addRaw(s.cfg.Node, signed)
	if err != nil {
		storeError(w, 400, "bad-request")
		return
	}
	writeJSON(w, map[string]any{"kind": "Status", "name": m.Metadata.Name, "outcome": "committed", "digest": digest})
}

type storedMeta struct {
	Name        string            `json:"name"`
	Scope       string            `json:"scope"`
	Annotations map[string]string `json:"annotations"`
}

type storedStatus struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Metadata   storedMeta      `json:"metadata"`
	Body       json.RawMessage `json:"body"`
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func storeError(w http.ResponseWriter, code int, e string) {
	w.Header().Set("X-Warren-Error", e)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": e, "detail": ""})
}
