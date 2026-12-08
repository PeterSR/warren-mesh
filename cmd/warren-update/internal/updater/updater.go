// Package updater is the update plugin, version 2: an ordinary
// program with a Service (`warren-update/2`) and a StoreAccess role with
// `apply: true`. It watches the Distributions and committed Programs in its
// store view, asks Warren which artifacts the node needs (POST
// /v1/store/apply answers with them), fetches each by sha256 from the
// update plugins of other members first and from https URLs under the local
// fetch policy second, uploads it through the store API (Warren verifies the
// hash and keeps only artifacts it wants), and calls apply again. It serves
// the artifacts of its own node to the other members' update plugins.
//
// The plugin decides nothing about eligibility or trust: Warren does, and
// verifies every byte it is given.
package updater

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/client"
	"github.com/warren-mesh/warren-mesh/sdk/go/fetch"
	"github.com/warren-mesh/warren-mesh/sdk/go/store"
)

// Protocol is the stream protocol between update plugins.
const Protocol = "warren-update/2"

// Config configures the plugin.
type Config struct {
	// ProgramDir is WARREN_PROGRAM_DIR: service.sock and store.sock.
	ProgramDir string
	// Policy is the local fetch policy for URLs.
	Policy fetch.Policy
	// Interval is the longest time between two passes (default 30 s).
	Interval time.Duration
	// PeerTimeout bounds one peer fetch (default 10 minutes).
	PeerTimeout time.Duration
	Log         *slog.Logger
}

// Plugin is a running update plugin.
type Plugin struct {
	cfg   Config
	svc   *client.Client
	store *store.Client
	log   *slog.Logger

	mu     sync.Mutex
	failed map[string]time.Time // artifact -> last failed fetch
}

// New connects to the program directory.
func New(cfg Config) (*Plugin, error) {
	svc, err := client.New(cfg.ProgramDir)
	if err != nil {
		return nil, err
	}
	if cfg.ProgramDir == "" {
		return nil, errors.New("updater: no program directory")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 30 * time.Second
	}
	if cfg.PeerTimeout <= 0 {
		cfg.PeerTimeout = 10 * time.Minute
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	st, err := store.New(cfg.ProgramDir)
	if err != nil {
		return nil, err
	}
	return &Plugin{cfg: cfg, svc: svc, store: st, log: cfg.Log, failed: map[string]time.Time{}}, nil
}

// Run serves and updates until ctx ends.
func (p *Plugin) Run(ctx context.Context) error {
	go func() {
		if err := p.svc.Present(ctx, []string{Protocol}); err != nil && ctx.Err() == nil {
			p.log.Error("presence", "err", err)
		}
	}()
	go func() {
		if err := p.svc.ListenFunc(ctx, func(from, protocol string) (int, string) {
			if protocol != Protocol {
				return 400, "this service speaks " + Protocol
			}
			return 0, ""
		}, p.serveStream); err != nil && ctx.Err() == nil {
			p.log.Error("listen", "err", err)
		}
	}()
	since := ""
	for ctx.Err() == nil {
		// A pass on every change of the view, and at least every
		// Interval: fetches that failed are retried, and artifacts can
		// appear at peers without anything changing here.
		view, version, err := p.watch(ctx, since)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			p.log.Debug("store watch", "err", err)
			sleep(ctx, time.Second)
			continue
		}
		since = version
		p.pass(ctx, view)
	}
	return ctx.Err()
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// watch waits for the view to change, for at most Interval, and returns
// it either way.
func (p *Plugin) watch(ctx context.Context, since string) ([]store.Entry, string, error) {
	wctx, cancel := context.WithTimeout(ctx, p.cfg.Interval)
	v, err := p.store.Watch(wctx, store.Filter{}, since)
	cancel()
	if err == nil && v.Reset {
		return v.Objects, v.Version, nil
	}
	if err != nil && ctx.Err() != nil {
		return nil, "", err
	}
	rctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if v, err = p.store.Objects(rctx, store.Filter{}, ""); err != nil {
		return nil, "", err
	}
	return v.Objects, v.Version, nil
}

// Want is an artifact Warren needs.
type Want = store.Want

// pass asks Warren to apply, gathers the artifacts the node needs (and
// those of committed Programs), fetches them, and asks again. One apply
// call reconciles every Distribution and answers with every artifact the
// node needs, so a pass makes one, not one per Distribution: any member can
// publish Distributions, and each call costs Warren a reconcile of all of
// them.
func (p *Plugin) pass(ctx context.Context, view []store.Entry) {
	wants := map[string]Want{}
	var dists []string
	apply := func() {
		// The first Distribution Warren still knows; a later one only when
		// an earlier one went meanwhile.
		for _, d := range dists {
			res, err := p.store.Apply(ctx, d)
			if err != nil {
				p.log.Debug("apply", "distribution", d, "err", err)
				if ctx.Err() != nil {
					return
				}
				continue
			}
			for _, w := range res.Artifacts {
				if _, err := store.ParseRef(w.SHA256); err == nil {
					wants[w.SHA256] = w
				}
			}
			return
		}
	}
	for _, o := range view {
		switch o.Object.Kind {
		case "Distribution":
			dists = append(dists, o.Digest)
		case "Program":
			var spec struct {
				Artifact string `json:"artifact"`
			}
			if json.Unmarshal(o.Object.Spec, &spec) != nil || spec.Artifact == "" {
				continue
			}
			h, err := store.ParseRef(spec.Artifact)
			if err != nil || p.has(ctx, h) {
				continue
			}
			if _, ok := wants[h]; !ok {
				wants[h] = Want{SHA256: h, Name: o.Object.Metadata.Name}
			}
		}
	}
	apply()
	fetched := false
	keys := make([]string, 0, len(wants))
	for h := range wants {
		keys = append(keys, h)
	}
	slices.Sort(keys)
	for _, h := range keys {
		p.mu.Lock()
		at, failed := p.failed[h]
		p.mu.Unlock()
		if failed && time.Since(at) < p.cfg.Interval {
			continue
		}
		if err := p.fetch(ctx, wants[h]); err != nil {
			p.log.Warn("fetch artifact", "sha256", h, "err", err)
			p.mu.Lock()
			p.failed[h] = time.Now()
			p.mu.Unlock()
			continue
		}
		p.mu.Lock()
		delete(p.failed, h)
		p.mu.Unlock()
		fetched = true
	}
	if fetched {
		apply()
	}
}

func (p *Plugin) has(ctx context.Context, h string) bool {
	ok, err := p.store.HasArtifact(ctx, h)
	return err == nil && ok
}

// fetch gets one artifact: from peers by hash, then from its URLs.
func (p *Plugin) fetch(ctx context.Context, w Want) error {
	var errs []error
	if err := p.fromPeers(ctx, w); err == nil {
		return nil
	} else {
		errs = append(errs, err)
	}
	for _, u := range w.URLs {
		err := p.cfg.Policy.Fetch(ctx, u, w.SHA256, func(r io.Reader) error { return p.upload(ctx, w.SHA256, r, -1) })
		if err == nil {
			p.log.Info("fetched artifact", "sha256", w.SHA256, "from", u)
			return nil
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// fromPeers asks each other member's update plugin in turn. A peer that
// serves bytes of another hash is skipped: Warren refuses the upload.
func (p *Plugin) fromPeers(ctx context.Context, w Want) error {
	self, err := p.svc.Self(ctx)
	if err != nil {
		return err
	}
	peers, _, err := p.svc.Find(ctx, client.Query{Protocol: Protocol})
	if err != nil {
		return err
	}
	var errs []error
	for _, s := range peers {
		if s.Node == self.Node || !s.Up {
			continue
		}
		err := p.fromPeer(ctx, s.Address, w.SHA256)
		if err == nil {
			p.log.Info("fetched artifact", "sha256", w.SHA256, "from", s.Address)
			return nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", s.Address, err))
	}
	if len(errs) == 0 {
		return errors.New("no peer serves artifacts")
	}
	return errors.Join(errs...)
}

func (p *Plugin) fromPeer(ctx context.Context, address, h string) error {
	ctx, cancel := context.WithTimeout(ctx, p.cfg.PeerTimeout)
	defer cancel()
	conn, err := p.svc.Dial(ctx, address, Protocol)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	req, _ := http.NewRequest("GET", "http://update/v2/artifacts/sha256:"+h, nil)
	if err := req.Write(conn); err != nil {
		return err
	}
	res, err := readResponse(conn, req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("peer answered %s", res.Status)
	}
	if res.ContentLength > store.MaxArtifactSize {
		return errors.New("peer offers more than the artifact limit")
	}
	hash := sha256.New()
	body := io.TeeReader(io.LimitReader(res.Body, store.MaxArtifactSize+1), hash)
	if err := p.upload(ctx, h, body, res.ContentLength); err != nil {
		return err
	}
	if got := hex.EncodeToString(hash.Sum(nil)); got != h {
		return fmt.Errorf("peer served %s for %s", got, h)
	}
	return nil
}

// maxResponseHeader bounds the status line and headers of another member's
// answer. net/http reads them without a limit, so a hostile member could
// otherwise make this plugin buffer headers until the fetch times out or
// memory runs out. A real answer has a few short headers.
const maxResponseHeader = 64 << 10

// readResponse reads the answer to req from r, the headers at most
// maxResponseHeader bytes; the body is limited by the caller.
func readResponse(r io.Reader, req *http.Request) (*http.Response, error) {
	limit := &headerLimit{r: r, left: maxResponseHeader}
	res, err := http.ReadResponse(bufio.NewReader(limit), req)
	if err != nil {
		return nil, err
	}
	limit.lifted = true
	return res, nil
}

type headerLimit struct {
	r      io.Reader
	left   int64
	lifted bool
}

func (h *headerLimit) Read(b []byte) (int, error) {
	if h.lifted {
		return h.r.Read(b)
	}
	if h.left <= 0 {
		return 0, errors.New("the answer's headers are over the limit")
	}
	n, err := h.r.Read(b[:min(int64(len(b)), h.left)])
	h.left -= int64(n)
	return n, err
}

// upload hands an artifact to Warren, which verifies it.
func (p *Plugin) upload(ctx context.Context, h string, r io.Reader, size int64) error {
	return p.store.PutArtifact(ctx, h, r, size)
}

// serveStream answers one warren-update/2 request on a stream from another
// member's update plugin: GET /v2/artifacts/sha256:<hex>.
func (p *Plugin) serveStream(s *client.Stream) {
	defer s.Close()
	_ = s.SetReadDeadline(time.Now().Add(30 * time.Second))
	br := bufio.NewReader(io.LimitReader(s, 64<<10))
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	_ = s.SetReadDeadline(time.Time{})
	reply := func(status int, code, detail string) {
		b, _ := json.Marshal(map[string]string{"error": code, "detail": detail})
		fmt.Fprintf(s, "HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nX-Warren-Error: %s\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s",
			status, http.StatusText(status), code, len(b), b)
	}
	ref, ok := strings.CutPrefix(req.URL.Path, "/v2/artifacts/")
	if req.Method != "GET" || !ok {
		reply(404, "unknown", "no such endpoint")
		return
	}
	h, err := store.ParseRef(ref)
	if err != nil {
		reply(400, "bad-request", err.Error())
		return
	}
	body, size, err := p.store.OpenArtifact(context.Background(), h)
	var answer *store.Error
	switch {
	case errors.As(err, &answer):
		reply(404, "no-target", "no such artifact here")
		return
	case err != nil:
		reply(503, "unavailable", "warren is not answering")
		return
	}
	defer body.Close()
	if size < 0 || size > store.MaxArtifactSize {
		reply(503, "unavailable", "artifact size unknown")
		return
	}
	fmt.Fprintf(s, "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: %s\r\nConnection: close\r\n\r\n", strconv.FormatInt(size, 10))
	_, _ = io.Copy(s, body)
}
