package warrenfake_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/store"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/warrenfake"
)

func newFake(t *testing.T, cfg warrenfake.StoreConfig) (*warrenfake.Fake, *store.Client) {
	t.Helper()
	dir, err := os.MkdirTemp("", "wf") // a short path: a Unix socket lives in it
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	f, err := warrenfake.NewWith(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	c := store.NewSocket(filepath.Join(dir, "store.sock"))
	t.Cleanup(c.Close)
	return f, c
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), testwait.Timeout())
	t.Cleanup(cancel)
	return c
}

func status(name, scope, state string) map[string]any {
	md := map[string]any{"name": name}
	if scope != "" {
		md["scope"] = scope
	}
	return map[string]any{"apiVersion": "warren/v1", "kind": "Status", "metadata": md, "body": map[string]any{"state": state}}
}

func wantCode(t *testing.T, err error, status int, code string) {
	t.Helper()
	var e *store.Error
	if err == nil || !asStoreError(err, &e) || e.Status != status || e.Code != code {
		t.Fatalf("got %v, want %d %s", err, status, code)
	}
}

func asStoreError(err error, out **store.Error) bool {
	e, ok := err.(*store.Error)
	*out = e
	return ok
}

// TestRoutesMatchTheOpenAPI holds the fake to docs/openapi/store.yaml: the
// routes it serves are documented, and its answers fit the documented schemas.
func TestRoutesMatchTheOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "store.yaml")
	var skip []string
	for _, op := range doc.Ops() {
		if !slices.Contains(warrenfake.StorePatterns, op.Key()) {
			skip = append(skip, op.Key())
		}
	}
	openapitest.CheckRoutes(t, doc, warrenfake.StorePatterns, skip...)

	f, c := newFake(t, warrenfake.StoreConfig{})
	if _, err := f.AddObject("ed25519:other", status("x.other.advert", "ed25519:other", "ready")); err != nil {
		t.Fatal(err)
	}
	hc := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", f.StorePath())
	}}}
	get := func(path string, schema string) {
		t.Helper()
		res, err := hc.Get("http://warren" + path)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var v any
		if err := json.NewDecoder(res.Body).Decode(&v); err != nil {
			t.Fatal(err)
		}
		if err := doc.Validate(doc.Schema(schema), v); err != nil {
			t.Errorf("%s does not fit %s: %v", path, schema, err)
		}
	}
	get("/v1/store/objects?kind=Status", "View")
	get("/v1/store/self", "Self")
	get("/v1/store/nothing", "Error")
	_ = c
	// The error answer of a refusal.
	f.Refuse(warrenfake.OpObjects)
	res, err := hc.Get("http://warren/v1/store/objects")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 403 || res.Header.Get("X-Warren-Error") != "refused" {
		t.Errorf("refusal: %d %q", res.StatusCode, res.Header.Get("X-Warren-Error"))
	}
}

func TestViewAndNameFilter(t *testing.T) {
	f, c := newFake(t, warrenfake.StoreConfig{})
	for _, n := range []string{"x.a.one", "x.a.two", "x.a.three"} {
		if _, err := f.AddObject("ed25519:m", status(n, "ed25519:m", "ready")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.AddObject("ed25519:m", map[string]any{"apiVersion": "warren/v1", "kind": "Program", "metadata": map[string]any{"name": "p"}, "spec": map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	v, err := c.Objects(ctx(t), store.Filter{}, "")
	if err != nil || !v.Reset || len(v.Objects) != 3 {
		t.Fatalf("view: %+v %v (a kind the role cannot read must not show)", v, err)
	}
	v2, err := c.Objects(ctx(t), store.Filter{Names: []string{"x.a.two", "x.a.three", "x.a.nope"}}, "")
	if err != nil || len(v2.Objects) != 2 {
		t.Fatalf("name filter: %+v %v", v2, err)
	}
	// The cursor of one filter is not taken for another's.
	other, err := c.Objects(ctx(t), store.Filter{Names: []string{"x.a.one"}}, v2.Version)
	if err != nil || !other.Reset || len(other.Objects) != 1 {
		t.Fatalf("a cursor of another filter: %+v %v", other, err)
	}
	same, err := c.Objects(ctx(t), store.Filter{Names: []string{"x.a.three", "x.a.two", "x.a.nope"}}, v2.Version)
	if err != nil || same.Reset || len(same.Objects) != 0 {
		t.Fatalf("the same filter in another order and the current cursor: %+v %v", same, err)
	}
	for _, bad := range []store.Filter{
		{Names: []string{"Upper"}}, {Names: []string{""}}, {Kind: "no kind"},
		{Names: []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}},
	} {
		if _, err := c.Objects(ctx(t), bad, ""); err == nil {
			t.Errorf("filter %+v was accepted", bad)
		} else {
			wantCode(t, err, 400, "bad-request")
		}
	}
}

func TestWatch(t *testing.T) {
	f, c := newFake(t, warrenfake.StoreConfig{WatchWait: 200 * time.Millisecond})
	flt := store.Filter{Names: []string{"x.a.one"}}
	v, err := c.Objects(ctx(t), flt, "")
	if err != nil {
		t.Fatal(err)
	}
	// A change outside the filter leaves the cursor unchanged: the watch is
	// held until its wait ends, and answers with no change.
	if _, err := f.AddObject("ed25519:m", status("x.a.two", "ed25519:m", "ready")); err != nil {
		t.Fatal(err)
	}
	w, err := c.Watch(ctx(t), flt, v.Version)
	if err != nil || w.Reset || len(w.Objects) != 0 || w.Version != v.Version {
		t.Fatalf("a change outside the view: %+v %v", w, err)
	}
	// A change inside it ends a held watch with a reset view.
	type res struct {
		v   store.View
		err error
	}
	got := make(chan res, 1)
	long, cancel := context.WithCancel(ctx(t))
	defer cancel()
	f.SetWatchWait(time.Hour)
	go func() {
		w, err := c.Watch(long, flt, v.Version)
		got <- res{w, err}
	}()
	testwait.For(t, "the watch to be held", func() bool { return f.HeldWatches() == 1 })
	if _, err := f.AddObject("ed25519:m", status("x.a.one", "ed25519:m", "ready")); err != nil {
		t.Fatal(err)
	}
	r, _ := testwait.Recv(t, got, "the woken watch")
	if r.err != nil || !r.v.Reset || len(r.v.Objects) != 1 || r.v.Version == v.Version {
		t.Fatalf("woken watch: %+v %v", r.v, r.err)
	}
	// Refusing the watch answers a held one with 403.
	go func() {
		w, err := c.Watch(long, flt, r.v.Version)
		got <- res{w, err}
	}()
	testwait.For(t, "the watch to be held", func() bool { return f.HeldWatches() == 1 })
	f.Refuse(warrenfake.OpWatch)
	r, _ = testwait.Recv(t, got, "the refused watch")
	wantCode(t, r.err, 403, "refused")
}

func TestPublishStatus(t *testing.T) {
	f, c := newFake(t, warrenfake.StoreConfig{})
	ch, err := c.PutStatus(ctx(t), "x.wireguard-netstack.endpoint", map[string]any{"state": "ready", "detail": "{}"})
	if err != nil || ch.Kind != "Status" || ch.Outcome != "committed" {
		t.Fatalf("put: %+v %v", ch, err)
	}
	v, err := c.Objects(ctx(t), store.Filter{Kind: "Status", Scope: f.StoreNode()}, "")
	if err != nil || len(v.Objects) != 1 || v.Objects[0].Signer != f.StoreNode() || v.Objects[0].Object.Metadata.Scope != f.StoreNode() {
		t.Fatalf("view after put: %+v %v", v, err)
	}
	// Outside the program's namespace, and a scope that is not this node's.
	_, err = c.PutStatus(ctx(t), "x.other.endpoint", map[string]any{"state": "ready"})
	wantCode(t, err, 403, "refused")
	if _, err := c.PutStatus(ctx(t), "endpoint", map[string]any{"state": "ready"}); err == nil {
		t.Error("a name outside x.<program>. was accepted")
	}
	_, err = c.PutStatus(ctx(t), "x.wireguard-netstack.endpoint", map[string]any{"detail": "no state"})
	wantCode(t, err, 400, "bad-request")
	puts := f.Puts()
	if len(puts) != 4 || puts[0].Rejected || !puts[1].Rejected {
		t.Errorf("recorded PUTs: %+v", puts)
	}
}

func TestDeriveAndSelf(t *testing.T) {
	f, c := newFake(t, warrenfake.StoreConfig{})
	k1, err := c.DeriveKey(ctx(t), "wireguard")
	if err != nil || len(k1) != 32 {
		t.Fatalf("derive: %v %d", err, len(k1))
	}
	k2, _ := c.DeriveKey(ctx(t), "wireguard")
	k3, _ := c.DeriveKey(ctx(t), "other")
	if string(k1) != string(k2) || string(k1) == string(k3) {
		t.Error("a key is stable per purpose and differs between purposes")
	}
	f.SetKeySeed("another node key")
	k4, _ := c.DeriveKey(ctx(t), "wireguard")
	if string(k1) == string(k4) {
		t.Error("another seed gave the same key")
	}
	// A bad purpose is 400 even where the grant is refused.
	f.Refuse(warrenfake.OpDerive)
	_, err = c.DeriveKey(ctx(t), "Bad Purpose")
	wantCode(t, err, 400, "bad-request")
	_, err = c.DeriveKey(ctx(t), "wireguard")
	wantCode(t, err, 403, "refused")

	f.Refuse()
	s, err := c.Self(ctx(t))
	if err != nil || s.State != "active" || s.Program != "wireguard-netstack" || len(s.Mesh) != 32 {
		t.Fatalf("self: %+v %v", s, err)
	}
	f.Refuse(warrenfake.OpSelf)
	_, err = c.Self(ctx(t))
	wantCode(t, err, 403, "refused")
}

func TestLeavingRefusesWritesOnly(t *testing.T) {
	f, c := newFake(t, warrenfake.StoreConfig{})
	if _, err := f.AddObject("ed25519:m", status("x.a.one", "ed25519:m", "ready")); err != nil {
		t.Fatal(err)
	}
	f.SetLeaving(true)
	s, err := c.Self(ctx(t))
	if err != nil || s.State != "leaving" {
		t.Fatalf("self while leaving: %+v %v", s, err)
	}
	if v, err := c.Objects(ctx(t), store.Filter{}, ""); err != nil || len(v.Objects) != 1 {
		t.Fatalf("reads keep answering: %+v %v", v, err)
	}
	if _, err := c.DeriveKey(ctx(t), "wireguard"); err != nil {
		t.Fatalf("derive while leaving: %v", err)
	}
	_, err = c.PutStatus(ctx(t), "x.wireguard-netstack.endpoint", map[string]any{"state": "ready"})
	wantCode(t, err, 403, "refused")
	if p := f.Puts(); len(p) != 1 || !p[0].Rejected {
		t.Errorf("the refused PUT is recorded: %+v", p)
	}
	f.SetLeaving(false)
	if _, err := c.PutStatus(ctx(t), "x.wireguard-netstack.endpoint", map[string]any{"state": "ready"}); err != nil {
		t.Fatal(err)
	}
}

func TestWithholdAndRestart(t *testing.T) {
	f, c := newFake(t, warrenfake.StoreConfig{})
	if _, err := f.AddObject("ed25519:m", status("x.a.one", "ed25519:m", "ready")); err != nil {
		t.Fatal(err)
	}
	if err := f.WithholdStore(true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.StorePath()); err == nil {
		t.Fatal("store.sock exists while withheld")
	}
	if _, err := c.Self(ctx(t)); err == nil {
		t.Fatal("a withheld socket answered")
	}
	if err := f.WithholdStore(false); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Objects(ctx(t), store.Filter{}, ""); err != nil || len(v.Objects) != 1 {
		t.Fatalf("after return: %+v %v", v, err)
	}
	// A held watch ends when the socket is restarted (a raw connection, as
	// the client would reconnect and watch again).
	v, _ := c.Objects(ctx(t), store.Filter{}, "")
	raw, err := net.Dial("unix", f.StorePath())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := fmt.Fprintf(raw, "GET /v1/store/watch?since=%s HTTP/1.1\r\nHost: warren\r\n\r\n", v.Version); err != nil {
		t.Fatal(err)
	}
	testwait.For(t, "the watch to be held", func() bool { return f.HeldWatches() == 1 })
	if err := f.RestartStore(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.Discard, raw)
		done <- err
	}()
	testwait.Recv(t, done, "the held connection to be closed")
	testwait.For(t, "the held watch to end", func() bool { return f.HeldWatches() == 0 })
	if _, err := c.Self(ctx(t)); err != nil {
		t.Fatalf("after restart: %v", err)
	}
}

func TestRefuseAllAndLift(t *testing.T) {
	f, c := newFake(t, warrenfake.StoreConfig{})
	f.Refuse(warrenfake.OpObjects, warrenfake.OpWatch, warrenfake.OpPut, warrenfake.OpSelf, warrenfake.OpDerive)
	_, e1 := c.Objects(ctx(t), store.Filter{}, "")
	_, e2 := c.Self(ctx(t))
	_, e3 := c.DeriveKey(ctx(t), "wireguard")
	for _, e := range []error{e1, e2, e3} {
		wantCode(t, e, 403, "refused")
	}
	f.Refuse()
	if _, err := c.Self(ctx(t)); err != nil {
		t.Fatal(err)
	}
}
