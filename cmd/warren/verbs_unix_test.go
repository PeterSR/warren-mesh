//go:build !windows

package main

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
)

// fakeNode is a control socket that answers from a table of objects and
// records what was posted.
type fakeNode struct {
	mu      sync.Mutex
	objects map[string][]string // kind to objects, as JSON
	applied []string
	refuse  int               // refuse this many applies
	digest  string            // the digest every object has
	extra   map[string]string // other paths, to their answers
	lists   int               // listings answered
	stable  int               // when not 0, listings after this many have another digest
}

func newFakeNode(t *testing.T) (*client, *fakeNode) {
	t.Helper()
	base := t.TempDir()
	dir := filepath.Join(base, "r")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{base, dir} {
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	sock := filepath.Join(dir, "control.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeNode{objects: map[string][]string{}, digest: "sha256:aaaaaaaaaaaaaaaa"}
	srv := &http.Server{Handler: http.HandlerFunc(f.serve)}
	go srv.Serve(ln) // testwait:ok closed by the cleanup below
	t.Cleanup(func() { _ = srv.Close() })
	return &client{sock: sock, out: outputOpts{mode: modeText}}, f
}

func (f *fakeNode) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.URL.Path {
	case "/v1/control/objects":
		var items []string
		f.lists++
		digest := f.digest
		if f.stable != 0 && f.lists > f.stable {
			digest = "sha256:bbbbbbbbbbbbbbbb"
		}
		kind, name := r.URL.Query().Get("kind"), r.URL.Query().Get("name")
		for k, objs := range f.objects {
			if kind != "" && k != kind {
				continue
			}
			for _, o := range objs {
				if name != "" && !strings.Contains(o, `"name":"`+name+`"`) {
					continue
				}
				items = append(items, `{"object":`+o+`,"digest":"`+digest+`","signer":"ed25519:abcdef0123456789","seq":4}`)
			}
		}
		_, _ = io.WriteString(w, `{"objects":[`+strings.Join(items, ",")+`]}`)
	case "/v1/control/members":
		_, _ = io.WriteString(w, `{"members":[{"name":"laptop","key":"ed25519:abcdef0123456789","active":true}]}`)
	case "/v1/control/status":
		_, _ = io.WriteString(w, `{"programs":[{"name":"web","state":"running","since":"2026-12-01T20:00:00Z","restarts":2,"enabled":true,"instances":[]}]}`)
	case "/v1/control/apply":
		body, _ := io.ReadAll(r.Body)
		if f.refuse > 0 {
			f.refuse--
			upgrade.WriteError(w, 400, "invalid", "spec.path must be absolute")
			return
		}
		f.applied = append(f.applied, string(body))
		_, _ = io.WriteString(w, `{"changes":[{"kind":"Program","name":"web","outcome":"committed","generation":5}]}`)
	default:
		if raw, ok := f.extra[r.URL.Path]; ok {
			_, _ = io.WriteString(w, raw)
			return
		}
		http.Error(w, "unexpected "+r.URL.Path, 500)
	}
}

func program(name string) string {
	return `{"apiVersion":"warren.dev/v1","kind":"Program","metadata":{"name":"` + name + `","created":"0"},"spec":{"path":"/bin/` + name + `","enabled":true}}`
}

func TestDescribe(t *testing.T) {
	c, f := newFakeNode(t)
	f.objects["Program"] = []string{program("web")}
	f.objects["Service"] = []string{`{"apiVersion":"warren.dev/v1","kind":"Service","metadata":{"name":"front"},"spec":{"program":"web"}}`}
	var out bytes.Buffer
	if err := runDescribe(c, &out, "prog", "web", ""); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Name:", "web", "Signer:", "laptop", "Path:", "/bin/web", "State:", "running", "Restarts:", "RELATED", "Service/front", "SPEC"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("describe lacks %q:\n%s", want, out.String())
		}
	}
	if err := runDescribe(c, io.Discard, "program", "nope", ""); err == nil || !strings.Contains(err.Error(), "no Program") {
		t.Errorf("a missing object: %v", err)
	}
	out.Reset()
	if err := runDescribe(c, &out, "member", "laptop", ""); err != nil || !strings.Contains(out.String(), "ed25519:abcdef") {
		t.Errorf("describe member: %v\n%s", err, out.String())
	}
	if err := runDescribe(c, io.Discard, "bogus", "x", ""); err == nil {
		t.Error("an unknown kind was described")
	}
}

// The terminal and the editor are stood in for.
func editEnv(t *testing.T, script string) string {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	t.Setenv("WARREN_EDITOR", script)
	old1, old2 := stdinIsTerminal, stdoutIsTerminal
	stdinIsTerminal, stdoutIsTerminal = func() bool { return true }, func() bool { return true }
	t.Cleanup(func() { stdinIsTerminal, stdoutIsTerminal = old1, old2 })
	return tmp
}

func assertNoTemp(t *testing.T, tmp string) {
	t.Helper()
	if ents, _ := os.ReadDir(tmp); len(ents) != 0 {
		t.Errorf("the edit left files behind: %v", ents)
	}
}

func TestEdit(t *testing.T) {
	c, f := newFakeNode(t)
	f.objects["Program"] = []string{program("web")}

	t.Run("unchanged is a no-op", func(t *testing.T) {
		tmp := editEnv(t, "true")
		var out bytes.Buffer
		if err := runEdit(c, &out, "program", "web", ""); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), "unchanged") || len(f.applied) != 0 {
			t.Errorf("out %q, applied %v", out.String(), f.applied)
		}
		assertNoTemp(t, tmp)
	})
	t.Run("a change is applied", func(t *testing.T) {
		tmp := editEnv(t, `sed -i 's#/bin/web#/bin/web2#'`)
		var out bytes.Buffer
		if err := runEdit(c, &out, "program", "web", ""); err != nil {
			t.Fatal(err)
		}
		if len(f.applied) != 1 || !strings.Contains(f.applied[0], "/bin/web2") || !strings.Contains(out.String(), "Program/web committed") {
			t.Errorf("out %q, applied %v", out.String(), f.applied)
		}
		assertNoTemp(t, tmp)
	})
	t.Run("a refusal opens the editor again with the reason on top", func(t *testing.T) {
		f.applied, f.refuse = nil, 1
		seen := filepath.Join(t.TempDir(), "seen")
		// The first run changes the text; the second must find the reason
		// as the first lines, records them and fixes the path.
		script := `if head -1 "$1" | grep -q '^# '; then head -3 "$1" > ` + seen + `; sed -i 's#/bin/bad#/bin/ok#' "$1"; else sed -i 's#/bin/web#/bin/bad#' "$1"; fi; true`
		tmp := editEnv(t, "sh -c '"+strings.ReplaceAll(script, "'", `'\''`)+"' sh")
		var out bytes.Buffer
		if err := runEdit(c, &out, "program", "web", ""); err != nil {
			t.Fatal(err)
		}
		got, _ := os.ReadFile(seen)
		if !strings.Contains(string(got), "refused") || !strings.Contains(string(got), "spec.path must be absolute") {
			t.Errorf("the reopened file began with %q", got)
		}
		if len(f.applied) != 1 || !strings.Contains(f.applied[0], "/bin/ok") || strings.Contains(f.applied[0], "# ") {
			t.Errorf("applied %v", f.applied)
		}
		assertNoTemp(t, tmp)
	})
	t.Run("leaving a refused text alone cancels", func(t *testing.T) {
		f.applied, f.refuse = nil, 1
		tmp := editEnv(t, `sed -i 's#/bin/web#/bin/bad#'`)
		// The second round leaves the file as it is.
		script := `if head -1 "$1" | grep -q '^# '; then true; else sed -i 's#/bin/web#/bin/bad#' "$1"; fi`
		t.Setenv("WARREN_EDITOR", "sh -c '"+strings.ReplaceAll(script, "'", `'\''`)+"' sh")
		err := runEdit(c, io.Discard, "program", "web", "")
		if err == nil || !strings.Contains(err.Error(), "not changed since the refusal") || len(f.applied) != 0 {
			t.Errorf("err %v, applied %v", err, f.applied)
		}
		assertNoTemp(t, tmp)
	})
	t.Run("an object changed meanwhile is not overwritten", func(t *testing.T) {
		f.applied = nil
		tmp := editEnv(t, `sed -i 's#/bin/web#/bin/x#'`)
		// The object has another digest from its second listing on: the one
		// after the editor closed.
		f.mu.Lock()
		f.lists, f.stable = 0, 1
		f.mu.Unlock()
		err := runEdit(c, io.Discard, "program", "web", "")
		if err == nil || !strings.Contains(err.Error(), "changed while it was open") || len(f.applied) != 0 {
			t.Errorf("err %v, applied %v", err, f.applied)
		}
		assertNoTemp(t, tmp)
		f.mu.Lock()
		f.stable = 0
		f.mu.Unlock()
	})
	t.Run("refused kinds and no terminal", func(t *testing.T) {
		editEnv(t, "true")
		for _, w := range []string{"peers", "status", "secret", "endorsement"} {
			if err := runEdit(c, io.Discard, w, "x", ""); err == nil {
				t.Errorf("edit %s was allowed", w)
			}
		}
		stdinIsTerminal = func() bool { return false }
		if err := runEdit(c, io.Discard, "program", "web", ""); err == nil || !strings.Contains(err.Error(), "terminal") {
			t.Errorf("no terminal: %v", err)
		}
	})
}

// A fake second runnable kind: a bare name found under both is refused with
// both spellings, one found under one acts on it, kind/name picks, and a
// name found nowhere is said so.
func TestRunnableResolution(t *testing.T) {
	c, f := newFakeNode(t)
	old := runnableOf
	runnableOf = func() map[string]object.Runnable {
		m := old()
		m["Distribution"] = object.Runnable{Field: "dist", Enable: "/v1/control/dist-enabled"}
		return m
	}
	t.Cleanup(func() { runnableOf = old })
	f.objects["Program"] = []string{program("web"), program("api")}
	f.objects["Distribution"] = []string{`{"kind":"Distribution","metadata":{"name":"web"}}`, `{"kind":"Distribution","metadata":{"name":"rel"}}`}

	r, name, err := resolveRunnable(c, "api", "", verbStop)
	if err != nil || name != "api" || r.Field != "program" || r.Enable != "/v1/control/enabled" {
		t.Errorf("api: %v %q %v", r, name, err)
	}
	if r, name, err = resolveRunnable(c, "rel", "", verbStop); err != nil || r.Field != "dist" || name != "rel" {
		t.Errorf("rel: %v %q %v", r, name, err)
	}
	if _, _, err = resolveRunnable(c, "web", "", verbStop); err == nil || !strings.Contains(err.Error(), "program/web") || !strings.Contains(err.Error(), "distribution/web") {
		t.Errorf("web is ambiguous: %v", err)
	}
	if r, name, err = resolveRunnable(c, "program/web", "", verbStart); err != nil || r.Field != "program" || name != "web" {
		t.Errorf("program/web: %v %q %v", r, name, err)
	}
	if r, name, err = resolveRunnable(c, "dist/web", "", verbStop); err != nil || r.Field != "dist" || name != "web" {
		t.Errorf("dist/web: %v %q %v", r, name, err)
	}
	// The fake kind has no logs: it is not looked for by logs, and refused by name.
	if _, _, err = resolveRunnable(c, "dist/web", "", verbLogs); err == nil || !strings.Contains(err.Error(), "does not support logs") {
		t.Errorf("logs of a kind without logs: %v", err)
	}
	if r, _, err = resolveRunnable(c, "web", "", verbLogs); err != nil || r.Field != "program" {
		t.Errorf("logs: only Program has them, so a bare name needs no look: %v %v", r, err)
	}
	if _, _, err = resolveRunnable(c, "ghost", "", verbStop); err == nil || !strings.Contains(err.Error(), "no runnable object") {
		t.Errorf("ghost: %v", err)
	}
	if _, _, err = resolveRunnable(c, "service/web", "", verbStop); err == nil || !strings.Contains(err.Error(), "does not support stop") {
		t.Errorf("a kind that does not run: %v", err)
	}
}

// A view is a resource with get and describe only: a fake one registered here
// is got and described, and every other verb is refused generically.
func TestViewResource(t *testing.T) {
	c, f := newFakeNode(t)
	f.extra = map[string]string{"/v1/control/fakes": `{"items":[{"name":"one","key":"k1","up":true,"labels":{"a":"b"}},{"name":"two","key":"k2","up":false}]}`}
	oldViews, oldRes := viewResources, views["fakes"]
	viewResources = append(slices.Clone(viewResources), resource{Name: "fakes", Singular: "fake", Plural: "fakes", Short: []string{"fk"},
		Verbs: []verb{verbGet, verbDescribe}, Endpoint: "/v1/control/fakes", ListKey: "items", NameKey: "name", View: "fakes"})
	views["fakes"] = func(viewArgs) outView {
		return outView{text: textOf(func(d *doc, r struct {
			Items []struct{ Name string } `json:"items"`
		}) {
			var rows [][]string
			for _, i := range r.Items {
				rows = append(rows, []string{i.Name})
			}
			d.table([]col{{"NAME", false}}, rows)
		})}
	}
	t.Cleanup(func() { viewResources = oldViews; delete(views, "fakes"); _ = oldRes })

	for _, w := range []string{"fakes", "fake", "fk", "FAKES"} {
		r, err := resourceFor(w, verbGet)
		if err != nil || !r.isView() {
			t.Errorf("get %s: %v", w, err)
		}
	}
	r, _, _ := resourceArgs([]string{"fk"}, verbGet)
	var out bytes.Buffer
	c.w = &out
	c.show(r.View, viewArgs{}, "GET", r.Endpoint, nil)
	if !strings.Contains(out.String(), "NAME") || !strings.Contains(out.String(), "two") {
		t.Errorf("get: %q", out.String())
	}
	out.Reset()
	if err := runDescribe(c, &out, "fake", "one", ""); err != nil || !strings.Contains(out.String(), "Up:") || !strings.Contains(out.String(), "a=b") {
		t.Errorf("describe: %v\n%s", err, out.String())
	}
	if err := runDescribe(c, io.Discard, "fake", "three", ""); err == nil {
		t.Error("described a fake that is not there")
	}
	// Everything else is refused, for this view and for the built in ones.
	for _, name := range []string{"fakes", "peers", "members"} {
		for _, v := range []verb{verbApply, verbEdit, verbDelete, verbLogs, verbStop, verbStart} {
			if _, err := resourceFor(name, v); err == nil || !strings.Contains(err.Error(), "does not support "+string(v)) {
				t.Errorf("%s %s: %v", v, name, err)
			}
		}
	}
	if err := runEdit(c, io.Discard, "fakes", "one", ""); err == nil || !strings.Contains(err.Error(), "fakes does not support edit") {
		t.Errorf("edit: %v", err)
	}
	if _, _, err := resolveRunnable(c, "fakes/one", "", verbStop); err == nil {
		t.Error("stopped a view")
	}
}

// Every endpoint a view declares is in the control API, and so is the
// resource table's description of itself.
func TestViewEndpointsAreInTheControlAPI(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "openapi", "control.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range viewResources {
		if !bytes.Contains(raw, []byte("  "+r.Endpoint+":")) {
			t.Errorf("view %s declares %s, which the control API does not have", r.Name, r.Endpoint)
		}
		if _, ok := views[r.View]; !ok {
			t.Errorf("view %s has no output view %q", r.Name, r.View)
		}
		if r.ListKey == "" || r.NameKey == "" || r.supports(verbEdit) || !r.supports(verbGet) || !r.supports(verbDescribe) {
			t.Errorf("view %s is declared wrong: %+v", r.Name, r)
		}
	}
}

func TestAPIResources(t *testing.T) {
	var out bytes.Buffer
	if err := runAPIResources(&out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"programs", "prog", "get,describe,delete,apply,edit,logs,stop,start", "peers", "view", "members", "secrets"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("api-resources lacks %q:\n%s", want, out.String())
		}
	}
	// Every kind has a resource, and no word names two resources.
	seen := map[string]string{}
	for _, r := range resources() {
		for _, w := range append([]string{strings.ToLower(r.Name), r.Singular, r.Plural}, r.Short...) {
			if prev, dup := seen[w]; dup && prev != r.Name {
				t.Errorf("%q names %s and %s", w, prev, r.Name)
			}
			seen[w] = r.Name
		}
	}
	for _, k := range object.Kinds() {
		if _, err := lookup(k); err != nil {
			t.Errorf("kind %s has no resource", k)
		}
	}
}

// Every runnable kind's declared endpoints are in the control API, and every
// runnable kind is a kind.
func TestRunnableEndpointsAreInTheControlAPI(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "openapi", "control.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for kind, r := range object.RunnableKinds() {
		if !object.Known(kind) {
			t.Errorf("%s is runnable and not a kind", kind)
		}
		if r.Field == "" {
			t.Errorf("%s declares no field", kind)
		}
		for _, p := range []string{r.Enable, r.LogsRemote} {
			if p != "" && !bytes.Contains(raw, []byte("  "+p+":")) {
				t.Errorf("%s declares %s, which the control API does not have", kind, p)
			}
		}
	}
}
