//go:build !windows

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/lib/upgrade"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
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
	answer  string            // when set, what an apply answers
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
		if f.answer != "" {
			_, _ = io.WriteString(w, f.answer)
			return
		}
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

// The terminal and the editor are stood in for. The editor is a shell
// snippet that gets the file as $1.
func editEnv(t *testing.T, snippet string) string {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	t.Setenv("WARREN_EDITOR", "sh -c '"+strings.ReplaceAll(snippet, "'", `'\''`)+"' sh")
	t.Setenv("WARREN_TEST_PID", fmt.Sprint(os.Getpid()))
	old1, old2 := stdinIsTerminal, stdoutIsTerminal
	stdinIsTerminal, stdoutIsTerminal = func() bool { return true }, func() bool { return true }
	t.Cleanup(func() { stdinIsTerminal, stdoutIsTerminal = old1, old2 })
	return tmp
}

// twoRounds is an editor that does first the first time and second when the
// file opens with a refusal's comment.
func twoRounds(first, second string) string {
	return `if head -1 "$1" | grep -q '^# '; then ` + second + `; else ` + first + `; fi`
}

func assertNoTemp(t *testing.T, tmp string) {
	t.Helper()
	if ents, _ := os.ReadDir(tmp); len(ents) != 0 {
		t.Errorf("the edit left files behind: %v", ents)
	}
}

// keptText is the text the edit kept: one file in one directory.
func keptText(t *testing.T, tmp string) string {
	t.Helper()
	ents, _ := os.ReadDir(tmp)
	if len(ents) != 1 {
		t.Fatalf("want one kept directory, found %v", ents)
	}
	files, _ := os.ReadDir(filepath.Join(tmp, ents[0].Name()))
	if len(files) != 1 {
		t.Fatalf("want one kept file, found %v", files)
	}
	b, err := os.ReadFile(filepath.Join(tmp, ents[0].Name(), files[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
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
	t.Run("a change is applied and the file is private", func(t *testing.T) {
		modes := filepath.Join(t.TempDir(), "modes")
		tmp := editEnv(t, `ls -l "$1" | cut -c1-10 > `+modes+`; ls -ld "$(dirname "$1")" | cut -c1-10 >> `+modes+`; sed -i 's#/bin/web#/bin/web2#' "$1"`)
		var out bytes.Buffer
		if err := runEdit(c, &out, "program", "web", ""); err != nil {
			t.Fatal(err)
		}
		if len(f.applied) != 1 || !strings.Contains(f.applied[0], "/bin/web2") || !strings.Contains(out.String(), "Program/web committed") {
			t.Errorf("out %q, applied %v", out.String(), f.applied)
		}
		if got, _ := os.ReadFile(modes); string(got) != "-rw-------\ndrwx------\n" {
			t.Errorf("the file and its directory are %q", got)
		}
		assertNoTemp(t, tmp)
	})
	t.Run("a refusal opens the editor again with the reason on top", func(t *testing.T) {
		f.applied, f.refuse = nil, 1
		seen := filepath.Join(t.TempDir(), "seen")
		tmp := editEnv(t, twoRounds(`sed -i 's#/bin/web#/bin/bad#' "$1"`, `head -3 "$1" > `+seen+`; sed -i 's#/bin/bad#/bin/ok#' "$1"`))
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
	t.Run("leaving a refused text alone cancels and keeps it", func(t *testing.T) {
		f.applied, f.refuse = nil, 1
		tmp := editEnv(t, twoRounds(`sed -i 's#/bin/web#/bin/bad#' "$1"`, "true"))
		err := runEdit(c, io.Discard, "program", "web", "")
		if err == nil || !strings.Contains(err.Error(), "not changed since the refusal") || len(f.applied) != 0 {
			t.Errorf("err %v, applied %v", err, f.applied)
		}
		if got := keptText(t, tmp); !strings.Contains(got, "/bin/bad") {
			t.Errorf("kept %q", got)
		}
	})
	t.Run("an object changed meanwhile is not overwritten and the text is kept", func(t *testing.T) {
		f.applied = nil
		tmp := editEnv(t, `sed -i 's#/bin/web#/bin/x#' "$1"`)
		// The object has another digest from its second listing on: the one
		// after the editor closed.
		f.mu.Lock()
		f.lists, f.stable = 0, 1
		f.mu.Unlock()
		err := runEdit(c, io.Discard, "program", "web", "")
		if err == nil || !strings.Contains(err.Error(), "changed while it was open") || len(f.applied) != 0 {
			t.Errorf("err %v, applied %v", err, f.applied)
		}
		if got := keptText(t, tmp); !strings.Contains(got, "/bin/x") {
			t.Errorf("kept %q", got)
		}
		f.mu.Lock()
		f.stable = 0
		f.mu.Unlock()
	})
	t.Run("a stale-base answer ends the edit and keeps the text", func(t *testing.T) {
		f.applied, f.answer = nil, `{"changes":[{"kind":"Program","name":"web","outcome":"stale-base","reason":"newer copy"}]}`
		defer func() { f.answer = "" }()
		count := filepath.Join(t.TempDir(), "count")
		tmp := editEnv(t, `echo x >> `+count+`; sed -i 's#/bin/web#/bin/stale#' "$1"`)
		err := runEdit(c, io.Discard, "program", "web", "")
		if err == nil || !strings.Contains(err.Error(), "changed while it was open") || !strings.Contains(err.Error(), "stale-base") {
			t.Errorf("err %v", err)
		}
		if n, _ := os.ReadFile(count); string(n) != "x\n" {
			t.Errorf("the editor opened %d times", strings.Count(string(n), "x"))
		}
		if got := keptText(t, tmp); !strings.Contains(got, "/bin/stale") {
			t.Errorf("kept %q", got)
		}
	})
	t.Run("a rolled back change names its guard", func(t *testing.T) {
		f.applied, f.answer = nil, `{"changes":[{"kind":"Program","name":"web","outcome":"committed","generation":6,"guard":"rolled-back"}]}`
		defer func() { f.answer = "" }()
		editEnv(t, `sed -i 's#/bin/web#/bin/g#' "$1"`)
		if err := runEdit(c, io.Discard, "program", "web", ""); err == nil || !strings.Contains(err.Error(), "guard rolled-back") {
			t.Errorf("err %v", err)
		}
	})
	t.Run("a failing editor keeps changed text and nothing else", func(t *testing.T) {
		tmp := editEnv(t, `sed -i 's#/bin/web#/bin/y#' "$1"; exit 3`)
		if err := runEdit(c, io.Discard, "program", "web", ""); err == nil || !strings.Contains(err.Error(), "editor failed") {
			t.Errorf("err %v", err)
		}
		if got := keptText(t, tmp); !strings.Contains(got, "/bin/y") {
			t.Errorf("kept %q", got)
		}
		tmp = editEnv(t, `exit 3`)
		_ = runEdit(c, io.Discard, "program", "web", "")
		assertNoTemp(t, tmp)
	})
	t.Run("a changed name or kind and two objects are refused", func(t *testing.T) {
		for _, tc := range []struct{ first, want string }{
			{`sed -i 's#name: web#name: other#' "$1"`, "a different object"},
			{`sed -i 's#kind: Program#kind: Link#' "$1"`, "a different object"},
			{`printf -- '---\nkind: Program\nmetadata: {name: z}\nspec: {path: /bin/z}\n' >> "$1"`, "holds 2 objects"},
		} {
			f.applied = nil
			seen := filepath.Join(t.TempDir(), "seen")
			editEnv(t, twoRounds(tc.first, `head -3 "$1" > `+seen))
			if err := runEdit(c, io.Discard, "program", "web", ""); err == nil || len(f.applied) != 0 {
				t.Errorf("%s: err %v, applied %v", tc.want, err, f.applied)
			}
			if got, _ := os.ReadFile(seen); !strings.Contains(string(got), tc.want) {
				t.Errorf("the reason %q is not on top of %q", tc.want, got)
			}
		}
	})
	t.Run("what is refused is refused by its verbs", func(t *testing.T) {
		editEnv(t, "true")
		for _, w := range []string{"peers", "members", "status", "secret", "endorsement", "leave"} {
			if err := runEdit(c, io.Discard, w, "x", ""); err == nil || !strings.Contains(err.Error(), "does not support edit") {
				t.Errorf("edit %s: %v", w, err)
			}
		}
		stdinIsTerminal = func() bool { return false }
		if err := runEdit(c, io.Discard, "program", "web", ""); err == nil || !strings.Contains(err.Error(), "terminal") {
			t.Errorf("no terminal: %v", err)
		}
	})
}

// The text must parse back to the stored object before the editor opens: a
// character or a number the rendering loses is never signed as the user's.
func TestEditRoundTripGuard(t *testing.T) {
	c, f := newFakeNode(t)
	for name, obj := range map[string]string{
		"a non breaking space in a label": `{"apiVersion":"warren.dev/v1","kind":"Program","metadata":{"name":"web","labels":{"a":"x\u00a0y"}},"spec":{"path":"/bin/web"}}`,
		"a zero width joiner in an arg":   `{"apiVersion":"warren.dev/v1","kind":"Program","metadata":{"name":"web"},"spec":{"path":"/bin/web","args":["a\u200db"]}}`,
		"an integer above 2^53":           `{"apiVersion":"warren.dev/v1","kind":"Program","metadata":{"name":"web"},"spec":{"path":"/bin/web","count":9007199254740993}}`,
	} {
		t.Run(name, func(t *testing.T) {
			f.objects["Program"], f.applied = []string{obj}, nil
			opened := filepath.Join(t.TempDir(), "opened")
			tmp := editEnv(t, `touch `+opened)
			var out bytes.Buffer
			err := runEdit(c, &out, "program", "web", "")
			_, wasOpened := os.Stat(opened)
			// Either the text is exact and nothing changes, or edit refuses
			// before the editor opens. Never a changed value applied.
			switch {
			case err != nil && strings.Contains(err.Error(), "round trip") && wasOpened != nil:
			case err == nil && strings.Contains(out.String(), "unchanged"):
			default:
				t.Errorf("err %v, out %q, opened %v", err, out.String(), wasOpened == nil)
			}
			if len(f.applied) != 0 {
				t.Errorf("applied %v", f.applied)
			}
			assertNoTemp(t, tmp)
		})
	}
}

// sameManifest tells a lost character or number from the same object.
func TestSameManifest(t *testing.T) {
	a := daemon.Manifest{Kind: "Program", Spec: json.RawMessage(`{"n":9007199254740993,"s":"a\u00a0b"}`)}
	a.Metadata.Name = "x"
	b := a
	if !sameManifest(a, b) {
		t.Error("the same manifest differs")
	}
	for _, spec := range []string{`{"n":9007199254740992,"s":"a\u00a0b"}`, `{"n":9007199254740993,"s":"ab"}`, `{"n":9007199254740993,"s":"a b"}`} {
		b.Spec = json.RawMessage(spec)
		if sameManifest(a, b) {
			t.Errorf("%s was taken for the same", spec)
		}
	}
	b = a
	b.Metadata.Labels = map[string]string{"a": "b"}
	if sameManifest(a, b) {
		t.Error("a label was lost")
	}
}

// SIGINT is for the editor: it gets the default disposition, warren survives
// the signal and has it back to default afterwards. SIGTERM ends the edit and
// keeps the text the user changed.
func TestEditSignals(t *testing.T) {
	c, f := newFakeNode(t)
	f.objects["Program"] = []string{program("web")}

	t.Run("SIGINT reaches the editor", func(t *testing.T) {
		if _, err := os.Stat("/proc/self/status"); err != nil {
			t.Skip("needs /proc")
		}
		ign := filepath.Join(t.TempDir(), "ign")
		editEnv(t, `grep '^SigIgn' /proc/self/status | cut -f2 > `+ign+`; kill -INT $WARREN_TEST_PID; while [ $(( 0x$(grep '^ShdPnd' /proc/$WARREN_TEST_PID/status | cut -f2) & 2 )) -ne 0 ]; do :; done`)
		var out bytes.Buffer
		if err := runEdit(c, &out, "program", "web", ""); err != nil {
			t.Fatalf("a SIGINT while the editor ran ended the edit: %v", err)
		}
		raw, _ := os.ReadFile(ign)
		mask, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 16, 64)
		if err != nil || mask&(1<<(syscall.SIGINT-1)) != 0 {
			t.Errorf("the editor started with SIGINT ignored: %q", raw)
		}
		if signal.Ignored(os.Interrupt) {
			t.Error("SIGINT is ignored after the editor")
		}
	})
	t.Run("SIGTERM ends the edit and keeps the changed text", func(t *testing.T) {
		started := filepath.Join(t.TempDir(), "started")
		tmp := editEnv(t, `sed -i 's#/bin/web#/bin/z#' "$1"; touch `+started+`; sleep 30`)
		done := make(chan error, 1)
		go func() { done <- runEdit(c, io.Discard, "program", "web", "") }()
		testwait.For(t, "the editor started", func() bool { _, err := os.Stat(started); return err == nil })
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		err, _ := testwait.Recv(t, done, "the edit to end")
		if err == nil || !strings.Contains(err.Error(), "interrupted") {
			t.Errorf("err %v", err)
		}
		if got := keptText(t, tmp); !strings.Contains(got, "/bin/z") {
			t.Errorf("kept %q", got)
		}
	})
	t.Run("SIGTERM with nothing changed removes everything", func(t *testing.T) {
		started := filepath.Join(t.TempDir(), "started")
		tmp := editEnv(t, `touch `+started+`; sleep 30`)
		done := make(chan error, 1)
		go func() { done <- runEdit(c, io.Discard, "program", "web", "") }()
		testwait.For(t, "the editor started", func() bool { _, err := os.Stat(started); return err == nil })
		if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err, _ := testwait.Recv(t, done, "the edit to end"); err == nil {
			t.Error("the edit was not interrupted")
		}
		assertNoTemp(t, tmp)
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
	// What an operator cannot do is not offered: a Secret's values are never a
	// manifest, and a fact is its author's.
	for word, no := range map[string][]verb{"secrets": {verbEdit}, "statuses": {verbApply, verbEdit, verbDelete}, "endorsements": {verbApply, verbEdit, verbDelete}, "leaves": {verbApply, verbEdit, verbDelete}} {
		r, err := lookup(word)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range no {
			if r.supports(v) {
				t.Errorf("%s supports %s", word, v)
			}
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
			if got, err := lookup(w); err != nil || got.Name != r.Name {
				t.Errorf("%q does not resolve to %s: %v %v", w, r.Name, got.Name, err)
			}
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

// describe of a view item finds it by its name or key, only when one item
// matches, refuses an empty name, and cleans what peers report.
func TestDescribeViewItems(t *testing.T) {
	c, f := newFakeNode(t)
	f.extra = map[string]string{"/v1/control/peers": `{"peers":[
		{"name":"evil\u202e\u001b[31m","key":"ed25519:k1","active":true,"up":true,"labels":{"a\u001b":"b\u202e"}},
		{"name":"twin","key":"ed25519:k2"},{"name":"twin","key":"ed25519:k3"},{"key":"ed25519:k4"}]}`}
	var out bytes.Buffer
	if err := runDescribe(c, &out, "peer", "ed25519:k1", ""); err != nil {
		t.Fatalf("by key: %v", err)
	}
	for _, bad := range []string{"\x1b", "\u202e"} {
		if strings.Contains(out.String(), bad) {
			t.Errorf("describe wrote %q: %q", bad, out.String())
		}
	}
	if err := runDescribe(c, io.Discard, "peer", "evil\u202e\u001b[31m", ""); err != nil {
		t.Errorf("by name: %v", err)
	}
	if err := runDescribe(c, io.Discard, "peer", "twin", ""); err == nil || !strings.Contains(err.Error(), "names 2") {
		t.Errorf("a name two items share: %v", err)
	}
	if err := runDescribe(c, io.Discard, "peer", "ed25519:k3", ""); err != nil {
		t.Errorf("the key of one of them: %v", err)
	}
	if err := runDescribe(c, io.Discard, "peer", "", ""); err == nil || !strings.Contains(err.Error(), "needs a name") {
		t.Errorf("an empty name: %v", err)
	}
	if err := runDescribe(c, io.Discard, "peer", "x", "agent"); err == nil || !strings.Contains(err.Error(), "--node") {
		t.Errorf("--node on a view: %v", err)
	}
}

// What an object's own text holds is cleaned in every section describe writes.
func TestDescribeCleansObjectText(t *testing.T) {
	c, f := newFakeNode(t)
	f.objects["Program"] = []string{`{"apiVersion":"warren.dev/v1","kind":"Program","metadata":{"name":"web","labels":{"k":"v\u202e"}},"spec":{"path":"/bin/\u001b[31mweb\u202e"}}`,
		`{"apiVersion":"warren.dev/v1","kind":"Program","metadata":{"name":"b"},"spec":{}}`}
	f.objects["Service"] = []string{`{"apiVersion":"warren.dev/v1","kind":"Service","metadata":{"name":"s\u001b[1m\u202e"},"spec":{"program":"web"}}`}
	var out bytes.Buffer
	if err := runDescribe(c, &out, "program", "web", ""); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"\x1b", "\u202e"} {
		if strings.Contains(out.String(), bad) {
			t.Errorf("describe wrote %q: %q", bad, out.String())
		}
	}
	if !strings.Contains(out.String(), "RELATED") {
		t.Errorf("no related section: %q", out.String())
	}
}

// The round trip guard fires on an object the manifest reader would change
// when it reads the text back: a Service stored without spec.program is
// given one by expand. The editor never opens and nothing is applied.
func TestEditRoundTripGuardFires(t *testing.T) {
	c, f := newFakeNode(t)
	f.objects["Service"] = []string{`{"apiVersion":"warren.dev/v1","kind":"Service","metadata":{"name":"front"},"spec":{"port":80}}`}
	opened := filepath.Join(t.TempDir(), "opened")
	tmp := editEnv(t, `touch `+opened)
	err := runEdit(c, io.Discard, "service", "front", "")
	if err == nil || !strings.Contains(err.Error(), "round trip") {
		t.Errorf("err %v", err)
	}
	if _, serr := os.Stat(opened); serr == nil {
		t.Error("the editor was opened on text that does not round trip")
	}
	if len(f.applied) != 0 {
		t.Errorf("applied %v", f.applied)
	}
	assertNoTemp(t, tmp)
}

// Every verb that takes an object takes it as kind name and as kind/name,
// and describe and edit refuse a malformed pair before any call.
func TestVerbsTakeBothSpellings(t *testing.T) {
	for _, v := range []verb{verbGet, verbDescribe, verbEdit, verbDelete} {
		a, an, aerr := resourceArgs([]string{"program", "web"}, v)
		b, bn, berr := resourceArgs([]string{"program/web"}, v)
		if aerr != nil || berr != nil || a.Name != "Program" || b.Name != "Program" || an != "web" || bn != "web" {
			t.Errorf("%s: %v %q %v | %v %q %v", v, a.Name, an, aerr, b.Name, bn, berr)
		}
		for _, bad := range [][]string{{"program/"}, {"program/web", "extra"}, {"program", "web", "extra"}} {
			if _, _, err := resourceArgs(bad, v); err == nil {
				t.Errorf("%s %v was taken", v, bad)
			}
		}
	}
}

// The command, not only the table: describe and edit take kind/name and
// check their words before they call anything.
func TestDescribeAndEditWords(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "warren")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("cannot build the command: %v\n%s", err, out)
	}
	work := t.TempDir()
	rt, st := filepath.Join(work, "r"), filepath.Join(work, "s")
	for _, d := range []string{rt, filepath.Join(rt, "default"), st, filepath.Join(st, "default")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	run := func(args ...string) (string, int) {
		cmd := exec.Command(exe, args...)
		cmd.Env = scratchEnv(work, "WARREN_RUNTIME_DIR="+rt, "WARREN_STATE_DIR="+st, "WARREN_MESH=default")
		out, err := cmd.CombinedOutput()
		code := 0
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		}
		return string(out), code
	}
	// With no node to call, a refusal that comes from the words is the only
	// thing that can be told from a failed call.
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"describe", "program"}, "needs a kind and a name"},
		{[]string{"describe", "program/"}, "needs a name"},
		{[]string{"describe", "program/web", "extra"}, "nothing after"},
		{[]string{"describe", "bogus/x"}, "unknown kind"},
		{[]string{"edit", "secret/x"}, "does not support edit"},
		{[]string{"edit", "program"}, "needs a kind and a name"},
		{[]string{"describe", "program", "web", "--node", "*"}, "not \"*\""},
		{[]string{"edit", "program", "web", "--node", "*"}, "not \"*\""},
		{[]string{"stop", "web", "extra"}, "takes one name"},
		{[]string{"peers", "-o", "json", "extra"}, "takes no argument"},
		{[]string{"api-resources", "--mesh", "default", "extra"}, "takes no argument"},
	} {
		out, code := run(tc.args...)
		if code == 0 || !strings.Contains(out, tc.want) {
			t.Errorf("%v: exit %d, %q (want %q)", tc.args, code, out, tc.want)
		}
	}
	// A kind/name word gets as far as the node: the failure is the missing
	// socket, not the word.
	for _, args := range [][]string{{"describe", "program/web"}, {"describe", "program", "web"}} {
		out, code := run(args...)
		if code != 1 || strings.Contains(out, "needs a kind") || strings.Contains(out, "unknown") {
			t.Errorf("%v: exit %d, %q", args, code, out)
		}
	}
}

func TestDescribeViewItemKeys(t *testing.T) {
	c, f := newFakeNode(t)
	r := resource{Name: "fakes", Singular: "fake", Plural: "fakes", Verbs: []verb{verbGet, verbDescribe},
		Endpoint: "/v1/control/fakes", ListKey: "items", NameKey: "name", View: "fakes"}
	f.extra = map[string]string{"/v1/control/fakes": `{"items":[{"name":"a","":"empty","\u00e9x":"accent","b\u001b[31mad":"esc"}]}`}
	var out bytes.Buffer
	if err := describeViewItem(c, &out, r, "a"); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	for _, want := range []string{"\u00c9x", "accent", "Name"} {
		if !strings.Contains(got, want) {
			t.Errorf("lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "empty") || strings.ContainsRune(got, 0x1b) || strings.Contains(got, "\u00e9x:") {
		t.Errorf("an empty key shows, an escape got through, or the first rune was cut:\n%q", got)
	}
}

func TestDescribeMisses(t *testing.T) {
	c, _ := newFakeNode(t)
	err := runDescribe(c, io.Discard, "node", "laptop", "")
	if err == nil || !strings.Contains(err.Error(), `named "node"`) || !strings.Contains(err.Error(), "--node laptop") {
		t.Errorf("describe node laptop: %v", err)
	}
}

func TestLogsPathCheck(t *testing.T) {
	both := object.Runnable{LogsRemote: "/r", LogsLocal: "/l"}
	local := object.Runnable{LogsLocal: "/l"}
	remote := object.Runnable{LogsRemote: "/r"}
	for _, tc := range []struct {
		r    object.Runnable
		node string
		ok   bool
	}{{both, "", true}, {both, "x", true}, {local, "", true}, {local, "x", false}, {remote, "", false}, {remote, "x", true}} {
		if err := logsReachable(tc.r, tc.node); (err == nil) != tc.ok {
			t.Errorf("%+v node %q: %v", tc.r, tc.node, err)
		}
	}
}

// A command that takes no word refuses one wherever it stands among the
// flags. The words left after the flags are what is checked, and the refusal
// names the command as it is typed.
func TestNoArgsCommands(t *testing.T) {
	for _, tc := range []struct {
		args []string
		path string
	}{{[]string{"node", "run"}, "node run"}, {[]string{"peers"}, "peers"}, {[]string{"api-resources"}, "api-resources"},
		{[]string{"version"}, "version"}, {[]string{"status"}, "status"}, {[]string{"members"}, "members"}} {
		cmd, rest, err := resolveCommand(tc.args)
		if err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if err := checkNoArgs(cmd, rest); err != nil {
			t.Errorf("%s with no word: %v", tc.path, err)
		}
		err = checkNoArgs(cmd, []string{"extra"})
		if err == nil || err.Error() != tc.path+" takes no argument" {
			t.Errorf("%s took a word, or named itself wrongly: %v", tc.path, err)
		}
	}
	if err := checkNoArgs("get", []string{"programs"}); err != nil {
		t.Errorf("get: %v", err)
	}
	// A word straight after the command reaches the check as a word.
	cmd, rest, err := resolveCommand([]string{"node", "run", "extra"})
	if err != nil || checkNoArgs(cmd, rest) == nil {
		t.Errorf("node run extra: %q %v %v", cmd, rest, err)
	}
}

// The built command, with a flag between the command and the stray word, or
// none. A stray word is the same answer and the same exit code however it
// is written. `node run` is the one that would act if the check regressed
// (it creates a mesh and runs a node), so every run is under scratch
// directories, a deadline and a process group that is killed with it.
func TestNoArgsAfterFlags(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "warren")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("cannot build the command: %v\n%s", err, out)
	}
	work := t.TempDir()
	run := func(args ...string) (string, int) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, args...)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
		cmd.Env = scratchEnv(work, "WARREN_RUNTIME_DIR="+filepath.Join(work, "r"), "WARREN_STATE_DIR="+filepath.Join(work, "s"))
		out, err := cmd.CombinedOutput()
		code := 0
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return string(out), code
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"node", "run", "extra"}, "node run takes no argument"},
		{[]string{"node", "run", "--debug", "extra"}, "node run takes no argument"},
		{[]string{"node", "run", "--", "extra"}, "node run takes no argument"},
		{[]string{"peers", "-o", "json", "extra"}, "peers takes no argument"},
		{[]string{"api-resources", "--mesh", "default", "extra"}, "api-resources takes no argument"},
		{[]string{"status", "extra"}, "status takes no argument"},
		{[]string{"members", "-o", "json", "extra"}, "members takes no argument"},
		{[]string{"version", "extra"}, "version takes no argument"},
	} {
		if out, code := run(tc.args...); code != 2 || !strings.Contains(out, tc.want) {
			t.Errorf("%v: exit %d, %q (want exit 2 and %q)", tc.args, code, out, tc.want)
		}
	}
	// The words of describe are checked before any mesh is picked: a mesh
	// name that cannot be one is not what is reported.
	for _, args := range [][]string{{"describe", "program"}, {"describe", "program", "--mesh", "Bad!"}} {
		if out, code := run(args...); code != 1 || !strings.Contains(out, "needs a kind and a name") {
			t.Errorf("%v: exit %d, %q", args, code, out)
		}
	}
}

// A view's YAML that cannot be shown faithfully is said to be left out.
func TestDescribeSaysSpecIsNotShown(t *testing.T) {
	c, f := newFakeNode(t)
	f.objects["Program"] = []string{program("web")}
	old := yamlEmit
	defer func() { yamlEmit = old }()
	yamlEmit = func(v any) ([]byte, error) {
		b, err := old(v)
		return bytes.Replace(b, []byte("true"), []byte("false"), 1), err
	}
	var out bytes.Buffer
	if err := runDescribe(c, &out, "program", "web", ""); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "SPEC") || !strings.Contains(out.String(), "<not shown") {
		t.Errorf("the left out SPEC is not said:\n%s", out.String())
	}
}
