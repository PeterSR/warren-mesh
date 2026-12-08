package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
	"github.com/warren-mesh/warren-mesh/internal/testbin"
	"github.com/warren-mesh/warren-mesh/sdk/go/link"
	"github.com/warren-mesh/warren-mesh/sdk/go/link/tcplink"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/testwait"
)

type addNode struct {
	t    *testing.T
	root string
	c    *client
	ctx  context.Context
}

func startAddNode(t *testing.T, ctx context.Context) *addNode {
	t.Helper()
	root, err := os.MkdirTemp("", "wadd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	dctx, cancel := context.WithCancel(ctx)
	d, err := daemon.Start(dctx, daemon.Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); d.Close() })
	return &addNode{t: t, root: root, c: &client{sock: filepath.Join(root, "r", "control.sock")}, ctx: ctx}
}

func (n *addNode) call(method, path string, body, out any) {
	n.t.Helper()
	ctx, cancel := context.WithTimeout(n.ctx, 20*time.Second)
	defer cancel()
	if err := n.c.call(ctx, method, path, body, out); err != nil {
		n.t.Fatal(err)
	}
}

func (n *addNode) apply(objs any) {
	n.t.Helper()
	n.call("POST", "/v1/control/apply", map[string]any{"objects": objs}, nil)
}

// add runs warren node add's reading and merging for a template, as the command
// does for node, and returns the objects and the notes it printed.
func (n *addNode) add(template, node string) ([]daemon.Manifest, string) {
	n.t.Helper()
	bin := filepath.Join(n.root, "plugin")
	if err := os.WriteFile(templatePath(bin), []byte(template), 0o600); err != nil {
		n.t.Fatal(err)
	}
	objs, err := readManifests(templatePath(bin), bin)
	if err != nil {
		n.t.Fatal(err)
	}
	var notes bytes.Buffer
	ctx, cancel := context.WithTimeout(n.ctx, 20*time.Second)
	defer cancel()
	if objs, err = mergeWithExisting(ctx, n.c, node, templatePath(bin), objs, &notes); err != nil {
		n.t.Fatal(err)
	}
	return objs, notes.String()
}

func (n *addNode) spec(kind, name, node string) map[string]json.RawMessage {
	n.t.Helper()
	q := "kind=" + kind + "&name=" + name
	if node != "" {
		q += "&node=" + node
	}
	var res struct {
		Objects []struct {
			Object struct {
				Spec map[string]json.RawMessage `json:"spec"`
			} `json:"object"`
		} `json:"objects"`
	}
	n.call("GET", "/v1/control/objects?"+q, nil, &res)
	if len(res.Objects) != 1 {
		n.t.Fatalf("%s/%s: %d objects", kind, name, len(res.Objects))
	}
	return res.Objects[0].Object.Spec
}

const tailscaleLike = `kind: Program
metadata: {name: ts}
spec: {enabled: false, args: [v2]}
---
kind: Link
metadata: {name: ts}
spec: {program: ts}
---
kind: Admission
metadata: {name: ts}
spec: {program: ts}
`

// Re-adding a plugin keeps what the node changed since: a Program it
// started stays started (the rest of the Program comes from the template),
// and a Link or Admission run by the same program keeps its whole spec:
// priority, timeout, config and shared included. This holds outside a
// mesh (staged objects) and in one (the node's committed objects).
func TestReaddKeepsNodeChanges(t *testing.T) {
	for _, joined := range []bool{false, true} {
		t.Run(map[bool]string{false: "staged", true: "joined"}[joined], func(t *testing.T) {
			n := startAddNode(t, context.Background())
			if joined {
				n.call("POST", "/v1/control/init", map[string]string{"node": "alpha"}, nil)
			}
			n.apply([]map[string]any{
				{"kind": "Program", "metadata": map[string]string{"name": "ts"}, "spec": map[string]any{"path": "/bin/true", "enabled": true, "args": []string{"v1"}}},
				{"kind": "Link", "metadata": map[string]string{"name": "ts"}, "spec": map[string]any{"program": "ts", "priority": 3,
					"shared": map[string]any{"port": 7790}, "config": map[string]any{"x": 1}}},
				{"kind": "Admission", "metadata": map[string]string{"name": "ts"}, "spec": map[string]any{"program": "ts", "timeout": "30s",
					"config": map[string]any{"tag": "tag:x"}}},
			})
			objs, notes := n.add(tailscaleLike, "")
			n.apply(objs)
			for _, want := range []string{"updated Program/ts from the template", "kept Link/ts as the node has it", "kept Admission/ts as the node has it"} {
				if !strings.Contains(notes, want) {
					t.Errorf("notes %q lack %q", notes, want)
				}
			}
			if p := n.spec("Program", "ts", ""); string(p["enabled"]) != "true" || string(p["args"]) != `["v2"]` {
				t.Errorf("Program: enabled %s args %s, want true and the template's [v2]", p["enabled"], p["args"])
			}
			if l := n.spec("Link", "ts", ""); string(l["priority"]) != "3" || string(l["shared"]) != `{"port":7790}` || string(l["config"]) != `{"x":1}` {
				t.Errorf("Link lost its spec: %v", stringify(l))
			}
			if a := n.spec("Admission", "ts", ""); string(a["timeout"]) != `"30s"` || string(a["config"]) != `{"tag":"tag:x"}` {
				t.Errorf("Admission lost its spec: %v", stringify(a))
			}
		})
	}
}

// A role that another program fills gets the template's spec, and add says
// what it reset.
func TestReaddResetsOtherProgramRole(t *testing.T) {
	n := startAddNode(t, context.Background())
	n.apply([]map[string]any{
		{"kind": "Program", "metadata": map[string]string{"name": "old"}, "spec": map[string]any{"path": "/bin/true"}},
		{"kind": "Link", "metadata": map[string]string{"name": "ts"}, "spec": map[string]any{"program": "old", "priority": 3, "shared": map[string]any{"port": 1}}},
	})
	objs, notes := n.add(tailscaleLike, "")
	n.apply(objs)
	if l := n.spec("Link", "ts", ""); string(l["program"]) != `"ts"` || l["priority"] != nil || l["shared"] != nil {
		t.Errorf("Link: %v, want the template's", stringify(l))
	}
	if !strings.Contains(notes, "Link/ts") || !strings.Contains(notes, "old") || !strings.Contains(notes, `"ts"`) || !strings.Contains(notes, "spec is reset to the template's") {
		t.Errorf("note %q does not name the role and both programs", notes)
	}
}

// With --node, add reads the target member's committed objects as this
// node has them over the mesh.
func TestReaddReadsTargetRoles(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	alpha, beta := startAddNode(t, ctx), startAddNode(t, ctx)
	linkObjs := []map[string]any{
		{"kind": "ExternalProgram", "metadata": map[string]string{"name": "tcp"}, "spec": map[string]any{}},
		{"kind": "Link", "metadata": map[string]string{"name": "tcp"}, "spec": map[string]any{"program": "tcp"}},
	}
	alpha.apply(linkObjs)
	beta.apply(linkObjs)
	la, err := tcplink.Listen(ctx, filepath.Join(alpha.root, "r", "programs", "tcp", "link.sock"), "alpha", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lb, err := tcplink.Listen(ctx, filepath.Join(beta.root, "r", "programs", "tcp", "link.sock"), "beta", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	la.Client.SetRoutes([]link.Route{{Name: "beta", Address: lb.Address()}})
	lb.Client.SetRoutes([]link.Route{{Name: "alpha", Address: la.Address()}})
	go la.Run(ctx)
	go lb.Run(ctx)
	alpha.call("POST", "/v1/control/init", map[string]string{"node": "alpha"}, nil)
	waitUp := func(n *addNode) {
		testwait.For(t, "the tcp link up", func() bool {
			var st struct {
				Links map[string]struct{ Up bool } `json:"links"`
			}
			return n.c.call(ctx, "GET", "/v1/control/status", nil, &st) == nil && st.Links["tcp"].Up
		})
	}
	// An invite needs an address to invite through, so alpha's link must
	// be up first; on one CPU it is not always up by the time init returns.
	waitUp(alpha)
	var invite struct{ Code string }
	alpha.call("POST", "/v1/control/invites", map[string]string{"node": "beta"}, &invite)
	waitUp(beta)
	beta.call("POST", "/v1/control/join", map[string]string{"code": invite.Code}, nil)
	// beta lets alpha change it; alpha requests a Program and a Link there.
	var st struct{ Key string }
	alpha.call("GET", "/v1/control/status", nil, &st)
	beta.apply([]map[string]any{{"kind": "NodePolicy", "metadata": map[string]string{"name": "node"},
		"spec": map[string]any{"accept": []map[string]any{{"name": "admin", "kinds": []string{"*"}, "from": map[string]any{"keys": []string{st.Key}}}}}}})
	waitFor := func(what string, f func() bool) {
		t.Helper()
		testwait.For(t, what, f)
	}
	waitFor("beta's policy at alpha", func() bool {
		var res struct{ Objects []json.RawMessage }
		return alpha.c.call(ctx, "GET", "/v1/control/objects?kind=NodePolicy&node=beta", nil, &res) == nil && len(res.Objects) == 1
	})
	alpha.call("POST", "/v1/control/apply", map[string]any{"node": "beta", "objects": []map[string]any{
		{"kind": "Program", "metadata": map[string]any{"name": "ts", "labels": map[string]string{"team": "a"}}, "spec": map[string]any{"path": "/bin/true"}},
		{"kind": "Service", "metadata": map[string]string{"name": "ts"}, "spec": map[string]any{"program": "ts", "allow": []string{"ts@alpha"}}},
	}}, nil)
	// beta's operator stops the Program (the author stays alpha) and
	// applies a Link of its own.
	beta.call("POST", "/v1/control/enabled", map[string]any{"program": "ts", "enabled": false}, nil)
	beta.apply([]map[string]any{{"kind": "Link", "metadata": map[string]string{"name": "ts"}, "spec": map[string]any{"program": "ts", "shared": map[string]any{"port": 7791}}}})
	waitFor("beta's objects at alpha", func() bool {
		var res struct {
			Objects []struct {
				Object struct {
					Spec map[string]json.RawMessage `json:"spec"`
				} `json:"object"`
			} `json:"objects"`
		}
		if alpha.c.call(ctx, "GET", "/v1/control/objects?kind=Program&name=ts&node=beta", nil, &res) != nil || len(res.Objects) != 1 ||
			string(res.Objects[0].Object.Spec["enabled"]) != "false" {
			return false
		}
		return alpha.c.call(ctx, "GET", "/v1/control/objects?kind=Link&name=ts&node=beta", nil, &res) == nil && len(res.Objects) == 1
	})
	objs, notes := alpha.add(tailscaleLike+"---\nkind: Service\nmetadata: {name: ts}\nspec: {program: ts, allow: [\"*@*\"]}\n", "beta")
	got := map[string]daemon.Manifest{}
	for _, m := range objs {
		got[m.Kind] = m
	}
	var prog struct{ Enabled *bool }
	_ = json.Unmarshal(got["Program"].Spec, &prog)
	if prog.Enabled == nil || *prog.Enabled || got["Program"].Metadata.Labels["team"] != "a" {
		t.Fatalf("our Program on beta: %s %+v, want enabled false as beta set it and its labels", got["Program"].Spec, got["Program"].Metadata)
	}
	if _, sent := got["Link"]; sent || !strings.Contains(notes, "left Link/ts alone: it was written by beta's operator") {
		t.Fatalf("beta's own Link was not left alone: %v %q", got["Link"], notes)
	}
	if !strings.Contains(string(got["Service"].Spec), "ts@alpha") || !strings.Contains(notes, "kept Service/ts") {
		t.Fatalf("our Service on beta: %s %q", got["Service"].Spec, notes)
	}
	if string(got["Admission"].Spec) == "" {
		t.Fatalf("an Admission beta lacks is not sent: %+v", got)
	}
	// On beta itself the Service alpha requested is not local: beta's add
	// leaves it alone and names alpha's key.
	bobjs, bnotes := beta.add("kind: Service\nmetadata: {name: ts}\nspec: {program: ts, allow: [\"*@*\"]}\n", "")
	if len(bobjs) != 0 || !strings.Contains(bnotes, "left Service/ts alone: it was written by "+st.Key) {
		t.Fatalf("beta's add: %+v %q", bobjs, bnotes)
	}
	// The note's commands round-trip with --node.
	var res struct {
		Objects []struct {
			Object json.RawMessage `json:"object"`
		} `json:"objects"`
	}
	alpha.call("GET", "/v1/control/objects?kind=Service&name=ts&node=beta", nil, &res)
	m, err := manifestOf(res.Objects[0].Object)
	if err != nil {
		t.Fatal(err)
	}
	y, err := toYAML(mustJSON(t, m))
	if err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(f, bytes.ReplaceAll(y, []byte("ts@alpha"), []byte("ts@gamma")), 0o600); err != nil {
		t.Fatal(err)
	}
	edited, err := readManifests(f, "")
	if err != nil {
		t.Fatal(err)
	}
	var changes struct{ Changes []struct{ Outcome string } }
	alpha.call("POST", "/v1/control/apply", map[string]any{"node": "beta", "objects": edited}, &changes)
	if len(changes.Changes) != 1 || changes.Changes[0].Outcome != "committed" {
		t.Fatalf("applying the edited manifest on beta: %+v", changes)
	}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func stringify(m map[string]json.RawMessage) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		out[k] = string(v)
	}
	return out
}

// The update plugin's template: a Program, a Service and a StoreAccess.
func updateTemplate(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(testbin.Template(t, "warren-update"))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// Re-adding warren-update keeps a StoreAccess and a Service the node
// narrowed: the role, filled by the same program, keeps its whole spec,
// and the Service is kept as the node has it, with a note saying how to
// take the template's.
func TestReaddKeepsNarrowedRoles(t *testing.T) {
	n := startAddNode(t, context.Background())
	n.apply([]map[string]any{
		{"kind": "Program", "metadata": map[string]string{"name": "update"}, "spec": map[string]any{"path": "/bin/true", "args": []string{"serve"}}},
		{"kind": "Service", "metadata": map[string]string{"name": "update"}, "spec": map[string]any{"program": "update",
			"protocols": []string{"warren-update/2"}, "allow": []string{"update@alpha"}, "reach": []string{"update@alpha"}}},
		{"kind": "StoreAccess", "metadata": map[string]string{"name": "update"}, "spec": map[string]any{"program": "update", "read": []string{"Distribution"}}},
	})
	objs, notes := n.add(updateTemplate(t), "")
	n.apply(objs)
	if s := n.spec("Service", "update", ""); string(s["allow"]) != `["update@alpha"]` || string(s["reach"]) != `["update@alpha"]` {
		t.Errorf("Service widened: %v", stringify(s))
	}
	if s := n.spec("StoreAccess", "update", ""); string(s["read"]) != `["Distribution"]` || s["apply"] != nil {
		t.Errorf("StoreAccess widened: %v", stringify(s))
	}
	if !strings.Contains(notes, "kept Service/update as the node has it") || !strings.Contains(notes, "-o manifest > f; edit f; warren apply -f f") {
		t.Errorf("no note for the kept Service: %q", notes)
	}
	if !strings.Contains(notes, "kept StoreAccess/update as the node has it") {
		t.Errorf("no note for a StoreAccess that differs from the template: %q", notes)
	}
}

// A StoreAccess filled by another program is a role the template takes
// over: it gets the template's spec, and add says so.
func TestReaddResetsOtherStoreAccess(t *testing.T) {
	n := startAddNode(t, context.Background())
	n.apply([]map[string]any{
		{"kind": "Program", "metadata": map[string]string{"name": "other"}, "spec": map[string]any{"path": "/bin/true"}},
		{"kind": "StoreAccess", "metadata": map[string]string{"name": "update"}, "spec": map[string]any{"program": "other", "read": []string{"Status"}}},
	})
	objs, notes := n.add(updateTemplate(t), "")
	n.apply(objs)
	if s := n.spec("StoreAccess", "update", ""); string(s["program"]) != `"update"` || string(s["apply"]) != "true" {
		t.Errorf("StoreAccess not reset: %v", stringify(s))
	}
	if !strings.Contains(notes, "StoreAccess/update") || !strings.Contains(notes, `"other"`) || !strings.Contains(notes, "reset to the template's") {
		t.Errorf("note %q", notes)
	}
}

// A template Program whose name an ExternalProgram already has is refused
// before anything is applied.
func TestReaddRefusesExternalProgram(t *testing.T) {
	n := startAddNode(t, context.Background())
	n.apply([]map[string]any{{"kind": "ExternalProgram", "metadata": map[string]string{"name": "update"}, "spec": map[string]any{}}})
	bin := filepath.Join(n.root, "plugin")
	if err := os.WriteFile(templatePath(bin), []byte(updateTemplate(t)), 0o600); err != nil {
		t.Fatal(err)
	}
	objs, err := readManifests(templatePath(bin), bin)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := mergeWithExisting(ctx, n.c, "", templatePath(bin), objs, io.Discard); err == nil || !strings.Contains(err.Error(), "ExternalProgram/update") {
		t.Fatalf("err %v", err)
	}
}

// The daemon's `local` is what add goes by: an object this node's own
// Distribution placed on it is not local (it carries the Distribution's
// request and owners), so add leaves it alone and it stays as it was.
func TestReaddKeepsOwnDistributionObject(t *testing.T) {
	n := startAddNode(t, context.Background())
	n.call("POST", "/v1/control/init", map[string]string{"node": "alpha"}, nil)
	var st struct{ Key string }
	n.call("GET", "/v1/control/status", nil, &st)
	n.apply([]map[string]any{{"kind": "Distribution", "metadata": map[string]string{"name": "d"}, "spec": map[string]any{
		"nodes": []any{map[string]any{"keys": []string{st.Key}}},
		"objects": []any{
			map[string]any{"apiVersion": "warren/v1", "kind": "ExternalProgram", "metadata": map[string]string{"name": "web"}, "spec": map[string]any{}},
			map[string]any{"apiVersion": "warren/v1", "kind": "Service", "metadata": map[string]string{"name": "web"},
				"spec": map[string]any{"program": "web", "allow": []string{"web@alpha"}}},
		}}}})
	local := func() (bool, string) {
		var res struct {
			Objects []struct {
				Object struct {
					Spec map[string]json.RawMessage `json:"spec"`
				} `json:"object"`
				Local bool `json:"local"`
			} `json:"objects"`
		}
		n.call("GET", "/v1/control/objects?kind=Service&name=web", nil, &res)
		if len(res.Objects) != 1 {
			return false, ""
		}
		return res.Objects[0].Local, string(res.Objects[0].Object.Spec["allow"])
	}
	testwait.For(t, "the Distribution's Service to appear", func() bool {
		_, allow := local()
		return allow != ""
	})
	if l, _ := local(); l {
		t.Fatal("an object of this node's Distribution is local")
	}
	objs, notes := n.add("kind: Service\nmetadata: {name: web}\nspec: {program: web, allow: [\"*@*\"]}\n", "")
	if len(objs) != 0 || !strings.Contains(notes, "left Service/web alone: it was written by a Distribution") {
		t.Fatalf("objects %+v notes %q", objs, notes)
	}
	if l, allow := local(); l || allow != `["web@alpha"]` {
		t.Fatalf("after add: local %v allow %s", l, allow)
	}
}

// `warren get -o manifest` prints what `warren apply -f` takes back: the
// stored object without created, uid, owners or `warren/` annotations,
// keeping labels and the operator's annotations.
func TestGetManifestRoundTrips(t *testing.T) {
	n := startAddNode(t, context.Background())
	n.call("POST", "/v1/control/init", map[string]string{"node": "alpha"}, nil)
	n.apply([]map[string]any{
		{"kind": "ExternalProgram", "metadata": map[string]string{"name": "web"}, "spec": map[string]any{}},
		{"kind": "Service", "metadata": map[string]any{"name": "web", "labels": map[string]string{"team": "a"}, "annotations": map[string]string{"note": "mine"}},
			"spec": map[string]any{"program": "web", "allow": []string{"web@alpha"}}},
	})
	var res struct {
		Objects []struct {
			Object json.RawMessage `json:"object"`
		} `json:"objects"`
	}
	n.call("GET", "/v1/control/objects?kind=Service&name=web", nil, &res)
	m, err := manifestOf(res.Objects[0].Object)
	if err != nil {
		t.Fatal(err)
	}
	y, err := toYAML(mustJSON(t, m))
	if err != nil {
		t.Fatal(err)
	}
	for _, gone := range []string{"created", "uid", "scope", "owners", "warren/by", "warren/request"} {
		if bytes.Contains(y, []byte(gone)) {
			t.Errorf("the manifest has %s:\n%s", gone, y)
		}
	}
	f := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(f, bytes.ReplaceAll(y, []byte("web@alpha"), []byte("web@beta")), 0o600); err != nil {
		t.Fatal(err)
	}
	objs, err := readManifests(f, "")
	if err != nil {
		t.Fatal(err)
	}
	n.apply(objs)
	s := n.spec("Service", "web", "")
	if string(s["allow"]) != `["web@beta"]` {
		t.Fatalf("after the round trip: %v", stringify(s))
	}
}

// When every template object was written by someone else (here the node's
// own Distribution), add has nothing to apply: it says so and succeeds
// instead of sending an empty apply.
func TestAddWithNothingToApply(t *testing.T) {
	n := startAddNode(t, context.Background())
	n.call("POST", "/v1/control/init", map[string]string{"node": "alpha"}, nil)
	var st struct{ Key string }
	n.call("GET", "/v1/control/status", nil, &st)
	n.apply([]map[string]any{{"kind": "Distribution", "metadata": map[string]string{"name": "d"}, "spec": map[string]any{
		"nodes": []any{map[string]any{"keys": []string{st.Key}}},
		"objects": []any{map[string]any{"apiVersion": "warren/v1", "kind": "Service", "metadata": map[string]string{"name": "web"},
			"spec": map[string]any{"program": "web"}},
			map[string]any{"apiVersion": "warren/v1", "kind": "ExternalProgram", "metadata": map[string]string{"name": "web"}, "spec": map[string]any{}}},
	}}})
	testwait.For(t, "the Distribution's Service to appear", func() bool {
		var res struct{ Objects []json.RawMessage }
		return n.c.call(context.Background(), "GET", "/v1/control/objects?kind=Service&name=web", nil, &res) == nil && len(res.Objects) == 1
	})
	bin := filepath.Join(n.root, "plugin")
	if err := os.WriteFile(templatePath(bin), []byte("kind: Service\nmetadata: {name: web}\nspec: {program: web, allow: [\"*@*\"]}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := runAdd(ctx, n.c, "", bin, &stdout, &stderr); err != nil {
		t.Fatalf("add: %v (stderr %q)", err, stderr.String())
	}
	if !strings.Contains(stderr.String(), "warren node add: nothing to apply") || !strings.Contains(stderr.String(), "left Service/web alone") {
		t.Fatalf("stderr %q", stderr.String())
	}
}
