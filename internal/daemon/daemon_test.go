package daemon

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
)

// logCapture, when a test sets it, receives every daemon log line at debug
// level (tests that check what is never logged).
var logCapture io.Writer

func quietLog() *slog.Logger {
	if logCapture != nil {
		return slog.New(slog.NewTextHandler(logCapture, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	if os.Getenv("WARREN_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func tmp(t testing.TB) string {
	root, err := os.MkdirTemp("", "wd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	return root
}

func start(t testing.TB, root string) *Daemon {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	d, err := Start(ctx, Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Log: quietLog()})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); d.Close() })
	return d
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

// man builds a manifest from a kind, a name and a spec.
func man(kind, name string, spec any) Manifest {
	raw, _ := json.Marshal(spec)
	return Manifest{Kind: kind, Metadata: ManifestMetadata{Name: name}, Spec: raw}
}

func prog(name, path string, args ...string) Manifest {
	return man(object.KindProgram, name, map[string]any{"path": path, "args": args})
}

func service(name, program string, extra map[string]any) Manifest {
	spec := map[string]any{"program": program}
	for k, v := range extra {
		spec[k] = v
	}
	return man(object.KindService, name, spec)
}

func apply(t testing.TB, d *Daemon, ms ...Manifest) []Change {
	t.Helper()
	res, err := d.Apply(context.Background(), "", ms)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	return res
}

func TestInvalidObjectIsNotStored(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	ctx := context.Background()
	for name, ms := range map[string][]Manifest{
		"bad allow":          {prog("chat", "/bin/true"), service("chat", "chat", map[string]any{"allow": []string{"no-at-sign"}})},
		"unknown spec field": {man(object.KindProgram, "chat", map[string]any{"path": "/bin/true", "pth": "x"})},
		"no program":         {service("chat", "chat", nil)},
		"two services":       {prog("chat", "/bin/true"), service("a", "chat", nil), service("b", "chat", nil)},
		"warren":             {prog("warren", "/bin/true")},
		"mesh-scoped kind":   {man(object.KindDistribution, "notes", map[string]any{})},
		"reserved annotation": {{Kind: object.KindProgram, Metadata: ManifestMetadata{Name: "chat",
			Annotations: map[string]string{"warren/by": "x"}}, Spec: json.RawMessage(`{"path":"/bin/true"}`)}},
		"raw listen in runtime": {prog("chat", "/bin/true"), service("chat", "chat", map[string]any{"inbound": "raw",
			"listen": filepath.Join(root, "r", "control.sock")})},
		"wrong group": {{APIVersion: object.GroupPlugin, Kind: object.KindProgram, Metadata: ManifestMetadata{Name: "chat"},
			Spec: json.RawMessage(`{"path":"/bin/true"}`)}},
	} {
		if res, err := d.Apply(ctx, "", ms); err == nil {
			t.Errorf("%s: accepted: %+v", name, res)
		}
	}
	if objs, _ := d.Objects("", "", ""); len(objs) != 0 {
		t.Fatalf("a refused object was kept: %+v", objs)
	}
	if exists(filepath.Join(root, "r", "programs", "chat")) {
		t.Fatal("a refused program got a directory")
	}
}

func TestStagedObjectsCommitAtInit(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	res := apply(t, d,
		service("chat", "chat", map[string]any{"protocols": []string{"chat/1"}}),
		man(object.KindLink, "tcp", map[string]any{"program": "tcp"}),
		man(object.KindAdmission, "gate", map[string]any{"program": "tcp"}),
		man(object.KindExternalProgram, "tcp", map[string]any{}),
		prog("chat", "/bin/true"))
	for _, c := range res {
		if c.Outcome != "staged" {
			t.Fatalf("outside a mesh an object is staged: %+v", c)
		}
	}
	// Programs first, whatever the order they were given in.
	if res[0].Kind != object.KindExternalProgram || res[1].Kind != object.KindProgram {
		t.Fatalf("order: %+v", res)
	}
	dir := filepath.Join(root, "r", "programs")
	for _, p := range []string{"chat/service.sock", "chat/i1", "tcp/link.sock", "tcp/admission.sock"} {
		if !exists(filepath.Join(dir, p)) {
			t.Errorf("no %s", p)
		}
	}
	if st := d.Status(); st.State != "no-mesh" || st.Staged != 5 || len(st.Programs) != 2 {
		t.Fatalf("status: %+v", st)
	}
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	d.joined()
	st := d.Status()
	if st.State != "active" || st.Staged != 0 || st.Generation != 5 || st.Node != "laptop" {
		t.Fatalf("after init: state %s staged %d generation %d", st.State, st.Staged, st.Generation)
	}
	objs, err := d.Objects("", "", "")
	if err != nil || len(objs) != 5 {
		t.Fatalf("committed: %d %v", len(objs), err)
	}
	for _, o := range objs {
		if o.Staged || o.Signer != d.node.Self() || o.Object.Metadata.UID == "" {
			t.Fatalf("not committed by this node: %+v", o)
		}
	}
	if !exists(filepath.Join(dir, "chat/service.sock")) {
		t.Fatal("the service socket did not survive the commit")
	}
}

func TestDeleteThenApplyGivesSocketsAgain(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res := apply(t, d, prog("chat", "/bin/true"), service("chat", "chat", nil))
	if res[0].Outcome != "committed" || res[0].Generation != 1 || res[1].Generation != 2 || res[1].Digest == "" {
		t.Fatalf("apply: %+v", res)
	}
	sock := filepath.Join(root, "r", "programs", "chat", "service.sock")
	if !exists(sock) {
		t.Fatal("no service.sock")
	}
	// The role goes before the program it refers to.
	del, err := d.Delete(ctx, "", []ObjectRef{{object.KindProgram, "chat"}, {object.KindService, "chat"}})
	if err != nil || len(del) != 2 || del[0].Kind != object.KindService {
		t.Fatalf("delete: %+v %v", del, err)
	}
	if exists(filepath.Dir(sock)) {
		t.Fatal("the program directory outlived its program")
	}
	if _, err := d.Delete(ctx, "", []ObjectRef{{object.KindProgram, "chat"}}); err == nil {
		t.Fatal("deleted a deleted object")
	}
	apply(t, d, prog("chat", "/bin/true"), service("chat", "chat", nil))
	if !exists(sock) {
		t.Fatal("no service.sock after delete and apply")
	}
	// A service moves between programs only with its sockets.
	apply(t, d, prog("talk", "/bin/true"))
	apply(t, d, service("chat", "talk", nil))
	if exists(sock) || !exists(filepath.Join(root, "r", "programs", "talk", "service.sock")) {
		t.Fatal("the service did not move to its new program")
	}
}

func TestStopAndStartChangeOnlyEnabled(t *testing.T) {
	root := tmp(t)
	d := start(t, root)
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	apply(t, d, prog("chat", "/bin/true", "serve"))
	enabled := func() (bool, []string) {
		v, err := d.committed(object.KindProgram, "chat")
		if err != nil {
			t.Fatal(err)
		}
		var spec struct {
			Enabled *bool
			Args    []string
		}
		_ = json.Unmarshal(v.Object.Spec, &spec)
		return spec.Enabled == nil || *spec.Enabled, spec.Args
	}
	if res, err := d.SetEnabled(ctx, "", "chat", true); err != nil || res[0].Outcome != "unchanged" {
		t.Fatalf("start of a started program: %+v %v", res, err)
	}
	if res, err := d.SetEnabled(ctx, "", "chat", false); err != nil || res[0].Outcome != "committed" {
		t.Fatalf("stop: %+v %v", res, err)
	}
	if on, args := enabled(); on || len(args) != 1 {
		t.Fatalf("after stop: enabled %v args %v", on, args)
	}
	ps := d.Programs()
	if len(ps) != 1 || ps[0].Enabled {
		t.Fatalf("programs: %+v", ps)
	}
	if _, err := d.SetEnabled(ctx, "", "chat", true); err != nil {
		t.Fatal(err)
	}
	if on, _ := enabled(); !on {
		t.Fatal("start did not enable")
	}
	if _, err := d.SetEnabled(ctx, "", "nope", true); err == nil {
		t.Fatal("started a program that is not there")
	}
}

func TestRestartKeepsObjectsAndSockets(t *testing.T) {
	root := tmp(t)
	ctx, cancel := context.WithCancel(context.Background())
	cfg := Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"), Log: quietLog()}
	d, err := Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.node.Init("laptop"); err != nil {
		t.Fatal(err)
	}
	apply(t, d, prog("chat", "/bin/true"), service("chat", "chat", nil))
	key := d.node.Self()
	cancel()
	d.Close()
	d = start(t, root)
	if d.node.Self() != key || d.node.Name() != "laptop" {
		t.Fatal("the node came back as someone else")
	}
	if objs, _ := d.Objects("", "", ""); len(objs) != 2 {
		t.Fatalf("objects after restart: %+v", objs)
	}
	if !exists(filepath.Join(root, "r", "programs", "chat", "service.sock")) {
		t.Fatal("no service.sock after restart")
	}
}

func TestLayoutChecks(t *testing.T) {
	if err := checkLayout("relative/run"); err == nil {
		t.Error("a relative runtime directory passed")
	}
	if err := checkLayout("/run/user/1000/warren/default"); err != nil {
		t.Errorf("the usual runtime directory: %v", err)
	}
	long := "/" + strings.Repeat("d", 70)
	if err := checkLayout(long); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("a runtime directory too deep for socket paths: %v", err)
	}
	if _, err := Start(context.Background(), Config{StateDir: t.TempDir(), RuntimeDir: long, Log: quietLog()}); err == nil {
		t.Error("Warren started in a runtime directory too deep for its sockets")
	}
	root := tmp(t)
	rt := filepath.Join(root, "r")
	if err := os.MkdirAll(filepath.Join(rt, "programs", "raw"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(rt, filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	for listen, ok := range map[string]bool{
		"/tmp/raw.sock": true, // tmp:ok a path as data, never created
		filepath.Join(rt, "programs", "raw", "x.sock"):       true,
		filepath.Join(rt, "programs", "raw", "i1", "x.sock"): false,
		filepath.Join(rt, "programs", "other", "x.sock"):     false,
		filepath.Join(rt, "control.sock"):                    false,
		filepath.Join(rt, "programs", "raw"):                 false,
		filepath.Join(rt, "programs", "raw", "..", "x.sock"): false,
		filepath.Join(root, "alias", "control.sock"):         false, // a symlink into the runtime directory
		filepath.Join(root, "alias", "programs", "raw", "y"): true,
		"relative.sock":                false,
		"/" + strings.Repeat("s", 120): false,
	} {
		if err := checkListen(rt, "raw", listen, true); (err == nil) != ok {
			t.Errorf("listen %s: %v, want ok=%v", listen, err, ok)
		}
	}
}

func TestServiceSpecPreservesPeerRules(t *testing.T) {
	spec, err := serviceToSpec(object.Object{Kind: object.KindService, Metadata: object.Metadata{Name: "chat",
		Labels: map[string]string{"app": "chat"}, Annotations: map[string]string{"note": "x", "warren/by": "k"}},
		Spec: json.RawMessage(`{"program":"chatd","allow":["a@*",{"labels":"app=x"},"a*@b"],"reach":["*@*"],"protocols":["chat/1"]}`)})
	if err != nil {
		t.Fatal(err)
	}
	if spec.ID != "chat" || spec.Program != "chatd" || len(spec.Allow) != 3 || spec.Allow[0].Address != "a@*" || spec.Allow[1].Labels != "app=x" ||
		len(spec.Reach) != 1 || spec.Annotations["warren/by"] != "" || spec.Annotations["note"] != "x" || spec.Labels["app"] != "chat" {
		t.Fatalf("spec %+v", spec)
	}
}
