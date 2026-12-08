package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
)

// `warren node add warren-update.exe` reads warren-update.warren.yaml, the name
// the templates have on every platform.
func TestTemplatePathDropsExe(t *testing.T) {
	for in, want := range map[string]string{
		"/opt/w/warren-update":     "/opt/w/warren-update.warren.yaml",
		`C:\w\warren-update.exe`:   `C:\w\warren-update.warren.yaml`,
		`C:\w\warren-update.EXE`:   `C:\w\warren-update.warren.yaml`,
		"/opt/w/tool.exe.d/runner": "/opt/w/tool.exe.d/runner.warren.yaml",
	} {
		if got := templatePath(in); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}

// A Link (or Admission) that exists keeps its sections when `warren node add`
// applies a template naming it: after `install --link-shared ssh=...` set
// the mesh's port, adding the plugin again must not put the default back.
func TestAddKeepsExistingRoleSections(t *testing.T) {
	root, err := os.MkdirTemp("", "wadd")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d, err := daemon.Start(ctx, daemon.Config{StateDir: filepath.Join(root, "s"), RuntimeDir: filepath.Join(root, "r"),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	c := &client{sock: filepath.Join(root, "r", "control.sock")}
	call := func(method, path string, body, out any) {
		t.Helper()
		cctx, ccancel := context.WithTimeout(ctx, 20*time.Second)
		defer ccancel()
		if err := c.call(cctx, method, path, body, out); err != nil {
			t.Fatal(err)
		}
	}
	installed := []map[string]any{
		{"kind": "Program", "metadata": map[string]string{"name": "ssh"}, "spec": map[string]any{"path": "/bin/true"}},
		{"kind": "Link", "metadata": map[string]string{"name": "ssh"}, "spec": map[string]any{"program": "ssh",
			"shared": map[string]any{"warrenPort": 7790}, "config": map[string]any{"listen": true}}},
	}
	call("POST", "/v1/control/apply", map[string]any{"objects": installed}, nil)

	bin := filepath.Join(root, "warren-link-ssh")
	template := "kind: Program\nmetadata: {name: ssh}\nspec: {}\n---\nkind: Link\nmetadata: {name: ssh}\nspec:\n  program: ssh\n  shared: {warrenPort: 7780}\n"
	if err := os.WriteFile(templatePath(bin), []byte(template), 0o600); err != nil {
		t.Fatal(err)
	}
	objs, err := readManifests(templatePath(bin), bin)
	if err != nil {
		t.Fatal(err)
	}
	cctx, ccancel := context.WithTimeout(ctx, 20*time.Second)
	defer ccancel()
	if objs, err = mergeWithExisting(cctx, c, "", templatePath(bin), objs, io.Discard); err != nil {
		t.Fatal(err)
	}
	call("POST", "/v1/control/apply", map[string]any{"objects": objs}, nil)

	var res struct {
		Objects []struct {
			Object struct {
				Spec struct {
					Shared, Config json.RawMessage
				} `json:"spec"`
			} `json:"object"`
		} `json:"objects"`
	}
	call("GET", "/v1/control/objects?kind=Link&name=ssh", nil, &res)
	if len(res.Objects) != 1 {
		t.Fatalf("links: %+v", res)
	}
	spec := res.Objects[0].Object.Spec
	if string(spec.Shared) != `{"warrenPort":7790}` || string(spec.Config) != `{"listen":true}` {
		t.Fatalf("add replaced the Link's sections: shared %s config %s", spec.Shared, spec.Config)
	}

	// A Link that does not exist yet is created as the template says.
	template = "kind: Link\nmetadata: {name: tcp}\nspec:\n  program: ssh\n  shared: {port: 7801}\n"
	if err := os.WriteFile(templatePath(bin), []byte(template), 0o600); err != nil {
		t.Fatal(err)
	}
	if objs, err = readManifests(templatePath(bin), bin); err != nil {
		t.Fatal(err)
	}
	if objs, err = mergeWithExisting(cctx, c, "", templatePath(bin), objs, io.Discard); err != nil {
		t.Fatal(err)
	}
	if len(objs) != 1 || string(objs[0].Spec) == "" {
		t.Fatalf("objects %+v", objs)
	}
	var created struct {
		Shared json.RawMessage `json:"shared"`
	}
	if err := json.Unmarshal(objs[0].Spec, &created); err != nil || string(created.Shared) != `{"port":7801}` {
		t.Fatalf("a new Link lost its sections: %s %v", objs[0].Spec, err)
	}
}

// apply and add change one node: --node "*" (every signer, for get) is
// refused before anything is read or sent.
func TestApplyAndAddRefuseEveryNode(t *testing.T) {
	for _, cmd := range []string{"apply", "add"} {
		if err := checkTargetNode(cmd, "*"); err == nil || !strings.Contains(err.Error(), cmd) {
			t.Errorf("%s --node '*': %v", cmd, err)
		}
		for _, ok := range []string{"", "beta", "ed25519:x"} {
			if err := checkTargetNode(cmd, ok); err != nil {
				t.Errorf("%s --node %q: %v", cmd, ok, err)
			}
		}
	}
}

// A change's reason can be written by another node (`warren node add --node`
// prints what the target answered): the line `warren node add` prints is one
// terminal safe line, as the one `warren apply` and the others print is.
func TestAddPrintsRemoteReasonCleaned(t *testing.T) {
	dir, err := os.MkdirTemp("", "wfake")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	if err := os.Mkdir(filepath.Join(dir, "r"), 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "r", "control.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			_ = json.NewEncoder(w).Encode(map[string]any{"Changes": []map[string]any{
				{"Kind": "Service", "Name": "web", "Outcome": "refused", "Reason": "bad\x1b]0;pwned\x07\nfake line\u202e", "Generation": 3}}})
			return
		}
		_, _ = w.Write([]byte(`{"key":"k","objects":[]}`))
	})}
	go srv.Serve(ln)
	defer srv.Close()
	bin := filepath.Join(dir, "plugin")
	if err := os.WriteFile(templatePath(bin), []byte("kind: Service\nmetadata: {name: web}\nspec: {program: web}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// An object that is not made fails the command, as it does for apply,
	// and the error is as clean as the line.
	if err := runAdd(ctx, &client{sock: sock}, "peer", bin, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "not made") {
		t.Fatalf("add: %v (stderr %q), want a not made error", err, stderr.String())
	}
	if got, want := stdout.String(), "Service/web refused (bad]0;pwned fake line) generation 3\n"; got != want {
		t.Fatalf("stdout %q, want %q", got, want)
	}
}

// changeLine is one line however the reason is written.
func TestChangeLineIsOneCleanLine(t *testing.T) {
	if got, want := changeLine("Service", "web", "ok", "a\r\nb\x1b[2J", 0), "Service/web ok (a  b[2J)"; got != want {
		t.Fatalf("%q, want %q", got, want)
	}
}

// One revealed value is raw into a pipe, refused on a terminal, and raw on a
// terminal only with --raw.
func TestRevealValueRefusesTerminal(t *testing.T) {
	v := []byte("a\x1b[2Jb\x00")
	var out bytes.Buffer
	if err := writeRevealed(&out, v, "db", "pw", false, true); err == nil || out.Len() != 0 || !strings.Contains(err.Error(), "--raw") {
		t.Fatalf("terminal: err %v, wrote %q", err, out.Bytes())
	}
	for _, c := range []struct{ raw, tty bool }{{false, false}, {true, true}, {true, false}} {
		out.Reset()
		if err := writeRevealed(&out, v, "db", "pw", c.raw, c.tty); err != nil || !bytes.Equal(out.Bytes(), v) {
			t.Fatalf("%+v: err %v, wrote %q", c, err, out.Bytes())
		}
	}
}
