package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/internal/daemon"
)

const selfKey = "ed25519:SELFSELFSELFSELFSELFSELFSELFSELFSELFSELFSEL"

// fakeControl serves GET /v1/control/objects and /status from fixed views,
// keyed "<node>/<Kind>/<name>" (node "" for this one), so the re-add rule
// can be held against every kind of author without building each one.
func fakeControl(t *testing.T, views map[string]map[string]any) *client {
	t.Helper()
	base, err := os.MkdirTemp("/tmp", "wfake")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	// The control socket's directory and the base above it are private.
	dir := filepath.Join(base, "m")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(dir, "control.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/control/status", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"key": selfKey})
	})
	mux.HandleFunc("GET /v1/control/objects", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		objs := []any{}
		if v, ok := views[q.Get("node")+"/"+q.Get("kind")+"/"+q.Get("name")]; ok {
			objs = append(objs, v)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"objects": objs})
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return &client{sock: sock}
}

// view is an object as GET /v1/control/objects shows it.
func view(kind, name string, spec map[string]any, ann map[string]string, owners bool, local bool, signer string) map[string]any {
	meta := map[string]any{"name": name, "labels": map[string]string{"team": "a"}, "annotations": ann}
	if owners {
		meta["owners"] = []map[string]string{{"kind": "Distribution", "scope": "mesh", "name": "d", "uid": "u"}}
	}
	return map[string]any{"object": map[string]any{"apiVersion": "warren/v1", "kind": kind, "metadata": meta, "spec": spec},
		"signer": signer, "local": local}
}

func mergeTemplate(t *testing.T, c *client, node, template string) ([]daemon.Manifest, string, error) {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "plugin")
	if err := os.WriteFile(templatePath(bin), []byte(template), 0o600); err != nil {
		t.Fatal(err)
	}
	objs, err := readManifests(templatePath(bin), bin)
	if err != nil {
		t.Fatal(err)
	}
	var notes bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := mergeWithExisting(ctx, c, node, templatePath(bin), objs, &notes)
	return out, notes.String(), err
}

func byName(objs []daemon.Manifest) map[string]daemon.Manifest {
	out := map[string]daemon.Manifest{}
	for _, m := range objs {
		out[m.Kind+"/"+m.Metadata.Name] = m
	}
	return out
}

const svcTemplate = "kind: Service\nmetadata: {name: web}\nspec: {program: web, allow: [\"*@*\"]}\n"

// An object someone else wrote is left alone, and add says who wrote it:
// a requester's key, a Distribution, a bundle, a program through store.sock.
func TestReaddLeavesOthersObjectsAlone(t *testing.T) {
	spec := map[string]any{"program": "web", "allow": []string{"web@alpha"}}
	for author, c := range map[string]struct {
		ann    map[string]string
		owners bool
		who    string
	}{
		"remote request":   {map[string]string{"warren/by": "ed25519:OTHER", "warren/request": "sha256:r"}, false, "ed25519:OTHER"},
		"own Distribution": {map[string]string{"warren/by": selfKey, "warren/request": "sha256:d"}, true, "a Distribution"},
		"bundle":           {map[string]string{"warren/by": "ed25519:OTHER", "warren/request": "sha256:d", "warren/bundle": "sha256:b"}, true, "a bundle"},
		"store.sock":       {map[string]string{"warren/by": "local:runner"}, false, "program runner"},
	} {
		t.Run(author, func(t *testing.T) {
			cl := fakeControl(t, map[string]map[string]any{"/Service/web": view("Service", "web", spec, c.ann, c.owners, false, selfKey)})
			objs, notes, err := mergeTemplate(t, cl, "", svcTemplate)
			if err != nil {
				t.Fatal(err)
			}
			if len(objs) != 0 {
				t.Fatalf("add would send %+v for an object %s wrote", objs, c.who)
			}
			if !strings.Contains(notes, "left Service/web alone: it was written by "+c.who) {
				t.Fatalf("note %q", notes)
			}
		})
	}
}

// With --node, only what this node requested is its own: an object the
// target's operator applied, one a third node requested and one this
// node's Distribution placed there are left alone.
func TestReaddWithNodeKeepsOthersObjects(t *testing.T) {
	spec := map[string]any{"program": "web", "allow": []string{"web@alpha"}}
	for author, c := range map[string]struct {
		ann    map[string]string
		owners bool
		who    string
	}{
		"beta's operator":  {nil, false, "beta's operator"},
		"third node":       {map[string]string{"warren/by": "ed25519:THIRD", "warren/request": "sha256:r"}, false, "ed25519:THIRD"},
		"our Distribution": {map[string]string{"warren/by": selfKey, "warren/request": "sha256:d"}, true, "a Distribution"},
	} {
		t.Run(author, func(t *testing.T) {
			cl := fakeControl(t, map[string]map[string]any{"beta/Service/web": view("Service", "web", spec, c.ann, c.owners, false, "ed25519:BETA")})
			objs, notes, err := mergeTemplate(t, cl, "beta", svcTemplate)
			if err != nil {
				t.Fatal(err)
			}
			if len(objs) != 0 || !strings.Contains(notes, "left Service/web alone: it was written by "+c.who) {
				t.Fatalf("objects %+v note %q", objs, notes)
			}
		})
	}
	// Our own accepted request is ours, also after beta's operator toggled
	// it (an enabled-only edit keeps the author).
	ours := map[string]string{"warren/by": selfKey, "warren/request": "sha256:r"}
	cl := fakeControl(t, map[string]map[string]any{
		"beta/Program/web": view("Program", "web", map[string]any{"path": "/old", "enabled": false}, ours, false, false, "ed25519:BETA"),
		"beta/Service/web": view("Service", "web", spec, ours, false, false, "ed25519:BETA"),
	})
	objs, notes, err := mergeTemplate(t, cl, "beta", "kind: Program\nmetadata: {name: web}\nspec: {}\n---\n"+svcTemplate)
	if err != nil {
		t.Fatal(err)
	}
	m := byName(objs)
	var p struct {
		Enabled *bool  `json:"enabled"`
		Path    string `json:"path"`
	}
	_ = json.Unmarshal(m["Program/web"].Spec, &p)
	if p.Enabled == nil || *p.Enabled || !strings.HasSuffix(p.Path, "plugin") {
		t.Fatalf("Program %s, want the template's path and beta's enabled false", m["Program/web"].Spec)
	}
	if !strings.Contains(string(m["Service/web"].Spec), "web@alpha") {
		t.Fatalf("Service %s, want beta's spec", m["Service/web"].Spec)
	}
	if !strings.Contains(notes, "updated Program/web from the template") ||
		!strings.Contains(notes, "kept Service/web as the node has it; to take the template's, edit it: warren get Service web -o manifest --node beta > f; edit f; warren apply -f f --node beta") {
		t.Fatalf("notes %q", notes)
	}
}

// For this node's own objects: labels and user annotations are kept for a
// Program, a role of the same program and any other kind, `warren/` keys
// are never sent, an equal spec gives no note, a Supervisor of the same
// program keeps its spec, and an ExternalProgram the template would turn
// into a Program is refused.
func TestReaddOwnObjectsKeepMetadata(t *testing.T) {
	ann := map[string]string{"note": "mine"}
	cl := fakeControl(t, map[string]map[string]any{
		"/Program/web":    view("Program", "web", map[string]any{"path": "/x"}, ann, false, true, selfKey),
		"/Service/web":    view("Service", "web", map[string]any{"program": "web", "allow": []string{"*@*"}}, ann, false, true, selfKey),
		"/Supervisor/sup": view("Supervisor", "sup", map[string]any{"program": "web", "x": 1}, ann, false, true, selfKey),
	})
	objs, notes, err := mergeTemplate(t, cl, "", "kind: Program\nmetadata: {name: web}\nspec: {}\n---\n"+svcTemplate+
		"---\nkind: Supervisor\nmetadata: {name: sup}\nspec: {program: web}\n")
	if err != nil {
		t.Fatal(err)
	}
	m := byName(objs)
	for key, o := range m {
		if o.Metadata.Labels["team"] != "a" || o.Metadata.Annotations["note"] != "mine" {
			t.Errorf("%s lost its labels or annotations: %+v", key, o.Metadata)
		}
		for k := range o.Metadata.Annotations {
			if strings.HasPrefix(k, "warren/") {
				t.Errorf("%s sends %s", key, k)
			}
		}
	}
	if !strings.Contains(string(m["Supervisor/sup"].Spec), `"x":1`) {
		t.Errorf("Supervisor %s", m["Supervisor/sup"].Spec)
	}
	if strings.Contains(notes, "Service/web") {
		t.Errorf("a note for an equal Service: %q", notes)
	}
	if !strings.Contains(notes, "kept Supervisor/sup as the node has it") {
		t.Errorf("no note for a Supervisor that differs: %q", notes)
	}

	clash := fakeControl(t, map[string]map[string]any{"/Program/web": view("Program", "web", map[string]any{"path": "/x"}, nil, false, true, selfKey)})
	if _, _, err := mergeTemplate(t, clash, "", "kind: ExternalProgram\nmetadata: {name: web}\nspec: {}\n"); err == nil ||
		!strings.Contains(err.Error(), "Program/web") {
		t.Errorf("an ExternalProgram over a Program: %v", err)
	}
}
