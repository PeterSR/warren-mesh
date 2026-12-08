//go:build !windows

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// The built command, against a fake control socket, in every mode of every
// command that shows a response: a mode the command takes shows the
// response, a mode it does not take (or no mode at all) is refused before
// any call is made, so a change is never made and then refused.
func TestOutputModesAgainstAControlSocket(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "warren")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("cannot build the command: %v\n%s", err, out)
	}
	work := t.TempDir()
	runtimeBase, stateBase := filepath.Join(work, "r"), filepath.Join(work, "s")
	sockDir := filepath.Join(runtimeBase, "default")
	for _, d := range []string{runtimeBase, sockDir, filepath.Join(stateBase, "default")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	manifest := filepath.Join(work, "m.yaml")
	if err := os.WriteFile(manifest, []byte("kind: Program\nmetadata: {name: x}\nspec: {path: /bin/x}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	secretFile := filepath.Join(work, "v")
	if err := os.WriteFile(secretFile, []byte("v"), 0o600); err != nil {
		t.Fatal(err)
	}

	fx := fixtures(t)
	cases := []struct {
		key    string
		args   []string
		path   string
		method string
		reads  int // calls of a text mode: get asks for the member names too
	}{
		{"status", []string{"status"}, "/v1/control/status", "GET", 1},
		{"members", []string{"members"}, "/v1/control/members", "GET", 1},
		{"peers", []string{"peers"}, "/v1/control/peers", "GET", 1},
		{"get", []string{"get", "programs"}, "/v1/control/objects", "GET", 2},
		{"init", []string{"mesh", "init"}, "/v1/control/init", "POST", 1},
		{"join", []string{"mesh", "join"}, "/v1/control/join", "POST", 1},
		{"leave", []string{"mesh", "leave"}, "/v1/control/leave", "POST", 1},
		{"clock reset", []string{"node", "clock", "reset"}, "/v1/control/clock/reset", "POST", 1},
		{"peers label", []string{"peers", "label", "agent", "env=prod"}, "/v1/control/peers/agent/labels", "PUT", 1},
		{"endorse", []string{"mesh", "endorse", "agent", "service:db"}, "/v1/control/endorse", "POST", 1},
		{"rollout skip", []string{"mesh", "rollout", "skip", "r1", "agent"}, "/v1/control/rollout/skip", "POST", 1},
		{"gc", []string{"node", "gc"}, "/v1/control/gc", "POST", 1},
		{"invite", []string{"mesh", "invite", "--link", "tcp"}, "/v1/control/invites", "POST", 1},
		{"secret reveal", []string{"secret", "reveal", "db"}, "/v1/control/secrets/reveal", "POST", 1},
		{"apply", []string{"apply", "-f", manifest}, "/v1/control/apply", "POST", 1},
		{"delete", []string{"delete", "Program", "x"}, "/v1/control/delete", "POST", 1},
		{"stop", []string{"stop", "x"}, "/v1/control/enabled", "POST", 1},
		{"start", []string{"start", "x"}, "/v1/control/enabled", "POST", 1},
		{"secret create", []string{"secret", "create", "db", "--from-file", "v=" + secretFile}, "/v1/control/secrets", "POST", 1},
	}
	responses := map[string][]byte{}
	for _, c := range cases {
		key := c.key
		raw := fx[key][""]
		if key == "get" {
			raw = fx[key]["programs"]
		}
		if key == "secret reveal" {
			raw = []byte(`{"name":"db","from":"laptop","epoch":"e1","data":{"password":"aHVudGVyMg=="}}`)
		}
		responses[c.method+" "+c.path] = raw
	}
	responses["GET /v1/control/members"] = fx["members"][""]
	// The change endpoints answer with changes that all went well here; the
	// outcomes that did not are tried below.
	okChanges := []byte(`{"changes":[{"kind":"Program","name":"bench","outcome":"committed","generation":8},{"kind":"Service","name":"web","outcome":"unchanged"}]}`)
	for _, p := range []string{"POST /v1/control/apply", "POST /v1/control/delete", "POST /v1/control/enabled", "POST /v1/control/secrets"} {
		responses[p] = okChanges
	}

	var mu sync.Mutex
	var calls []string
	var lastBody string
	ln, err := net.Listen("unix", filepath.Join(sockDir, "control.sock"))
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if strings.HasPrefix(p, "/v1/control/peers/") {
			p = "/v1/control/peers/agent/labels"
		}
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		mu.Lock()
		calls = append(calls, r.Method+" "+p)
		lastBody = string(body)
		mu.Unlock()
		mu.Lock()
		raw, ok := responses[r.Method+" "+p]
		mu.Unlock()
		if !ok {
			http.Error(w, "unexpected "+r.Method+" "+p, 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})}
	go srv.Serve(ln) // testwait:ok closed by the cleanup below
	t.Cleanup(func() { _ = srv.Close() })

	run := func(args ...string) (stdout, stderr string, code int) {
		mu.Lock()
		calls = nil
		mu.Unlock()
		cmd := exec.Command(exe, args...)
		cmd.Env = scratchEnv(work, "WARREN_RUNTIME_DIR="+runtimeBase, "WARREN_STATE_DIR="+stateBase, "WARREN_MESH=default")
		var so, se bytes.Buffer
		cmd.Stdout, cmd.Stderr = &so, &se
		err := cmd.Run()
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatal(err)
		}
		return so.String(), se.String(), code
	}

	for _, c := range cases {
		allowed := views[c.key](testArgs(c.key)).allowed()
		for _, mode := range allModes {
			args := append(slices.Clone(c.args), "-o", mode)
			stdout, stderr, code := run(args...)
			mu.Lock()
			n := len(calls)
			mu.Unlock()
			if !slices.Contains(allowed, mode) {
				if code == 0 || n != 0 || !strings.Contains(stderr, "-o") && !strings.Contains(stderr, "output mode") {
					t.Errorf("%v: refused mode ran: exit %d, %d calls, stderr %q", args, code, n, stderr)
				}
				continue
			}
			want := 1
			if mode == modeText || mode == modeWide {
				want = c.reads
			}
			if c.key == "get" && (mode == modeYAML || mode == modeManifest) {
				want = 1
			}
			if code != 0 || stderr != "" || n != want || stdout == "" {
				t.Errorf("%v: exit %d, %d calls (want %d), stdout %q, stderr %q", args, code, n, want, stdout, stderr)
			}
			if mode == modeJSON {
				var got any
				if err := json.Unmarshal([]byte(stdout), &got); err != nil {
					t.Errorf("%v: not JSON: %v", args, err)
				}
			}
		}
		// The default is text, whether or not standard output is a terminal.
		stdout, _, code := run(c.args...)
		if code != 0 || stdout == "" || strings.HasPrefix(stdout, "{") {
			t.Errorf("%v: default output %q (exit %d)", c.args, stdout, code)
		}
	}
	// A change that stopped part way shows what committed, then exits 1.
	mu.Lock()
	responses["POST /v1/control/delete"] = []byte(`{"changes":[{"kind":"Program","name":"bench","outcome":"committed","generation":9}],"stopped":"the store is full"}`)
	mu.Unlock()
	if stdout, stderr, code := run("delete", "Program", "bench"); code != 1 || !strings.Contains(stdout, "Program/bench committed") || !strings.Contains(stderr, "stopped: the store is full") {
		t.Errorf("stopped change: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	// Every outcome that is not a change made exits 1 in every mode, and -o
	// name names only the objects that took effect.
	for _, oc := range []struct {
		outcome string
		guard   string
		fails   bool
		taken   bool
	}{
		{"committed", "", false, true}, {"staged", "", false, true}, {"dropped", "", false, true}, {"unchanged", "", false, false},
		{"not-accepted", "", true, false}, {"stale-base", "", true, false}, {"held", "", true, false},
		{"committed", "rolled-back", true, false},
	} {
		mu.Lock()
		responses["POST /v1/control/apply"] = []byte(`{"changes":[{"kind":"Program","name":"p","outcome":"` + oc.outcome + `","reason":"why","guard":"` + oc.guard + `"}]}`)
		mu.Unlock()
		for _, mode := range []string{modeText, modeWide, modeJSON, modeYAML, modeName} {
			stdout, stderr, code := run("apply", "-f", manifest, "-o", mode)
			if (code != 0) != oc.fails || (code != 0 && !strings.Contains(stderr, "not made")) {
				t.Errorf("%s %s -o %s: exit %d, stderr %q", oc.outcome, oc.guard, mode, code, stderr)
			}
			if mode == modeName && (stdout == "program/p\n") != oc.taken {
				t.Errorf("%s %s -o name: %q", oc.outcome, oc.guard, stdout)
			}
		}
	}
	// A value name with -o is refused before any call.
	if _, stderr, code := run("secret", "reveal", "db", "key", "-o", "yaml"); code == 0 || !strings.Contains(stderr, "-o and --no-headers do not apply") {
		t.Errorf("secret reveal db key -o yaml: exit %d, %q", code, stderr)
	}
	// Several kind/name words are one delete.
	run("delete", "program/a", "service/b")
	mu.Lock()
	sent := lastBody
	mu.Unlock()
	if !strings.Contains(sent, `"name":"a"`) || !strings.Contains(sent, `"kind":"Service"`) || !strings.Contains(sent, `"name":"b"`) {
		t.Errorf("delete of several sent %s", sent)
	}
	// An unknown kind is refused before any call.
	for _, args := range [][]string{{"get", "progam"}, {"delete", "progam", "x"}} {
		_, stderr, code := run(args...)
		mu.Lock()
		n := len(calls)
		mu.Unlock()
		if code == 0 || !strings.Contains(stderr, "unknown kind") || n != 0 {
			t.Errorf("%v: exit %d, %q, %d calls", args, code, stderr, n)
		}
	}
	// get of a view takes the modes of the view, no name and no --node, all
	// refused before any call.
	for _, args := range [][]string{{"get", "peers", "-o", "manifest"}, {"get", "members", "agent"}, {"get", "peers", "--node", "agent"}, {"describe", "peer"}} {
		_, stderr, code := run(args...)
		mu.Lock()
		n := len(calls)
		mu.Unlock()
		if code == 0 || n != 0 {
			t.Errorf("%v: exit %d, %d calls, %q", args, code, n, stderr)
		}
	}
	if _, stderr, _ := run("get", "members", "agent"); !strings.Contains(stderr, "takes no name") {
		t.Errorf("get members agent: %q", stderr)
	}
	if out, _, code := run("get", "peers", "-o", "name"); code != 0 || !strings.Contains(out, "peer/") {
		t.Errorf("get peers -o name: %q, exit %d", out, code)
	}
	// --output is -o, and --no-headers takes the headers off.
	out, _, code := run("members", "--output", "text", "--no-headers")
	if code != 0 || strings.Contains(out, "ACTIVE") || !strings.Contains(out, "laptop") {
		t.Errorf("--output text --no-headers: %q", out)
	}
	// --no-headers=false is not --no-headers.
	if out, _, code := run("members", "--no-headers=false"); code != 0 || !strings.Contains(out, "ACTIVE") {
		t.Errorf("--no-headers=false: exit %d, %q", code, out)
	}
	// -o and --no-headers where they would be ignored are refused before any call.
	for _, args := range [][]string{
		{"secret", "reveal", "db", "key", "--no-headers"},
		{"mesh", "invite", "--link", "tcp", "--out", filepath.Join(work, "code"), "-o", "json"},
		{"node", "gc", "--no-headers"},
		{"get", "programs", "-o", "json", "--no-headers"},
	} {
		_, stderr, code := run(args...)
		mu.Lock()
		n := len(calls)
		mu.Unlock()
		if code == 0 || n != 0 || !strings.Contains(stderr, "do not apply") && !strings.Contains(stderr, "--no-headers") {
			t.Errorf("%v: exit %d, %q, %d calls", args, code, stderr, n)
		}
	}
	// A command that is not in the layer refuses -o.
	if _, stderr, code := run("preset", "keys", "-o", "json"); code == 0 || !strings.Contains(stderr, "are not available") {
		t.Errorf("-o on a command outside the layer: exit %d, %q", code, stderr)
	}
}

// --no-headers=false is the flag at its default, not a flag given: it must
// not be refused on a command that has no tables, where --no-headers is.
func TestNoHeadersFalseIsNotGiven(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "warren")
	if out, err := exec.Command("go", "build", "-o", exe, ".").CombinedOutput(); err != nil {
		t.Fatalf("cannot build the command: %v\n%s", err, out)
	}
	run := func(flag string) (string, error) {
		cmd := exec.Command(exe, "preset", "keys", flag)
		cmd.Env = scratchEnv(t.TempDir())
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	if out, err := run("--no-headers=false"); err != nil || strings.Contains(out, "not available") {
		t.Errorf("--no-headers=false was refused: %v %s", err, out)
	}
	if out, err := run("--no-headers"); err == nil || !strings.Contains(out, "not available") {
		t.Errorf("--no-headers was not refused: %v %s", err, out)
	}
}
