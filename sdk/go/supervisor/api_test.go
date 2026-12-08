package supervisor

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func TestOperatorRoutesMatchOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "supervisor.yaml")
	routes := map[string]bool{}
	for _, pattern := range (&runner{}).routes().Patterns() {
		routes[pattern] = true
	}
	for _, op := range doc.Ops() {
		if op.Item["x-warren-socket"] != "lifecycle.sock" {
			continue
		}
		if !routes[op.Key()] {
			t.Errorf("missing route %s", op.Key())
		}
		delete(routes, op.Key())
	}
	for route := range routes {
		t.Errorf("undocumented route %s", route)
	}
}

func TestSupervisorAPIRejectsBadRequests(t *testing.T) {
	token, launch := Nonce(), Nonce()
	seed := Seed{Token: token, Warren: Warren{Launch: launch}}
	r := &runner{cfg: Config{ProgramConfig: ProgramConfig{Seed: seed}}, seed: seed}
	h := r.routes()
	for _, cur := range []struct {
		route, method, token, launch, body string
		want                               int
	}{
		{"logs", "GET", "", "", "", 403},
		{"stop", "POST", "", "", "", 403},
		{"rollback", "POST", "", launch, "{}", 403},
		{"rollback", "POST", token, "", `{"snapshot":"0000000000000001","path":"/elsewhere"}`, 400},
		{"intent", "POST", token, "", `{}`, 403},
		{"event", "POST", token, launch, `{"phase":"restored"}`, 403},
	} {
		req := httptest.NewRequest(cur.method, Prefix+cur.route, strings.NewReader(cur.body))
		req.Header.Set(AuthHeader, cur.token)
		req.Header.Set(LaunchHeader, cur.launch)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != cur.want {
			t.Errorf("%s returned %d, want %d: %s", cur.route, rec.Code, cur.want, rec.Body)
		}
	}
}

func TestLogsFilterAndTail(t *testing.T) {
	state := t.TempDir()
	write := func(id string, entries ...string) {
		t.Helper()
		path := LogPath(state, "echo", id)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(strings.Join(entries, "")), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("i1", "2026-01-01T00:01:00Z\tfirst\n", "2026-01-01T00:03:00Z\tthird\n")
	write("i2", "2026-01-01T00:02:00Z\tsecond\n")
	req := httptest.NewRequest(http.MethodGet, Prefix+"logs?program=echo&since=2026-01-01T00:01:30Z&tail=1", nil)
	rec := httptest.NewRecorder()
	serveLogs(rec, req, state)
	if want := "2026-01-01T00:03:00Z echo/i1 third\n"; rec.Code != 200 || rec.Body.String() != want {
		t.Fatalf("logs: %d %q", rec.Code, rec.Body)
	}
	var raw bytes.Buffer
	offsets := map[string]int64{}
	if err := readLogs(&raw, state, "echo", "i2", time.Time{}, 0, offsets); err != nil {
		t.Fatal(err)
	}
	write("i2", "2026-01-01T00:02:00Z\tsecond\n", "2026-01-01T00:04:00Z\tfourth\n")
	if err := readLogs(&raw, state, "echo", "i2", time.Time{}, -1, offsets); err != nil {
		t.Fatal(err)
	}
	if want := "2026-01-01T00:04:00Z echo/i2 fourth\n"; raw.String() != want {
		t.Fatalf("follow: %q", raw.String())
	}
}
