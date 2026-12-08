package daemon

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/internal/object"
	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func TestControlMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "control.yaml")
	d := start(t, tmp(t))
	mux := d.controlMux()
	openapitest.CheckRoutes(t, doc, mux.Patterns())
	openapitest.CheckExamples(t, doc)
	check := func(method, path string, v func() any) openapitest.BodyCheck {
		return openapitest.BodyCheck{New: v, Do: openapitest.Post(mux, method, path)}
	}
	openapitest.CheckBodies(t, doc, map[string]openapitest.BodyCheck{
		"POST /v1/control/burrow-invite":     check("POST", "/v1/control/burrow-invite", func() any { return &burrowInviteRequest{} }),
		"POST /v1/control/burrow-proof":      check("POST", "/v1/control/burrow-proof", func() any { return &burrowProofRequest{} }),
		"POST /v1/control/endorse":           check("POST", "/v1/control/endorse", func() any { return &endorseRequest{} }),
		"POST /v1/control/init":              check("POST", "/v1/control/init", func() any { return &initRequest{} }),
		"POST /v1/control/invites":           check("POST", "/v1/control/invites", func() any { return &inviteRequest{} }),
		"POST /v1/control/join":              check("POST", "/v1/control/join", func() any { return &joinRequest{} }),
		"POST /v1/control/apply":             check("POST", "/v1/control/apply", func() any { return &applyRequest{} }),
		"POST /v1/control/delete":            check("POST", "/v1/control/delete", func() any { return &deleteRequest{} }),
		"POST /v1/control/enabled":           check("POST", "/v1/control/enabled", func() any { return &enabledRequest{} }),
		"POST /v1/control/rollout/skip":      check("POST", "/v1/control/rollout/skip", func() any { return &rolloutSkipRequest{} }),
		"POST /v1/control/secrets":           check("POST", "/v1/control/secrets", func() any { return &secretRequest{} }),
		"POST /v1/control/secrets/reveal":    check("POST", "/v1/control/secrets/reveal", func() any { return &revealRequest{} }),
		"PUT /v1/control/peers/{key}/labels": check("PUT", "/v1/control/peers/{key}/labels", func() any { return &labelsRequest{} }),
	})

	// The documented limits are the ones in the code.
	for _, c := range []struct {
		schema, field, limit string
		want                 int
	}{
		{"JoinRequest", "code", "maxLength", maxCodeLen},
		{"InitRequest", "node", "maxLength", object.MaxNodeScopedName},
		{"ApplyRequest", "objects", "maxItems", maxApplyObjects},
		{"ApplyRequest", "node", "maxLength", maxKeyLen},
		{"DeleteRequest", "by", "maxLength", maxKeyLen},
		{"EnabledRequest", "program", "maxLength", object.MaxNodeScopedName},
		{"LabelsRequest", "labels", "maxProperties", maxPeerLabels},
	} {
		if n := openapitest.Int(t, doc, c.schema, "properties", c.field, c.limit); n != c.want {
			t.Errorf("%s.%s %s is %d in the document, %d in the code", c.schema, c.field, c.limit, n, c.want)
		}
	}
	// The kinds a manifest may have are the node-scoped kinds and the mesh
	// kinds a node creates by apply: ServiceName, Distribution and Rollout.
	var kinds []string
	for _, k := range object.Kinds() {
		if object.NodeScoped(k) || k == object.KindServiceName || k == object.KindDistribution || k == object.KindRollout {
			kinds = append(kinds, k)
		}
	}
	enum, _ := doc.Schema("Manifest")["properties"].(map[string]any)["kind"].(map[string]any)["enum"].([]any)
	if len(enum) != len(kinds) {
		t.Errorf("the document lists %d manifest kinds, the code has %v", len(enum), kinds)
	}
	for _, e := range enum {
		if !object.NodeScoped(e.(string)) && e != object.KindServiceName && e != object.KindDistribution && e != object.KindRollout {
			t.Errorf("the document lists %v, which apply does not take", e)
		}
	}
}

func request(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func TestControlRefusesBadBodies(t *testing.T) {
	d := start(t, tmp(t))
	mux := d.controlMux()
	prog := `{"kind":"Program","metadata":{"name":"x"},"spec":{"path":"/bin/x"}}`
	cases := []struct {
		name, path, body string
		status           int
		code, detail     string
	}{
		{"unknown field", "/v1/control/init", `{"nod":"x"}`, 400, "bad-request", `unknown field "nod"`},
		{"bad node name", "/v1/control/init", `{"node":"A_b"}`, 400, "bad-request", "DNS labels"},
		{"two values", "/v1/control/init", `{"node":"m"} {}`, 400, "bad-request", "after the JSON value"},
		{"not an object", "/v1/control/init", `[1]`, 400, "bad-request", "bad JSON body"},
		{"bad ttl", "/v1/control/invites", `{"ttl":"10s"}`, 400, "bad-request", "between 1m and 24h"},
		{"ttl not a duration", "/v1/control/invites", `{"ttl":"soon"}`, 400, "bad-request", "ttl"},
		{"invite outside a mesh", "/v1/control/invites", `{}`, 409, "conflict", "not an active member"},
		{"bad wait", "/v1/control/join", `{"wait":"-1m"}`, 400, "bad-request", "wait"},
		{"bad code", "/v1/control/join", `{"code":"nope"}`, 400, "bad-request", "wrn1"},
		{"empty apply", "/v1/control/apply", `{}`, 400, "bad-request", "objects is required"},
		{"empty body", "/v1/control/apply", ``, 400, "bad-request", "empty"},
		{"unknown kind", "/v1/control/apply", `{"objects":[{"kind":"Pod","metadata":{"name":"x"}}]}`, 400, "bad-request", `unknown kind "Pod"`},
		{"computed field", "/v1/control/apply", `{"objects":[{"kind":"Program","metadata":{"name":"x","uid":"u"}}]}`, 400, "bad-request", `unknown field "uid"`},
		{"unknown spec field", "/v1/control/apply", `{"objects":[{"kind":"Program","metadata":{"name":"x"},"spec":{"path":"/bin/x","argz":[]}}]}`, 400, "bad-request", "argz"},
		{"program without path", "/v1/control/apply", `{"objects":[{"kind":"Program","metadata":{"name":"x"}}]}`, 400, "bad-request", "path"},
		{"long name", "/v1/control/apply", `{"objects":[{"kind":"Program","metadata":{"name":"` + strings.Repeat("a", 25) + `"},"spec":{"path":"/bin/x"}}]}`, 400, "bad-request", "24"},
		{"twice", "/v1/control/apply", `{"objects":[` + prog + `,` + prog + `]}`, 400, "bad-request", "twice"},
		{"apply to nobody", "/v1/control/apply", `{"node":"ghost","objects":[` + prog + `]}`, 409, "conflict", "ghost"},
		{"delete nothing", "/v1/control/delete", `{}`, 400, "bad-request", "either objects or by"},
		{"delete both", "/v1/control/delete", `{"by":"k","objects":[{"kind":"Program","name":"x"}]}`, 400, "bad-request", "either objects or by"},
		{"delete a mesh kind", "/v1/control/delete", `{"objects":[{"kind":"Endorsement","name":"x"}]}`, 400, "bad-request", "node-scoped"},
		{"delete what is not there", "/v1/control/delete", `{"objects":[{"kind":"Program","name":"x"}]}`, 404, "no-target", "no Program"},
		{"delete by nobody", "/v1/control/delete", `{"by":"ghost"}`, 404, "no-target", "ghost"},
		{"enabled without a value", "/v1/control/enabled", `{"program":"x"}`, 400, "bad-request", "enabled is required"},
		{"stop what is not there", "/v1/control/enabled", `{"program":"x","enabled":false}`, 404, "no-target", "no Program"},
		{"too large", "/v1/control/init", `{"node":"` + strings.Repeat("a", 70<<10) + `"}`, 413, "too-large", "at most"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := request(mux, "POST", c.path, c.body)
			if rec.Code != c.status || rec.Header().Get("X-Warren-Error") != c.code {
				t.Fatalf("got %d %q, want %d %q: %s", rec.Code, rec.Header().Get("X-Warren-Error"), c.status, c.code, rec.Body)
			}
			var e struct{ Error, Detail string }
			if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e.Error != c.code || !strings.Contains(e.Detail, c.detail) {
				t.Fatalf("body %s, want error %q and a detail with %q", rec.Body, c.code, c.detail)
			}
		})
	}
	if rec := request(mux, "PUT", "/v1/control/peers/ghost/labels", `{"labels":{"a":"b"}}`); rec.Code != 404 {
		t.Errorf("labels for nobody: %d %s", rec.Code, rec.Body)
	}
	if rec := request(mux, "PUT", "/v1/control/peers/ghost/labels", `{"labels":{"a b":"c"}}`); rec.Code != 400 {
		t.Errorf("a bad label: %d %s", rec.Code, rec.Body)
	}
}

// The control API end to end on one node: init, apply, get, stop, delete,
// status, as the warren command drives it.
func TestControlRoundTrip(t *testing.T) {
	d := start(t, tmp(t))
	mux := d.controlMux()
	do := func(method, path, body string, want int) map[string]any {
		t.Helper()
		rec := request(mux, method, path, body)
		if rec.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, rec.Code, rec.Body)
		}
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return out
	}
	apply := `{"objects":[{"kind":"Service","metadata":{"name":"bench","labels":{"app":"bench"}},"spec":{"program":"bench","protocols":["bench/1"]}},
		{"kind":"Program","metadata":{"name":"bench"},"spec":{"path":"/bin/true"}}]}`
	if ch := do("POST", "/v1/control/apply", apply, 200)["changes"].([]any); len(ch) != 2 || ch[0].(map[string]any)["outcome"] != "staged" {
		t.Fatalf("staged apply: %v", ch)
	}
	if objs := do("GET", "/v1/control/objects", "", 200)["objects"].([]any); len(objs) != 2 || objs[0].(map[string]any)["staged"] != true {
		t.Fatalf("staged objects: %v", objs)
	}
	if in := do("POST", "/v1/control/init", `{"node":"laptop"}`, 201); in["node"] != "laptop" || !object.IsBase32ID(in["mesh"].(string)) {
		t.Fatalf("init: %v", in)
	}
	do("POST", "/v1/control/init", `{"node":"laptop"}`, 409)
	if objs := do("GET", "/v1/control/objects?kind=program", "", 200)["objects"].([]any); len(objs) != 1 || objs[0].(map[string]any)["digest"] == nil {
		t.Fatalf("committed program: %v", objs)
	}
	if ch := do("POST", "/v1/control/enabled", `{"program":"bench","enabled":false}`, 200)["changes"].([]any); ch[0].(map[string]any)["outcome"] != "committed" {
		t.Fatalf("stop: %v", ch)
	}
	st := do("GET", "/v1/control/status", "", 200)
	if st["state"] != "active" || st["generation"] != float64(3) || len(st["programs"].([]any)) != 1 || st["members"] != float64(1) {
		t.Fatalf("status: %v", st)
	}
	// A stopped program still reports its (empty) instances.
	if inst, ok := st["programs"].([]any)[0].(map[string]any)["instances"].([]any); !ok || len(inst) != 0 {
		t.Fatalf("a stopped program has no instances array: %v", st["programs"])
	}
	if ms := do("GET", "/v1/control/members", "", 200)["members"].([]any); len(ms) != 1 || ms[0].(map[string]any)["name"] != "laptop" {
		t.Fatalf("members: %v", ms)
	}
	if ps := do("GET", "/v1/control/peers", "", 200)["peers"].([]any); len(ps) != 0 {
		t.Fatalf("peers: %v", ps)
	}
	do("POST", "/v1/control/clock/reset", "", 200)
	do("POST", "/v1/control/delete", `{"objects":[{"kind":"Program","name":"bench"},{"kind":"Service","name":"bench"}]}`, 200)
	if objs := do("GET", "/v1/control/objects", "", 200)["objects"].([]any); len(objs) != 0 {
		t.Fatalf("after delete: %v", objs)
	}
	// A sole member cannot leave: nobody could acknowledge it.
	do("POST", "/v1/control/leave", "", 409)
	if st := do("GET", "/v1/control/status", "", 200); st["state"] != "active" {
		t.Fatalf("a refused leave changed the state: %v", st["state"])
	}
}
