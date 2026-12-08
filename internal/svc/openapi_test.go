package svc

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/warren-mesh/warren-mesh/sdk/go/testkit/openapitest"
)

func TestServiceMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "service.yaml")
	mux := (&Registry{}).serviceMux(&local{})
	openapitest.CheckRoutes(t, doc, mux.Patterns())
	openapitest.CheckExamples(t, doc)
	openapitest.CheckBodies(t, doc, map[string]openapitest.BodyCheck{
		"PUT /v1/service/presence": {New: func() any { return &presenceRequest{} }, Lenient: true, Do: openapitest.Post(mux, "PUT", "/v1/service/presence")},
	})
	if n := openapitest.Int(t, doc, "PresenceRequest", "properties", "protocols", "maxItems"); n != maxProtocols {
		t.Errorf("protocols maxItems %d in the document, %d in the code", n, maxProtocols)
	}
	if n := openapitest.Int(t, doc, "PresenceRequest", "properties", "protocols", "items", "maxLength"); n != 64 {
		t.Errorf("protocol maxLength %d in the document, 64 in the code", n)
	}
}

// A path or method the document does not list is the catch-all 404 unknown.
func TestServiceSocketUnknownEndpoint(t *testing.T) {
	mux := (&Registry{}).serviceMux(&local{})
	for _, c := range [][2]string{{"GET", "/v1/service/nope"}, {"POST", "/v1/service/self"}, {"GET", "/"}} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(c[0], c[1], nil))
		if rec.Code != 404 || rec.Header().Get("X-Warren-Error") != "unknown" {
			t.Errorf("%s %s: %d %q, want 404 unknown", c[0], c[1], rec.Code, rec.Header().Get("X-Warren-Error"))
		}
	}
}

func TestPresenceAndStreamRefusals(t *testing.T) {
	mux := (&Registry{}).serviceMux(&local{})
	do := func(method, path, body string, hdr map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	for name, c := range map[string]struct{ body, want string }{
		"a bad protocol":     {`{"protocols":["a b"]}`, "bad protocol"},
		"too many protocols": {`{"protocols":[` + strings.Repeat(`"p",`, maxProtocols) + `"p"]}`, "at most 32 protocols"},
		"not JSON":           {`protocols`, "bad JSON body"},
	} {
		if rec := do("PUT", "/v1/service/presence", c.body, nil); rec.Code != 400 || !strings.Contains(rec.Body.String(), c.want) {
			t.Errorf("presence, %s: %d %s", name, rec.Code, rec.Body)
		}
	}
	if rec := do("POST", "/v1/service/streams", "", map[string]string{"X-Warren-To": "a@b"}); rec.Code != 400 || !strings.Contains(rec.Body.String(), "Upgrade: warren-stream") {
		t.Errorf("a stream without Upgrade: %d %s", rec.Code, rec.Body)
	}
	if rec := do("POST", "/v1/service/streams", "", map[string]string{"Upgrade": "warren-stream", "X-Warren-To": "a@b", "X-Warren-Protocol": "x y"}); rec.Code != 400 || !strings.Contains(rec.Body.String(), "X-Warren-Protocol") {
		t.Errorf("a stream with a bad protocol: %d %s", rec.Code, rec.Body)
	}
	if rec := do("GET", "/v1/service/query?selector=a%3D%3D%3D", "", nil); rec.Code != 400 {
		t.Errorf("a bad selector: %d %s", rec.Code, rec.Body)
	}
}

// The directory endpoint is what this package adds to a peer session; the
// session itself (open, objects, requests) is peer-objects.yaml.
func TestPeerMatchesOpenAPI(t *testing.T) {
	doc := openapitest.Load(t, "peer.yaml")
	a := startNode(t, "a")
	openapitest.CheckRoutes(t, doc, a.reg.peerHandler("").Patterns())
	openapitest.CheckExamples(t, doc)
}
